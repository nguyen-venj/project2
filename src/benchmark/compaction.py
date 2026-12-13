"""Thực nghiệm 2: Đánh giá Compaction (OPTIMIZE, ZORDER, VACUUM) và chiến lược phân vùng."""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Dict, List

from ingestion.config import resolve_storage_path
from silver.config import SilverConfig, load_silver_config
from silver.rules import CLEANSED_COLUMNS, split_and_clean_batch
from simulator.config import build_stations, load_config as load_sim_config, parse_time
from simulator.publisher import ListPublisher
from simulator.runner import SentLog, run as run_simulator

from .common import clear_s3_prefix, delta_table_stats, s3_physical_stats
from .config import BenchmarkConfig, CompactionScaleConfig


def _generate_clean_batches(spark, cfg: BenchmarkConfig, scale_cfg: CompactionScaleConfig) -> List[object]:
    """Sinh dữ liệu sạch bằng simulator và tách thành N micro-batch bằng nhau."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

    sim_cfg = load_sim_config(cfg.simulator_config_path)
    sim_cfg.sim.interval_s = scale_cfg.interval_s
    sim_cfg.sim.duration_s = scale_cfg.num_batches * scale_cfg.rows_per_station_per_batch * scale_cfg.interval_s
    sim_cfg.sim.speedup = 0.0
    sim_cfg.sim.seed = scale_cfg.seed
    sim_cfg.sim.start_time = parse_time(scale_cfg.start_time)
    sim_cfg.faults.enabled = False
    stations = build_stations(sim_cfg.stations, scale_cfg.stations, sim_cfg.sim.seed)

    pub = ListPublisher()
    run_simulator(sim_cfg, stations, pub, SentLog(None), flush_on_exit=True, log_every_s=0.0)

    partition_map = {st.station_id: idx for idx, st in enumerate(stations)}
    kafka_schema = StructType(
        [
            StructField("payload_raw", StringType(), True),
            StructField("source_key", StringType(), True),
            StructField("source_partition", IntegerType(), False),
            StructField("source_offset", LongType(), False),
            StructField("ingest_time", TimestampType(), False),
        ]
    )

    total_target = scale_cfg.num_batches * scale_cfg.stations * scale_cfg.rows_per_station_per_batch
    rows = []
    for off, (topic, payload) in enumerate(pub.messages[:total_target], start=1):
        sid = topic.split("/")[2]
        et = datetime.fromisoformat(json.loads(payload)["event_time"].replace("Z", "+00:00"))
        rows.append((payload, sid, partition_map[sid], off, et))

    bronze_df = (
        spark.createDataFrame(rows, schema=kafka_schema)
        .withColumn("source_stream", F.lit("aq.telemetry.bench_compaction"))
        .withColumn("source_timestamp", F.col("ingest_time"))
        .withColumn("ingest_date", F.to_date(F.col("ingest_time")))
    )
    s_cfg = load_silver_config(cfg.silver_config_path)
    s_cfg.clock_skew_enabled = False
    valid_ids = {st.station_id for st in stations}
    cleansed_df, _, _, _ = split_and_clean_batch(bronze_df, valid_ids, s_cfg, current_watermark=None)
    cleansed_df = cleansed_df.select(*CLEANSED_COLUMNS).withColumn(
        "_batch_idx",
        F.floor((F.col("seq_no") - F.lit(1)) / F.lit(scale_cfg.rows_per_station_per_batch)).cast("int"),
    )
    cleansed_df.cache()
    cleansed_df.count()
    return [
        cleansed_df.filter(F.col("_batch_idx") == b).drop("_batch_idx")
        for b in range(scale_cfg.num_batches)
    ], cleansed_df


def _write_micro_batches(batches: List[object], uri: str, partition_by: tuple[str, ...]) -> float:
    t0 = time.perf_counter()
    for idx, bdf in enumerate(batches):
        mode = "overwrite" if idx == 0 else "append"
        bdf.coalesce(1).write.format("delta").mode(mode).partitionBy(*partition_by).save(uri)
    return round(time.perf_counter() - t0, 3)


def _run_scale_compaction(spark, cfg: BenchmarkConfig, scale_name: str, scale_cfg: CompactionScaleConfig) -> dict:
    from delta.tables import DeltaTable

    base = f"{cfg.s3_prefix}/compaction/{scale_name}"
    clear_s3_prefix(spark, base)

    batches, cached_df = _generate_clean_batches(spark, cfg, scale_cfg)
    try:
        paths = {
            "by_date_before": f"{base}/by_date_before",
            "by_date_after": f"{base}/by_date_after",
            "by_date_zorder_after": f"{base}/by_date_zorder_after",
            "by_date_station_before": f"{base}/by_date_station_before",
            "by_date_station_after": f"{base}/by_date_station_after",
        }
        uris = {k: resolve_storage_path(v) for k, v in paths.items()}

        # Ghi dữ liệu cùng thứ tự micro-batch cho các biến thể
        w_date = _write_micro_batches(batches, uris["by_date_before"], ("event_date",))
        _write_micro_batches(batches, uris["by_date_after"], ("event_date",))
        _write_micro_batches(batches, uris["by_date_zorder_after"], ("event_date",))
        w_ds = _write_micro_batches(batches, uris["by_date_station_before"], ("event_date", "station_id"))
        _write_micro_batches(batches, uris["by_date_station_after"], ("event_date", "station_id"))

        # Thống kê trước compaction
        stats_date_before = delta_table_stats(spark, uris["by_date_before"])
        stats_ds_before = delta_table_stats(spark, uris["by_date_station_before"])

        # OPTIMIZE compaction trên by_date_after
        t0 = time.perf_counter()
        DeltaTable.forPath(spark, uris["by_date_after"]).optimize().executeCompaction()
        opt_date_s = round(time.perf_counter() - t0, 3)
        stats_date_after = delta_table_stats(spark, uris["by_date_after"])

        # OPTIMIZE ZORDER BY (station_id) trên by_date_zorder_after
        t1 = time.perf_counter()
        DeltaTable.forPath(spark, uris["by_date_zorder_after"]).optimize().executeZOrderBy("station_id")
        opt_zorder_s = round(time.perf_counter() - t1, 3)
        stats_zorder_after = delta_table_stats(spark, uris["by_date_zorder_after"])

        # OPTIMIZE compaction trên by_date_station_after
        t2 = time.perf_counter()
        DeltaTable.forPath(spark, uris["by_date_station_after"]).optimize().executeCompaction()
        opt_ds_s = round(time.perf_counter() - t2, 3)
        stats_ds_after = delta_table_stats(spark, uris["by_date_station_after"])

        # Thử VACUUM trên bản sao riêng (S2) để chứng minh thu hồi file vật lý
        vacuum_info = None
        if scale_name == "s2":
            vac_path = f"{base}/vacuum_demo"
            vac_uri = resolve_storage_path(vac_path)
            _write_micro_batches(batches, vac_uri, ("event_date",))
            DeltaTable.forPath(spark, vac_uri).optimize().executeCompaction()
            phys_before_vac = s3_physical_stats(spark, vac_uri)

            try:
                prev_ret = spark.conf.get("spark.databricks.delta.retentionDurationCheck.enabled")
            except Exception:
                prev_ret = "true"
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            try:
                t3 = time.perf_counter()
                DeltaTable.forPath(spark, vac_uri).vacuum(retentionHours=0.0)
                vac_s = round(time.perf_counter() - t3, 3)
            finally:
                spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", prev_ret)
            phys_after_vac = s3_physical_stats(spark, vac_uri)
            reclaimed_bytes = phys_before_vac["physical_parquet_bytes"] - phys_after_vac["physical_parquet_bytes"]
            reclaimed_files = phys_before_vac["physical_parquet_files"] - phys_after_vac["physical_parquet_files"]
            vacuum_info = {
                "vacuum_wall_s": vac_s,
                "before": phys_before_vac,
                "after": phys_after_vac,
                "reclaimed_files": reclaimed_files,
                "reclaimed_bytes": reclaimed_bytes,
                "reclaimed_pct": round(
                    100.0 * reclaimed_bytes / max(1, phys_before_vac["physical_parquet_bytes"]), 2
                ),
            }
    finally:
        cached_df.unpersist()

    def _red(before: int, after: int) -> float:
        return round(100.0 * (before - after) / max(1, before), 2)

    return {
        "scale": scale_name,
        "stations": scale_cfg.stations,
        "num_batches": scale_cfg.num_batches,
        "rows_per_station_per_batch": scale_cfg.rows_per_station_per_batch,
        "total_rows": stats_date_before["row_count"],
        "write_microbatches_wall_s": {"by_date": w_date, "by_date_station": w_ds},
        "optimize_wall_s": {
            "by_date_optimize": opt_date_s,
            "by_date_zorder_station_id": opt_zorder_s,
            "by_date_station_optimize": opt_ds_s,
        },
        "file_reduction_pct": {
            "by_date": _red(stats_date_before["num_files"], stats_date_after["num_files"]),
            "by_date_zorder": _red(stats_date_before["num_files"], stats_zorder_after["num_files"]),
            "by_date_station": _red(stats_ds_before["num_files"], stats_ds_after["num_files"]),
        },
        "variants": {
            "by_date_before": stats_date_before,
            "by_date_after": stats_date_after,
            "by_date_zorder_after": stats_zorder_after,
            "by_date_station_before": stats_ds_before,
            "by_date_station_after": stats_ds_after,
        },
        "vacuum_demo": vacuum_info,
        "tables": paths,
    }


def run_compaction_partition_experiment(spark, cfg: BenchmarkConfig) -> dict:
    """Chạy đầy đủ thí nghiệm Compaction & Partitioning ở hai quy mô S2 (50 trạm) và S0 (5 trạm)."""
    print("\n=== [Thuc nghiem 2] Compaction & Partitioning (S2 & S0) ===", flush=True)
    res_s2 = _run_scale_compaction(spark, cfg, "s2", cfg.compaction_s2)
    res_s0 = _run_scale_compaction(spark, cfg, "s0", cfg.compaction_s0)
    return {
        "experiment": "compaction_and_partitioning",
        "s2": res_s2,
        "s0": res_s0,
    }
