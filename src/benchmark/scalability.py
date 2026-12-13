"""Thực nghiệm 1: Đánh giá khả năng mở rộng (Streaming S0/S1/S2 và Volume 1 giờ S0/S1/S2)."""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Sequence

from gold.config import GoldConfig, load_gold_config
from gold.hourly import run_hourly_pipeline
from gold.reference import init_all_reference_tables
from ingestion.bronze import start_bronze_stream
from ingestion.config import BronzeConfig, load_bronze_config, resolve_storage_path
from silver.config import SilverConfig, load_silver_config
from silver.pipeline import start_silver_stream
from silver.rules import apply_batch_q7_q8
from silver.validate_batch import run_validate_batch
from simulator.config import build_stations, load_config as load_sim_config, parse_time
from simulator.publisher import MqttPublisher
from simulator.runner import SentLog, run as run_simulator

from .common import (
    KafkaPublisher,
    clear_s3_prefix,
    compute_percentiles,
    delta_table_stats,
    extrapolate_storage_from_1h,
    get_topic_high_watermarks,
    recreate_kafka_topic,
)
from .config import BenchmarkConfig, ScenarioSpec


def _streaming_prefix(cfg: BenchmarkConfig, code: str) -> str:
    return f"{cfg.s3_prefix}/streaming/{code.lower()}"


def _volume_prefix(cfg: BenchmarkConfig, code: str) -> str:
    return f"{cfg.s3_prefix}/volume/{code.lower()}"


def _collect_progress(query, seen_ids: set[int], out: List[dict]) -> None:
    for p in query.recentProgress or []:
        bid = int(p.get("batchId", -1))
        if bid >= 0 and bid not in seen_ids:
            seen_ids.add(bid)
            num_rows = int(p.get("numInputRows", 0) or 0)
            if num_rows > 0:
                out.append(
                    {
                        "batch_id": bid,
                        "num_input_rows": num_rows,
                        "batch_duration_ms": int(p.get("batchDuration", 0) or 0),
                        "input_rows_per_sec": round(float(p.get("inputRowsPerSecond", 0.0) or 0.0), 2),
                        "processed_rows_per_sec": round(float(p.get("processedRowsPerSecond", 0.0) or 0.0), 2),
                    }
                )


def run_streaming_scenario(
    spark,
    cfg: BenchmarkConfig,
    scenario: ScenarioSpec,
    kafka_topic: Optional[str] = None,
    recreate_topic: bool = True,
    sent_log_dir: str = "data/reconcile",
) -> dict:
    """Chạy thí nghiệm streaming thời gian thực (MQTT -> Bridge -> Kafka -> Bronze -> Silver) cho một kịch bản."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    code = scenario.code
    prefix = _streaming_prefix(cfg, code)
    topic = kafka_topic or f"{cfg.streaming.kafka_topic_prefix}_{code.lower()}"

    print(f"\n=== [1A Streaming] Kich ban {code}: {scenario.label} | topic={topic} ===", flush=True)
    clear_s3_prefix(spark, prefix)
    if recreate_topic:
        recreate_kafka_topic(cfg.kafka_bootstrap, topic, scenario.kafka_partitions)

    # Khởi tạo ref.dim_station cho đủ số trạm của kịch bản
    g_cfg = load_gold_config(cfg.gold_config_path)
    g_cfg.dim_station_path = f"{prefix}/ref/dim_station"
    g_cfg.dim_district_path = f"{prefix}/ref/dim_district"
    g_cfg.dim_time_path = f"{prefix}/ref/dim_time"
    g_cfg.dim_date_path = f"{prefix}/ref/dim_date"
    g_cfg.dim_aqi_breakpoint_path = f"{prefix}/ref/dim_aqi_breakpoint"
    init_all_reference_tables(spark, g_cfg, overwrite=True, extra_stations=scenario.stations)

    b_cfg = load_bronze_config(cfg.bronze_config_path)
    b_cfg.kafka_bootstrap = cfg.kafka_bootstrap
    b_cfg.kafka_topic = topic
    b_cfg.starting_offsets = "earliest"
    b_cfg.max_offsets_per_trigger = 50000
    b_cfg.table_path = f"{prefix}/raw/telemetry"
    b_cfg.checkpoint_path = f"{prefix}/_checkpoints/raw"
    b_cfg.partition_by = ("ingest_date",)
    b_cfg.trigger_interval = cfg.streaming.trigger_interval
    b_cfg.available_now = False

    s_cfg = load_silver_config(cfg.silver_config_path)
    s_cfg.bronze_path = b_cfg.table_path
    s_cfg.cleansed_path = f"{prefix}/cleansed/telemetry"
    s_cfg.rejected_path = f"{prefix}/quarantine/telemetry_rejected"
    s_cfg.late_path = f"{prefix}/quarantine/telemetry_late"
    s_cfg.dim_station_path = g_cfg.dim_station_path
    s_cfg.checkpoint_path = f"{prefix}/_checkpoints/cleansed"
    s_cfg.partition_by = ("event_date",)
    s_cfg.trigger_interval = cfg.streaming.trigger_interval
    s_cfg.max_files_per_trigger = cfg.streaming.max_files_per_trigger
    s_cfg.available_now = False
    s_cfg.auto_init_dim_station = False

    bronze_uri = resolve_storage_path(b_cfg.table_path)
    cleansed_uri = resolve_storage_path(s_cfg.cleansed_path)

    # Tạo bảng rỗng Bronze trước nếu chưa có để Silver readStream khởi động ngay
    bronze_query = start_bronze_stream(spark, b_cfg)
    waited_b = 0.0
    while not DeltaTable.isDeltaTable(spark, bronze_uri) and waited_b < 20.0:
        time.sleep(0.5)
        waited_b += 0.5

    # Tạo cấu trúc rỗng cho Bronze nếu bridge chưa đẩy gói nào trong 20s đầu
    if not DeltaTable.isDeltaTable(spark, bronze_uri):
        from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

        empty_bronze_schema = StructType(
            [
                StructField("payload_raw", StringType(), True),
                StructField("source_stream", StringType(), True),
                StructField("source_partition", IntegerType(), True),
                StructField("source_offset", LongType(), True),
                StructField("source_key", StringType(), True),
                StructField("source_timestamp", TimestampType(), True),
                StructField("ingest_time", TimestampType(), True),
                StructField("ingest_date", StringType(), True),
            ]
        )
        spark.createDataFrame([], schema=empty_bronze_schema).withColumn(
            "ingest_date", F.to_date(F.col("ingest_time"))
        ).write.format("delta").mode("append").partitionBy("ingest_date").save(bronze_uri)

    silver_query = start_silver_stream(spark, s_cfg)
    time.sleep(2.0)

    sim_cfg = load_sim_config(cfg.simulator_config_path)
    sim_cfg.sim.interval_s = scenario.interval_s
    sim_cfg.sim.duration_s = cfg.streaming.duration_s
    sim_cfg.sim.speedup = cfg.streaming.speedup
    sim_cfg.sim.seed = cfg.streaming.seed
    sim_cfg.sim.start_time = datetime.now(timezone.utc)
    sim_cfg.mqtt.host = cfg.mqtt_host
    sim_cfg.mqtt.port = cfg.mqtt_port
    sim_cfg.mqtt.topic_template = f"{cfg.mqtt_prefix}/{{district_code}}/{{station_id}}/telemetry"

    stations = build_stations(sim_cfg.stations, scenario.stations, sim_cfg.sim.seed)
    sent_log_path = os.path.join(sent_log_dir, f"bench_sent_{code.lower()}.jsonl")
    pub = MqttPublisher(cfg.mqtt_host, cfg.mqtt_port, client_id=f"bench-sim-{code.lower()}-{int(time.time())}")
    sent_log = SentLog(sent_log_path)

    bronze_batches: List[dict] = []
    bronze_seen: set[int] = set()
    silver_batches: List[dict] = []
    silver_seen: set[int] = set()

    try:
        sim_summary = run_simulator(sim_cfg, stations, pub, sent_log, flush_on_exit=True, log_every_s=15.0)
    finally:
        sent_log.close()

    expected_transmissions = int(sim_summary["transmissions"])
    expected_unique = int(sim_summary["unique_packets_generated"])

    # Chờ Bronze & Silver tiêu thụ hết toàn bộ gói vừa gửi
    drain_deadline = time.monotonic() + cfg.streaming.drain_timeout_s
    bronze_drained = False
    silver_drained = False
    while time.monotonic() < drain_deadline:
        _collect_progress(bronze_query, bronze_seen, bronze_batches)
        _collect_progress(silver_query, silver_seen, silver_batches)

        hwms = get_topic_high_watermarks(cfg.kafka_bootstrap, topic)
        kafka_total = sum(max(0, v) for v in hwms.values())

        bronze_count = spark.read.format("delta").load(bronze_uri).count() if DeltaTable.isDeltaTable(spark, bronze_uri) else 0
        if kafka_total >= expected_transmissions and bronze_count >= kafka_total:
            b_stat = bronze_query.status
            if not b_stat.get("isTriggerActive") and not b_stat.get("isDataAvailable"):
                bronze_drained = True

        if bronze_drained and DeltaTable.isDeltaTable(spark, cleansed_uri):
            s_stat = silver_query.status
            if not s_stat.get("isTriggerActive") and not s_stat.get("isDataAvailable"):
                silver_drained = True
                break
        time.sleep(2.0)

    _collect_progress(bronze_query, bronze_seen, bronze_batches)
    _collect_progress(silver_query, silver_seen, silver_batches)

    bronze_query.stop()
    silver_query.stop()

    # Đọc sent_log để xác định gói bình thường (không gắn nhãn late, clock_skew, dup)
    normal_pids: set[str] = set()
    fault_pids: set[str] = set()
    all_sent_pids: set[str] = set()
    with open(sent_log_path, encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            rec = json.loads(line)
            pid = str(rec["packet_id"])
            all_sent_pids.add(pid)
            tags = set(rec.get("tags") or [])
            if tags & {"late", "late_beyond_wm", "clock_skew", "dup", "offline_replay"}:
                fault_pids.add(pid)
            else:
                normal_pids.add(pid)
    normal_pids -= fault_pids

    raw_df = spark.read.format("delta").load(bronze_uri)
    raw_pids = {
        str(r["_pid"])
        for r in raw_df.select(F.get_json_object(F.col("payload_raw"), "$.packet_id").alias("_pid"))
        .distinct()
        .collect()
        if r["_pid"]
    }
    raw_unique = len(raw_pids)
    missing_unique = len(all_sent_pids - raw_pids)

    cln_df = spark.read.format("delta").load(cleansed_uri) if DeltaTable.isDeltaTable(spark, cleansed_uri) else None
    cln_rows = cln_df.count() if cln_df is not None else 0
    cln_distinct_keys = (
        cln_df.select("station_id", "event_time").distinct().count() if cln_df is not None else 0
    )

    mqtt_kafka_ms: List[float] = []
    bronze_lat_s: List[float] = []
    silver_lat_s: List[float] = []
    e2e_lat_s: List[float] = []

    if cln_df is not None and cln_rows > 0:
        joined = (
            cln_df.alias("c")
            .join(
                raw_df.select("source_stream", "source_partition", "source_offset", "source_timestamp").alias("r"),
                on=["source_stream", "source_partition", "source_offset"],
                how="left",
            )
            .filter(~F.array_contains(F.col("rules_failed"), "Q4"))
            .select(
                "packet_id",
                (
                    (F.unix_millis(F.col("source_timestamp")) - F.unix_millis(F.col("event_time")))
                ).alias("mqtt_kafka_ms"),
                (
                    (F.unix_millis(F.col("ingest_time")) - F.unix_millis(F.col("event_time"))) / F.lit(1000.0)
                ).alias("bronze_s"),
                (
                    (F.unix_millis(F.col("processed_time")) - F.unix_millis(F.col("ingest_time"))) / F.lit(1000.0)
                ).alias("silver_s"),
                (
                    (F.unix_millis(F.col("processed_time")) - F.unix_millis(F.col("event_time"))) / F.lit(1000.0)
                ).alias("e2e_s"),
            )
            .collect()
        )
        for row in joined:
            if row["packet_id"] not in normal_pids:
                continue
            if row["mqtt_kafka_ms"] is not None:
                mqtt_kafka_ms.append(max(0.0, float(row["mqtt_kafka_ms"])))
            if row["bronze_s"] is not None:
                bronze_lat_s.append(max(0.0, float(row["bronze_s"])))
            if row["silver_s"] is not None:
                silver_lat_s.append(max(0.0, float(row["silver_s"])))
            if row["e2e_s"] is not None:
                e2e_lat_s.append(max(0.0, float(row["e2e_s"])))

    bronze_rates = [b["processed_rows_per_sec"] for b in bronze_batches if b["processed_rows_per_sec"] > 0]
    silver_rates = [b["processed_rows_per_sec"] for b in silver_batches if b["processed_rows_per_sec"] > 0]

    return {
        "scenario": code,
        "label": scenario.label,
        "stations": scenario.stations,
        "interval_s": scenario.interval_s,
        "target_rate_rps": scenario.target_rate_rps,
        "kafka_topic": topic,
        "kafka_partitions": scenario.kafka_partitions,
        "sim_wall_s": sim_summary["wall_seconds"],
        "sim_max_lag_s": sim_summary["max_lag_s"],
        "unique_packets_sent": expected_unique,
        "transmissions_sent": expected_transmissions,
        "bronze_drained": bronze_drained,
        "silver_drained": silver_drained,
        "bronze_rows": int(raw_df.count()),
        "bronze_unique_packets": int(raw_unique),
        "missing_unique_packets": int(missing_unique),
        "cleansed_rows": int(cln_rows),
        "duplicate_business_keys": int(cln_rows - cln_distinct_keys),
        "actual_ingest_rate_rps": round(expected_transmissions / sim_summary["wall_seconds"], 2)
        if sim_summary["wall_seconds"] > 0
        else 0.0,
        "bronze_stream_rate_rps": compute_percentiles(bronze_rates),
        "silver_stream_rate_rps": compute_percentiles(silver_rates),
        "latency": {
            "mqtt_to_kafka_ms": compute_percentiles(mqtt_kafka_ms),
            "bronze_ingest_s": compute_percentiles(bronze_lat_s),
            "silver_process_s": compute_percentiles(silver_lat_s),
            "e2e_stream_s": compute_percentiles(e2e_lat_s),
        },
        "bronze_batches_count": len(bronze_batches),
        "silver_batches_count": len(silver_batches),
    }


def run_volume_scenario(spark, cfg: BenchmarkConfig, scenario: ScenarioSpec) -> dict:
    """Chạy thí nghiệm khối lượng 1 giờ (3.600s mô phỏng) cho kịch bản S0/S1/S2: thông lượng, nén & Gold."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    code = scenario.code
    prefix = _volume_prefix(cfg, code)
    topic = f"{cfg.volume.kafka_topic_prefix}_{code.lower()}"

    print(f"\n=== [1B Volume 1h] Kich ban {code}: {scenario.label} | topic={topic} ===", flush=True)
    clear_s3_prefix(spark, prefix)
    recreate_kafka_topic(cfg.kafka_bootstrap, topic, scenario.kafka_partitions)

    g_cfg = load_gold_config(cfg.gold_config_path)
    g_cfg.dim_station_path = f"{prefix}/ref/dim_station"
    g_cfg.dim_district_path = f"{prefix}/ref/dim_district"
    g_cfg.dim_time_path = f"{prefix}/ref/dim_time"
    g_cfg.dim_date_path = f"{prefix}/ref/dim_date"
    g_cfg.dim_aqi_breakpoint_path = f"{prefix}/ref/dim_aqi_breakpoint"
    g_cfg.cleansed_path = f"{prefix}/cleansed/telemetry"
    g_cfg.late_path = f"{prefix}/quarantine/telemetry_late"
    g_cfg.rejected_path = f"{prefix}/quarantine/telemetry_rejected"
    g_cfg.bronze_path = f"{prefix}/raw/telemetry"
    g_cfg.fact_hourly_path = f"{prefix}/curated/fact_aq_hourly"
    g_cfg.fact_daily_path = f"{prefix}/curated/fact_aq_daily"
    g_cfg.agg_district_hourly_path = f"{prefix}/curated/agg_district_hourly"
    g_cfg.agg_district_daily_path = f"{prefix}/curated/agg_district_daily"
    g_cfg.ops_run_log_path = f"{prefix}/ops/pipeline_run_log"
    init_all_reference_tables(spark, g_cfg, overwrite=True, extra_stations=scenario.stations)

    sim_cfg = load_sim_config(cfg.simulator_config_path)
    sim_cfg.sim.interval_s = scenario.interval_s
    sim_cfg.sim.duration_s = cfg.volume.duration_s
    sim_cfg.sim.speedup = cfg.volume.speedup
    sim_cfg.sim.seed = cfg.volume.seed
    sim_cfg.sim.start_time = parse_time(cfg.volume.start_time)
    sim_cfg.faults.enabled = True
    stations = build_stations(sim_cfg.stations, scenario.stations, sim_cfg.sim.seed)

    kpub = KafkaPublisher(cfg.kafka_bootstrap, topic)
    sent_log = SentLog(None)
    sim_summary = run_simulator(sim_cfg, stations, kpub, sent_log, flush_on_exit=True, log_every_s=0.0)
    raw_json_bytes = kpub.total_payload_bytes
    avg_packet_bytes = kpub.avg_packet_bytes
    publish_wall_s = kpub.wall_seconds

    # 1. P1 Bronze (availableNow)
    b_cfg = BronzeConfig(
        kafka_bootstrap=cfg.kafka_bootstrap,
        kafka_topic=topic,
        starting_offsets="earliest",
        max_offsets_per_trigger=cfg.volume.max_offsets_per_trigger,
        fail_on_data_loss=True,
        table_path=g_cfg.bronze_path,
        checkpoint_path=f"{prefix}/_checkpoints/raw",
        partition_by=("ingest_date",),
        app_name=f"bench-vol-bronze-{code.lower()}",
        available_now=True,
    )
    t0 = time.perf_counter()
    bq = start_bronze_stream(spark, b_cfg)
    bq.awaitTermination()
    if bq.exception() is not None:
        raise bq.exception()
    bronze_wall_s = round(time.perf_counter() - t0, 3)

    bronze_uri = resolve_storage_path(b_cfg.table_path)
    bronze_stats = delta_table_stats(spark, bronze_uri)
    bronze_rps = round(bronze_stats["row_count"] / bronze_wall_s, 2) if bronze_wall_s > 0 else 0.0

    # 2. P2 Silver (availableNow, tắt Q4 vì dữ liệu lịch sử 1h)
    s_cfg = load_silver_config(cfg.silver_config_path)
    s_cfg.bronze_path = g_cfg.bronze_path
    s_cfg.cleansed_path = g_cfg.cleansed_path
    s_cfg.rejected_path = g_cfg.rejected_path
    s_cfg.late_path = g_cfg.late_path
    s_cfg.dim_station_path = g_cfg.dim_station_path
    s_cfg.checkpoint_path = f"{prefix}/_checkpoints/cleansed"
    s_cfg.partition_by = ("event_date",)
    s_cfg.max_files_per_trigger = cfg.volume.max_files_per_trigger
    s_cfg.available_now = True
    s_cfg.auto_init_dim_station = False
    s_cfg.clock_skew_enabled = False

    t1 = time.perf_counter()
    sq = start_silver_stream(spark, s_cfg)
    sq.awaitTermination()
    if sq.exception() is not None:
        raise sq.exception()
    silver_wall_s = round(time.perf_counter() - t1, 3)

    cleansed_uri = resolve_storage_path(s_cfg.cleansed_path)
    silver_stats = delta_table_stats(spark, cleansed_uri)
    rejected_stats = delta_table_stats(spark, resolve_storage_path(s_cfg.rejected_path))
    late_stats = delta_table_stats(spark, resolve_storage_path(s_cfg.late_path))
    silver_rps = round(bronze_stats["row_count"] / silver_wall_s, 2) if silver_wall_s > 0 else 0.0

    cln_df = spark.read.format("delta").load(cleansed_uri)
    distinct_keys = cln_df.select("station_id", "event_time").distinct().count()
    dup_keys = silver_stats["row_count"] - distinct_keys

    # 3. Q7/Q8 Batch validate (kiểm tra bất biến ở 0.5s)
    t2 = time.perf_counter()
    q78_res = run_validate_batch(spark, s_cfg)
    q78_wall_s = round(time.perf_counter() - t2, 3)
    q78_rps = round(q78_res["rows_scanned"] / q78_wall_s, 2) if q78_wall_s > 0 else 0.0

    # 4. P3 Gold Hourly
    expected_per_hour = int(round(3600.0 / scenario.interval_s))
    t3 = time.perf_counter()
    gold_res = run_hourly_pipeline(
        spark,
        g_cfg,
        expected_count=expected_per_hour,
        interval_s=scenario.interval_s,
        respect_watermark=False,
        skip_ops_log=True,
    )
    gold_wall_s = round(time.perf_counter() - t3, 3)
    fact_hourly_stats = delta_table_stats(spark, resolve_storage_path(g_cfg.fact_hourly_path))
    agg_hourly_stats = delta_table_stats(spark, resolve_storage_path(g_cfg.agg_district_hourly_path))

    total_lakehouse_bytes = (
        bronze_stats["size_bytes"]
        + silver_stats["size_bytes"]
        + rejected_stats["size_bytes"]
        + late_stats["size_bytes"]
        + fact_hourly_stats["size_bytes"]
        + agg_hourly_stats["size_bytes"]
    )

    return {
        "scenario": code,
        "label": scenario.label,
        "stations": scenario.stations,
        "interval_s": scenario.interval_s,
        "target_rate_rps": scenario.target_rate_rps,
        "kafka_topic": topic,
        "kafka_partitions": scenario.kafka_partitions,
        "sim_unique_packets": int(sim_summary["unique_packets_generated"]),
        "sim_transmissions": int(sim_summary["transmissions"]),
        "kafka_publish_wall_s": publish_wall_s,
        "kafka_publish_rps": round(kpub.messages_sent / publish_wall_s, 2) if publish_wall_s > 0 else 0.0,
        "raw_json_bytes": int(raw_json_bytes),
        "avg_packet_bytes": avg_packet_bytes,
        "throughput": {
            "bronze_wall_s": bronze_wall_s,
            "bronze_rows_per_sec": bronze_rps,
            "silver_wall_s": silver_wall_s,
            "silver_rows_per_sec": silver_rps,
            "q7_q8_wall_s": q78_wall_s,
            "q7_q8_rows_per_sec": q78_rps,
            "gold_hourly_wall_s": gold_wall_s,
        },
        "quality_and_integrity": {
            "duplicate_business_keys": int(dup_keys),
            "q7_flagged": int(q78_res["q7_flagged"]),
            "q8_flagged": int(q78_res["q8_flagged"]),
            "q8_flagged_pct": round(100.0 * q78_res["q8_flagged"] / max(1, q78_res["rows_scanned"]), 3),
            "rejected_rows": rejected_stats["row_count"],
            "late_rows": late_stats["row_count"],
            "station_hours_written": int(gold_res["station_hours_written"]),
            "district_hours_written": int(gold_res["district_hours_written"]),
        },
        "storage": {
            "raw_json": extrapolate_storage_from_1h(raw_json_bytes),
            "bronze": {**bronze_stats, "extrapolated": extrapolate_storage_from_1h(bronze_stats["size_bytes"])},
            "silver": {**silver_stats, "extrapolated": extrapolate_storage_from_1h(silver_stats["size_bytes"])},
            "fact_hourly": {
                **fact_hourly_stats,
                "extrapolated": extrapolate_storage_from_1h(fact_hourly_stats["size_bytes"]),
            },
            "agg_district_hourly": agg_hourly_stats,
            "total_lakehouse": extrapolate_storage_from_1h(total_lakehouse_bytes),
            "compression_ratio_raw_json_to_bronze": round(raw_json_bytes / bronze_stats["size_bytes"], 2)
            if bronze_stats["size_bytes"] > 0
            else 0.0,
            "compression_ratio_raw_json_to_silver": round(raw_json_bytes / silver_stats["size_bytes"], 2)
            if silver_stats["size_bytes"] > 0
            else 0.0,
        },
        "tables": {
            "raw": g_cfg.bronze_path,
            "cleansed": g_cfg.cleansed_path,
            "fact_hourly": g_cfg.fact_hourly_path,
            "agg_district_hourly": g_cfg.agg_district_hourly_path,
        },
    }
