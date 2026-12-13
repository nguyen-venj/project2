"""Thực nghiệm 3: Kiểm chứng Schema Evolution (v1.0 -> v2.0, backfill từ Raw, Delta Time Travel)."""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from typing import List

from ingestion.bronze import transform_kafka_to_bronze
from ingestion.config import resolve_storage_path
from silver.config import SilverConfig, load_silver_config
from silver.pipeline import merge_cleansed
from silver.reference import ensure_dim_station, get_active_station_ids
from silver.rules import detect_unknown_json_fields, split_and_clean_batch
from simulator.config import build_stations, load_config as load_sim_config, parse_time
from simulator.publisher import ListPublisher
from simulator.runner import SentLog, run as run_simulator

from .common import clear_s3_prefix, delta_table_stats
from .config import BenchmarkConfig


def _make_bronze_batch(spark, messages: List[tuple], start_offset: int, stations: list, stream_name: str):
    from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

    kafka_schema = StructType(
        [
            StructField("value", BinaryType(), False),
            StructField("topic", StringType(), False),
            StructField("partition", IntegerType(), False),
            StructField("offset", LongType(), False),
            StructField("key", BinaryType(), True),
            StructField("timestamp", TimestampType(), False),
        ]
    )
    part_map = {st.station_id: idx for idx, st in enumerate(stations)}
    rows = []
    for idx, (topic, payload) in enumerate(messages):
        sid = topic.split("/")[2]
        et = datetime.fromisoformat(json.loads(payload)["event_time"].replace("Z", "+00:00"))
        rows.append((payload.encode("utf-8"), stream_name, part_map[sid], start_offset + idx, sid.encode("utf-8"), et))
    return transform_kafka_to_bronze(spark.createDataFrame(rows, schema=kafka_schema))


def _generate_phase_messages(
    cfg: BenchmarkConfig,
    start_time: datetime,
    schema_ver: str,
    extra_sensors: tuple[str, ...],
    packets_target: int,
    inject_invalid_pm1: bool = False,
) -> tuple[list, list]:
    se = cfg.schema_evolution
    sim_cfg = load_sim_config(cfg.simulator_config_path)
    sim_cfg.sim.interval_s = se.interval_s
    sim_cfg.sim.speedup = 0.0
    sim_cfg.sim.seed = se.seed
    sim_cfg.sim.start_time = start_time
    sim_cfg.sim.schema_ver = schema_ver
    sim_cfg.sim.extra_sensors = extra_sensors
    sim_cfg.faults.enabled = False
    stations = build_stations(sim_cfg.stations, se.stations, se.seed)
    steps = max(1, packets_target // len(stations))
    sim_cfg.sim.duration_s = steps * se.interval_s

    pub = ListPublisher()
    run_simulator(sim_cfg, stations, pub, SentLog(None), flush_on_exit=True, log_every_s=0.0)
    msgs = pub.messages[:packets_target]
    if inject_invalid_pm1 and msgs:
        topic0, payload0 = msgs[0]
        obj = json.loads(payload0)
        obj["pm1"] = -10.0  # Vi phạm Q5 (ngoài miền [0, 5000])
        msgs[0] = (topic0, json.dumps(obj, ensure_ascii=False, separators=(",", ":")))
    return msgs, stations


def run_schema_evolution_experiment(spark, cfg: BenchmarkConfig) -> dict:
    """Chạy 4 pha Schema Evolution trên Bronze + Silver và kiểm chứng Delta Time Travel."""
    from pyspark.sql import functions as F

    print("\n=== [Thuc nghiem 3] Schema Evolution (v1.0 -> v2.0 + Backfill + Time Travel) ===", flush=True)
    se = cfg.schema_evolution
    base = f"{cfg.s3_prefix}/schema_evolution"
    clear_s3_prefix(spark, base)

    raw_path = f"{base}/raw/telemetry"
    cleansed_path = f"{base}/cleansed/telemetry"
    dim_path = f"{base}/ref/dim_station"
    raw_uri = resolve_storage_path(raw_path)
    cleansed_uri = resolve_storage_path(cleansed_path)

    ensure_dim_station(spark, dim_path, cfg.simulator_config_path, extra_stations=se.stations)
    valid_ids = get_active_station_ids(spark, dim_path)

    s_cfg_v1 = load_silver_config(cfg.silver_config_path)
    s_cfg_v1.bronze_path = raw_path
    s_cfg_v1.cleansed_path = cleansed_path
    s_cfg_v1.dim_station_path = dim_path
    s_cfg_v1.partition_by = ("event_date",)
    s_cfg_v1.clock_skew_enabled = False
    s_cfg_v1.auto_init_dim_station = False

    t_start = parse_time(se.start_time)
    step_span_s = (se.packets_per_phase // se.stations) * se.interval_s
    stream_name = "aq.telemetry.bench_schema_evo"

    # Pha 1: Baseline v1.0 (500 gói)
    msgs_p1, stations = _generate_phase_messages(cfg, t_start, se.v1_ver, (), se.packets_per_phase)
    bronze_p1 = _make_bronze_batch(spark, msgs_p1, 1, stations, stream_name)
    bronze_p1.write.format("delta").mode("append").partitionBy("ingest_date").save(raw_uri)

    cln_p1, rej_p1, _, _ = split_and_clean_batch(bronze_p1, valid_ids, s_cfg_v1)
    merge_cleansed(spark, cln_p1, cleansed_uri, s_cfg_v1.partition_by)
    p1_stats = delta_table_stats(spark, cleansed_uri)
    p1_cols = spark.read.format("delta").load(cleansed_uri).columns

    # Pha 2: Nguồn gửi v2.0 (thêm pm1, voc), Silver vẫn chạy v1.0 -> cảnh báo trường lạ, không rớt dữ liệu
    t_p2 = t_start + timedelta(seconds=step_span_s)
    msgs_p2, _ = _generate_phase_messages(cfg, t_p2, se.v2_ver, se.extra_sensors, se.packets_per_phase)
    bronze_p2 = _make_bronze_batch(spark, msgs_p2, 1 + len(msgs_p1), stations, stream_name)
    bronze_p2.write.format("delta").mode("append").partitionBy("ingest_date").save(raw_uri)

    unknown_detected = detect_unknown_json_fields(bronze_p2, s_cfg_v1.extra_measurement_columns)
    cln_p2, rej_p2, _, _ = split_and_clean_batch(bronze_p2, valid_ids, s_cfg_v1)
    merge_cleansed(spark, cln_p2, cleansed_uri, s_cfg_v1.partition_by)
    p2_stats = delta_table_stats(spark, cleansed_uri)
    p2_cols = spark.read.format("delta").load(cleansed_uri).columns

    # Kiểm chứng Bronze giữ nguyên payload gốc của Pha 2 (chứa pm1 và voc)
    raw_p2_with_pm1 = (
        spark.read.format("delta")
        .load(raw_uri)
        .filter(F.get_json_object(F.col("payload_raw"), "$.schema_ver") == se.v2_ver)
        .filter(F.get_json_object(F.col("payload_raw"), "$.pm1").isNotNull())
        .count()
    )

    # Pha 3: Nâng cấp Silver lên v2.0 với Delta mergeSchema=True (500 gói v2.0 tiếp theo, chèn 1 gói pm1=-10.0)
    t_p3 = t_p2 + timedelta(seconds=step_span_s)
    msgs_p3, _ = _generate_phase_messages(
        cfg, t_p3, se.v2_ver, se.extra_sensors, se.packets_per_phase, inject_invalid_pm1=True
    )
    bronze_p3 = _make_bronze_batch(spark, msgs_p3, 1 + len(msgs_p1) + len(msgs_p2), stations, stream_name)
    bronze_p3.write.format("delta").mode("append").partitionBy("ingest_date").save(raw_uri)

    s_cfg_v2 = SilverConfig(**{**s_cfg_v1.__dict__})
    s_cfg_v2.extra_measurement_columns = se.extra_sensors
    s_cfg_v2.merge_schema = True
    s_cfg_v2.physical_bounds = {**s_cfg_v1.physical_bounds, **se.extra_bounds}

    t_merge0 = time.perf_counter()
    cln_p3, rej_p3, _, _ = split_and_clean_batch(bronze_p3, valid_ids, s_cfg_v2)
    merge_cleansed(
        spark,
        cln_p3,
        cleansed_uri,
        s_cfg_v2.partition_by,
        extra_columns=s_cfg_v2.extra_measurement_columns,
        merge_schema=True,
    )
    p3_merge_s = round(time.perf_counter() - t_merge0, 3)

    p3_stats = delta_table_stats(spark, cleansed_uri)
    cln_p3_df = spark.read.format("delta").load(cleansed_uri)
    p3_cols = cln_p3_df.columns
    p3_by_ver = {
        r["schema_ver"]: {
            "rows": int(r["cnt"]),
            "pm1_non_null": int(r["pm1_nn"]),
            "voc_non_null": int(r["voc_nn"]),
        }
        for r in cln_p3_df.groupBy("schema_ver")
        .agg(
            F.count("*").alias("cnt"),
            F.count("pm1").alias("pm1_nn"),
            F.count("voc").alias("voc_nn"),
        )
        .collect()
    }
    p3_q5_invalid = cln_p3_df.filter(
        (F.col("quality_flag") == "INVALID_PARTIAL") & F.array_contains(F.col("rules_failed"), "Q5")
    ).count()

    # Pha 4: Backfill các gói Pha 2 từ Raw để khôi phục pm1, voc bị bỏ qua khi Silver còn v1.0
    raw_v2_p2_df = spark.read.format("delta").load(raw_uri).filter(
        (F.col("source_offset") > len(msgs_p1)) & (F.col("source_offset") <= len(msgs_p1) + len(msgs_p2))
    )
    t_bf0 = time.perf_counter()
    bf_df, _, _, _ = split_and_clean_batch(raw_v2_p2_df, valid_ids, s_cfg_v2)
    merge_cleansed(
        spark,
        bf_df,
        cleansed_uri,
        s_cfg_v2.partition_by,
        extra_columns=s_cfg_v2.extra_measurement_columns,
        merge_schema=True,
        backfill_extra_cols=True,
    )
    p4_backfill_s = round(time.perf_counter() - t_bf0, 3)

    p4_stats = delta_table_stats(spark, cleansed_uri)
    cln_p4_df = spark.read.format("delta").load(cleansed_uri)
    p4_by_ver = {
        r["schema_ver"]: {
            "rows": int(r["cnt"]),
            "pm1_non_null": int(r["pm1_nn"]),
            "voc_non_null": int(r["voc_nn"]),
            "avg_pm1": round(float(r["avg_pm1"]), 2) if r["avg_pm1"] is not None else None,
            "avg_voc": round(float(r["avg_voc"]), 2) if r["avg_voc"] is not None else None,
        }
        for r in cln_p4_df.groupBy("schema_ver")
        .agg(
            F.count("*").alias("cnt"),
            F.count("pm1").alias("pm1_nn"),
            F.count("voc").alias("voc_nn"),
            F.avg("pm1").alias("avg_pm1"),
            F.avg("voc").alias("avg_voc"),
        )
        .collect()
    }
    distinct_keys_p4 = cln_p4_df.select("station_id", "event_time").distinct().count()

    # Kiểm chứng Delta Time Travel đọc lại version 0 (Pha 1)
    tt_v0_df = spark.read.format("delta").option("versionAsOf", int(p1_stats["version"])).load(cleansed_uri)
    tt_v0_info = {
        "version": int(p1_stats["version"]),
        "column_count": len(tt_v0_df.columns),
        "row_count": int(tt_v0_df.count()),
    }

    return {
        "experiment": "schema_evolution",
        "extra_sensors": list(se.extra_sensors),
        "tables": {
            "raw": raw_path,
            "cleansed": cleansed_path,
        },
        "phase_1_v1_baseline": {
            "delta_version": p1_stats["version"],
            "column_count": len(p1_cols),
            "row_count": p1_stats["row_count"],
            "rejected_count": int(rej_p1.count()),
        },
        "phase_2_v2_source_silver_v1": {
            "delta_version": p2_stats["version"],
            "column_count": len(p2_cols),
            "row_count": p2_stats["row_count"],
            "rejected_count": int(rej_p2.count()),
            "unknown_fields_detected": unknown_detected,
            "raw_v2_packets_preserved": int(raw_p2_with_pm1),
        },
        "phase_3_silver_v2_merge_schema": {
            "delta_version": p3_stats["version"],
            "merge_wall_s": p3_merge_s,
            "column_count": len(p3_cols),
            "added_columns": [c for c in p3_cols if c not in p1_cols],
            "row_count": p3_stats["row_count"],
            "rejected_count": int(rej_p3.count()),
            "q5_invalid_partial_on_new_sensor": int(p3_q5_invalid),
            "by_schema_ver": p3_by_ver,
        },
        "phase_4_backfill_and_time_travel": {
            "delta_version": p4_stats["version"],
            "backfill_wall_s": p4_backfill_s,
            "column_count": len(p3_cols),
            "row_count": p4_stats["row_count"],
            "duplicate_business_keys": int(p4_stats["row_count"] - distinct_keys_p4),
            "by_schema_ver": p4_by_ver,
            "time_travel_v0": tt_v0_info,
        },
    }
