"""Kiểm thử tự động cho các mở rộng Tuần 12 - 13 (Bridge prefix, Simulator extra sensors, Silver schema evolution, Compaction & Benchmark)."""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))

from benchmark.common import compute_percentiles, extrapolate_storage_from_1h  # noqa: E402
from benchmark.compaction import run_compaction_partition_experiment  # noqa: E402
from benchmark.config import CompactionScaleConfig, load_benchmark_config  # noqa: E402
from benchmark.schema_evolution import run_schema_evolution_experiment  # noqa: E402
from bridge.bridge import station_from_topic  # noqa: E402
from silver.config import SilverConfig  # noqa: E402
from silver.pipeline import merge_cleansed  # noqa: E402
from silver.rules import detect_unknown_json_fields, split_and_clean_batch  # noqa: E402
from simulator.model import MEASUREMENTS, PacketFactory  # noqa: E402


def test_bridge_station_from_topic_prefix() -> None:
    assert station_from_topic("aq/cau-giay/ST01/telemetry") == "ST01"
    assert station_from_topic("bench/cau-giay/ST01/telemetry", prefix="bench") == "ST01"
    assert station_from_topic("aq/cau-giay/ST01/telemetry", prefix="bench") is None
    assert station_from_topic("bench/cau-giay/ST01/telemetry", prefix="aq") is None


def test_simulator_extra_sensors_isolated_rng() -> None:
    t0 = datetime(2026, 12, 11, 8, 0, 0, tzinfo=timezone.utc)
    f_base = PacketFactory("ST01", 1.0, seed=42, utc_offset_hours=7.0, schema_ver="1.0")
    f_ext1 = PacketFactory(
        "ST01", 1.0, seed=42, utc_offset_hours=7.0, schema_ver="2.0", extra_sensors=("pm1", "voc")
    )
    f_ext2 = PacketFactory(
        "ST01", 1.0, seed=42, utc_offset_hours=7.0, schema_ver="2.0", extra_sensors=("pm1", "voc")
    )

    p_base = f_base.next_packet(t0, 5.0)
    p_ext1 = f_ext1.next_packet(t0, 5.0)
    p_ext2 = f_ext2.next_packet(t0, 5.0)

    for col in MEASUREMENTS:
        assert p_ext1[col] == p_base[col]
    assert "pm1" not in p_base
    assert p_ext1["schema_ver"] == "2.0"
    assert p_ext1["pm1"] == p_ext2["pm1"] and p_ext1["voc"] == p_ext2["voc"]
    assert 0.0 <= p_ext1["pm1"] <= p_ext1["pm25"]
    assert p_ext1["voc"] >= 10.0


def test_benchmark_common_stats_and_extrapolation() -> None:
    stats = compute_percentiles([10.0, 20.0, 30.0, 40.0, 50.0])
    assert stats["count"] == 5
    assert stats["p50"] == 30.0
    assert stats["min"] == 10.0
    assert stats["max"] == 50.0
    assert compute_percentiles([])["count"] == 0

    ext = extrapolate_storage_from_1h(1024 * 1024)  # 1 MB/h
    assert ext["mb_1h"] == 1.0
    assert ext["mb_1d"] == 24.0
    assert ext["gb_30d"] == round(24.0 * 30.0 / 1024.0, 3)


@pytest.fixture(scope="module")
def bench_spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("bench_spark_warehouse")
    builder = (
        SparkSession.builder.appName("test-benchmark-local")
        .master("local[1]")
        .config("spark.driver.memory", "768m")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


def test_silver_unknown_field_detection_and_merge_schema_backfill(bench_spark, tmp_path: Path) -> None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

    t0 = datetime(2026, 12, 11, 1, 0, 0, tzinfo=timezone.utc)
    f_v1 = PacketFactory("ST01", 1.0, 42, 7.0, "1.0")
    f_v2 = PacketFactory("ST01", 1.0, 42, 7.0, "2.0", extra_sensors=("pm1", "voc"))

    p1 = f_v1.next_packet(t0, 5.0)
    from datetime import timedelta

    _ = f_v2.next_packet(t0, 5.0)
    p2 = f_v2.next_packet(t0 + timedelta(seconds=5), 5.0)
    p3 = f_v2.next_packet(t0 + timedelta(seconds=10), 5.0)
    p3["pm1"] = -5.0  # Q5

    schema = StructType(
        [
            StructField("payload_raw", StringType(), True),
            StructField("source_key", StringType(), True),
            StructField("source_partition", IntegerType(), False),
            StructField("source_offset", LongType(), False),
            StructField("ingest_time", TimestampType(), False),
        ]
    )

    def _to_bronze(items):
        return (
            bench_spark.createDataFrame(items, schema=schema)
            .withColumn("source_stream", F.lit("aq.telemetry.raw"))
            .withColumn("source_timestamp", F.col("ingest_time"))
            .withColumn("ingest_date", F.to_date(F.col("ingest_time")))
        )

    b1 = _to_bronze([(json.dumps(p1), "ST01", 0, 1, t0)])
    b2 = _to_bronze([(json.dumps(p2), "ST01", 0, 2, t0 + timedelta(seconds=5))])
    b3 = _to_bronze([(json.dumps(p3), "ST01", 0, 3, t0 + timedelta(seconds=10))])

    assert detect_unknown_json_fields(b2) == ["pm1", "voc"]
    assert detect_unknown_json_fields(b2, ("pm1", "voc")) == []

    cleansed_uri = str(tmp_path / "cleansed_evo")
    cfg_v1 = SilverConfig(clock_skew_enabled=False)
    c1, _, _, _ = split_and_clean_batch(b1, {"ST01"}, cfg_v1)
    merge_cleansed(bench_spark, c1, cleansed_uri, ("event_date",))
    c2_v1, _, _, _ = split_and_clean_batch(b2, {"ST01"}, cfg_v1)
    merge_cleansed(bench_spark, c2_v1, cleansed_uri, ("event_date",))

    cfg_v2 = SilverConfig(
        clock_skew_enabled=False,
        extra_measurement_columns=("pm1", "voc"),
        merge_schema=True,
    )
    cfg_v2.physical_bounds["pm1"] = (0.0, 5000.0)
    cfg_v2.physical_bounds["voc"] = (0.0, 10000.0)

    c3, _, _, _ = split_and_clean_batch(b3, {"ST01"}, cfg_v2)
    merge_cleansed(
        bench_spark,
        c3,
        cleansed_uri,
        ("event_date",),
        extra_columns=cfg_v2.extra_measurement_columns,
        merge_schema=True,
    )
    # Backfill p2 từ Raw
    c2_bf, _, _, _ = split_and_clean_batch(b2, {"ST01"}, cfg_v2)
    merge_cleansed(
        bench_spark,
        c2_bf,
        cleansed_uri,
        ("event_date",),
        extra_columns=cfg_v2.extra_measurement_columns,
        merge_schema=True,
        backfill_extra_cols=True,
    )

    rows = {r["seq_no"]: r for r in bench_spark.read.format("delta").load(cleansed_uri).collect()}
    assert len(rows) == 3
    assert rows[1]["pm1"] is None and rows[1]["quality_flag"] == "OK"
    assert rows[1]["voc"] is None  # v1.0 không fail Q6
    assert rows[2]["pm1"] is not None and rows[2]["voc"] is not None
    assert rows[3]["pm1"] is None and rows[3]["quality_flag"] == "INVALID_PARTIAL"


def test_mini_compaction_and_schema_evolution_experiments(bench_spark, tmp_path: Path) -> None:
    cfg = load_benchmark_config(str(ROOT_DIR / "config" / "benchmark.yaml"))
    cfg.s3_prefix = str(tmp_path / "exp_local")
    cfg.simulator_config_path = str(ROOT_DIR / "config" / "simulator.yaml")
    cfg.silver_config_path = str(ROOT_DIR / "config" / "silver.yaml")
    cfg.compaction_s2 = CompactionScaleConfig(stations=3, num_batches=3, rows_per_station_per_batch=5, interval_s=0.5)
    cfg.compaction_s0 = CompactionScaleConfig(stations=2, num_batches=3, rows_per_station_per_batch=5, interval_s=5.0)
    cfg.schema_evolution.packets_per_phase = 15

    comp_res = run_compaction_partition_experiment(bench_spark, cfg)
    assert comp_res["s2"]["total_rows"] == 45
    assert comp_res["s2"]["variants"]["by_date_after"]["num_files"] <= comp_res["s2"]["variants"]["by_date_before"]["num_files"]
    assert comp_res["s2"]["vacuum_demo"]["reclaimed_files"] >= 1

    evo_res = run_schema_evolution_experiment(bench_spark, cfg)
    assert evo_res["phase_1_v1_baseline"]["column_count"] == 25
    assert evo_res["phase_2_v2_source_silver_v1"]["unknown_fields_detected"] == ["pm1", "voc"]
    assert evo_res["phase_3_silver_v2_merge_schema"]["column_count"] == 27
    assert evo_res["phase_3_silver_v2_merge_schema"]["q5_invalid_partial_on_new_sensor"] == 1
    assert evo_res["phase_4_backfill_and_time_travel"]["row_count"] == 45
    assert evo_res["phase_4_backfill_and_time_travel"]["duplicate_business_keys"] == 0
    assert evo_res["phase_4_backfill_and_time_travel"]["time_travel_v0"]["column_count"] == 25
