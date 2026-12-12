"""Kiểm thử tích hợp đầu-cuối (E2E) chuỗi job chính: Simulator -> Bronze -> Silver -> Q7/Q8 -> Gold -> P5 -> P6 -> DQ & Monitoring."""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))

from gold.config import GoldConfig  # noqa: E402
from gold.daily import run_daily_pipeline  # noqa: E402
from gold.hourly import run_hourly_pipeline  # noqa: E402
from gold.maintenance import run_table_maintenance  # noqa: E402
from gold.reference import init_all_reference_tables  # noqa: E402
from gold.reprocess import run_late_reprocess  # noqa: E402
from ingestion.bronze import transform_kafka_to_bronze  # noqa: E402
from quality.config import DQConfig  # noqa: E402
from quality.monitoring import collect_pipeline_metrics, write_pipeline_metrics  # noqa: E402
from quality.runner import run_dq_suites  # noqa: E402
from silver.config import SilverConfig  # noqa: E402
from silver.pipeline import merge_cleansed, merge_quarantine  # noqa: E402
from silver.reference import get_active_station_ids  # noqa: E402
from silver.rules import LATE_COLUMNS, REJECTED_COLUMNS, split_and_clean_batch  # noqa: E402
from silver.validate_batch import run_validate_batch  # noqa: E402
from simulator.config import load_config as load_sim_config  # noqa: E402
from simulator.publisher import ListPublisher  # noqa: E402
from simulator.runner import SentLog, run as run_simulator  # noqa: E402


@pytest.fixture(scope="module")
def e2e_spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("e2e_spark_warehouse")
    builder = (
        SparkSession.builder.appName("test-pipeline-e2e")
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


def test_full_lakehouse_pipeline_end_to_end_and_high_freq_invariance(e2e_spark, tmp_path: Path) -> None:
    """Chạy nối tiếp toàn bộ pipeline từ Simulator (5s + 0.5s) đến Gold, Maintenance, DQ & Monitoring."""
    from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

    sim_cfg = load_sim_config(str(ROOT_DIR / "config" / "simulator.yaml"))
    # Tạo dữ liệu 26 giờ (mẫu mỗi 300s để chạy nhanh trong test nhưng đủ cấu trúc 24h + ngày)
    # kèm 1 đợt tần suất cao 0.5s để kiểm chứng Q8 bất biến theo thời lượng
    sim_cfg.sim.interval_s = 300.0
    sim_cfg.sim.duration_s = 26 * 3600.0
    sim_cfg.sim.speedup = 0.0
    sim_cfg.sim.start_time = datetime(2026, 12, 3, 15, 0, 0, tzinfo=timezone.utc)
    sim_cfg.faults.enabled = True

    sent_log_path = tmp_path / "sent_e2e.jsonl"
    pub = ListPublisher()
    sent_log = SentLog(str(sent_log_path))
    try:
        sim_summary = run_simulator(sim_cfg, sim_cfg.stations, pub, sent_log, log_every_s=0.0)
    finally:
        sent_log.close()

    assert sim_summary["unique_packets_generated"] > 0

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
    partition_map = {st.station_id: idx for idx, st in enumerate(sim_cfg.stations)}
    kafka_rows = []
    for offset, (topic, payload) in enumerate(pub.messages, start=1):
        sid = topic.split("/")[2]
        pkt = json.loads(payload)
        et = datetime.fromisoformat(pkt["event_time"].replace("Z", "+00:00"))
        kafka_rows.append((payload.encode("utf-8"), "aq.telemetry.raw", partition_map[sid], offset, sid.encode("utf-8"), et))

    bronze_path = str(tmp_path / "raw")
    cleansed_path = str(tmp_path / "cleansed")
    rejected_path = str(tmp_path / "rejected")
    late_path = str(tmp_path / "late")

    g_cfg = GoldConfig(
        cleansed_path=cleansed_path,
        late_path=late_path,
        rejected_path=rejected_path,
        bronze_path=bronze_path,
        dim_station_path=str(tmp_path / "ref_dim_station"),
        dim_district_path=str(tmp_path / "ref_dim_district"),
        dim_time_path=str(tmp_path / "ref_dim_time"),
        dim_date_path=str(tmp_path / "ref_dim_date"),
        dim_aqi_breakpoint_path=str(tmp_path / "ref_dim_aqi_breakpoint"),
        fact_hourly_path=str(tmp_path / "curated_fact_hourly"),
        fact_daily_path=str(tmp_path / "curated_fact_daily"),
        agg_district_hourly_path=str(tmp_path / "curated_agg_district_hourly"),
        agg_district_daily_path=str(tmp_path / "curated_agg_district_daily"),
        ops_run_log_path=str(tmp_path / "ops_run_log"),
        simulator_config_path=str(ROOT_DIR / "config" / "simulator.yaml"),
        dim_date_start="2026-01-01",
        dim_date_end="2026-12-31",
    )
    init_all_reference_tables(e2e_spark, g_cfg, overwrite=True)

    # P1: Kafka -> Bronze
    bronze_df = transform_kafka_to_bronze(e2e_spark.createDataFrame(kafka_rows, schema=kafka_schema))
    bronze_df.write.format("delta").mode("overwrite").partitionBy("ingest_date", "source_key").save(bronze_path)

    # P2: Bronze -> Silver & Quarantine (tắt Q4 vì simulator chạy nén speedup=0 với start_time quá khứ)
    s_cfg = SilverConfig(
        bronze_path=bronze_path,
        cleansed_path=cleansed_path,
        rejected_path=rejected_path,
        late_path=late_path,
        dim_station_path=g_cfg.dim_station_path,
        clock_skew_enabled=False,
        stuck_min_consecutive=20,
        stuck_min_duration_s=140,
    )
    valid_stations = get_active_station_ids(e2e_spark, g_cfg.dim_station_path)
    # Chia thành 2 lô theo thời gian để phát sinh cả bản ghi late vượt watermark
    raw_loaded = e2e_spark.read.format("delta").load(bronze_path)
    half_off = len(kafka_rows) // 2
    b1 = raw_loaded.filter(f"source_offset <= {half_off}")
    b2 = raw_loaded.filter(f"source_offset > {half_off}")

    c1, r1, l1, wm1 = split_and_clean_batch(b1, valid_stations, s_cfg, current_watermark=None)
    merge_cleansed(e2e_spark, c1, cleansed_path, ("event_date", "station_id"))
    merge_quarantine(e2e_spark, r1, rejected_path, REJECTED_COLUMNS)
    merge_quarantine(e2e_spark, l1, late_path, LATE_COLUMNS)

    c2, r2, l2, _ = split_and_clean_batch(b2, valid_stations, s_cfg, current_watermark=wm1)
    merge_cleansed(e2e_spark, c2, cleansed_path, ("event_date", "station_id"))
    merge_quarantine(e2e_spark, r2, rejected_path, REJECTED_COLUMNS)
    merge_quarantine(e2e_spark, l2, late_path, LATE_COLUMNS)

    # Chạy Q7/Q8 batch
    val_res = run_validate_batch(e2e_spark, s_cfg)
    assert val_res["rows_scanned"] > 0

    # P3 + P4: Curated Hourly & Daily (12 mẫu mỗi giờ ứng với interval=300s)
    h_res = run_hourly_pipeline(e2e_spark, g_cfg, expected_count=12)
    assert h_res["status"] == "SUCCESS"
    assert h_res["station_hours_written"] > 0

    d_res = run_daily_pipeline(e2e_spark, g_cfg)
    assert d_res["status"] == "SUCCESS"

    # P5: Nạp bù gói trễ (nếu có) và xác nhận idempotency
    p5_res = run_late_reprocess(e2e_spark, g_cfg, expected_count=12)
    assert p5_res["status"] in ("SUCCESS", "SKIPPED")

    # P6: Compaction bảo trì bảng Delta
    m_res = run_table_maintenance(
        e2e_spark,
        g_cfg,
        tables=[cleansed_path, g_cfg.fact_hourly_path, g_cfg.fact_daily_path],
        run_vacuum=False,
    )
    assert m_res["status"] == "SUCCESS"

    # Kiểm tra chất lượng dữ liệu (4 suite, 28 quy tắc) & Giám sát (6 nhóm không cần Kafka broker)
    dq_cfg = DQConfig(
        bronze_path=bronze_path,
        cleansed_path=cleansed_path,
        rejected_path=rejected_path,
        late_path=late_path,
        dim_station_path=g_cfg.dim_station_path,
        dim_district_path=g_cfg.dim_district_path,
        dim_time_path=g_cfg.dim_time_path,
        dim_date_path=g_cfg.dim_date_path,
        dim_aqi_breakpoint_path=g_cfg.dim_aqi_breakpoint_path,
        fact_hourly_path=g_cfg.fact_hourly_path,
        fact_daily_path=g_cfg.fact_daily_path,
        agg_district_hourly_path=g_cfg.agg_district_hourly_path,
        agg_district_daily_path=g_cfg.agg_district_daily_path,
        ops_run_log_path=g_cfg.ops_run_log_path,
        ops_dq_results_path=str(tmp_path / "ops_dq_results"),
        ops_pipeline_metrics_path=str(tmp_path / "ops_pipeline_metrics"),
        silver_config_path=str(ROOT_DIR / "config" / "silver.yaml"),
        gold_config_path=str(ROOT_DIR / "config" / "gold.yaml"),
    )

    dq_rep = run_dq_suites(e2e_spark, dq_cfg, sent_log_path=str(sent_log_path))
    assert dq_rep["ok"] is True
    assert dq_rep["failed_critical"] == 0

    mon_rep = collect_pipeline_metrics(e2e_spark, dq_cfg, skip_kafka=True)
    assert mon_rep["metrics_count"] > 0
    assert write_pipeline_metrics(e2e_spark, dq_cfg.ops_pipeline_metrics_path, mon_rep["metrics"]) == mon_rep["metrics_count"]

    # Kiểm thử bất biến chu kỳ 0,5s (S2): bộ giả lập 0,5s không lỗi kẹt -> Q8 không báo giả
    s2_cfg = load_sim_config(str(ROOT_DIR / "config" / "simulator.yaml"))
    s2_cfg.sim.interval_s = 0.5
    s2_cfg.sim.duration_s = 12.0  # 24 mẫu/trạm trong 12s (< stuck_min_duration_s=140s)
    s2_cfg.sim.speedup = 0.0
    s2_cfg.sim.start_time = datetime(2026, 12, 5, 10, 0, 0, tzinfo=timezone.utc)
    s2_cfg.faults.enabled = False
    s2_pub = ListPublisher()
    run_simulator(s2_cfg, s2_cfg.stations[:1], s2_pub, SentLog(None), log_every_s=0.0)
    s2_rows = []
    for off, (topic, payload) in enumerate(s2_pub.messages, start=1):
        sid = topic.split("/")[2]
        et = datetime.fromisoformat(json.loads(payload)["event_time"].replace("Z", "+00:00"))
        s2_rows.append((payload.encode("utf-8"), "aq.telemetry.raw", 0, off, sid.encode("utf-8"), et))
    s2_bronze = transform_kafka_to_bronze(e2e_spark.createDataFrame(s2_rows, schema=kafka_schema))
    s2_clean, _, _, _ = split_and_clean_batch(s2_bronze, {"ST01"}, s_cfg)
    from silver.rules import apply_batch_q7_q8

    s2_checked = apply_batch_q7_q8(s2_clean, s_cfg)
    q8_false = s2_checked.filter("array_contains(rules_failed, 'Q8')").count()
    assert q8_false == 0
