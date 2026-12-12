"""Kiểm thử 4 bộ quy tắc chất lượng dữ liệu (DQ) và 7 nhóm chỉ số giám sát pipeline (tuần 11)."""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))

from gold.config import GoldConfig  # noqa: E402
from gold.daily import run_daily_pipeline  # noqa: E402
from gold.hourly import run_hourly_pipeline  # noqa: E402
from gold.reference import init_all_reference_tables  # noqa: E402
from ingestion.bronze import transform_kafka_to_bronze  # noqa: E402
from quality.config import DQConfig, load_dq_config  # noqa: E402
from quality.expectations import (  # noqa: E402
    evaluate_cleansed_suite,
    evaluate_curated_suite,
    evaluate_raw_suite,
    evaluate_reference_suite,
)
from quality.monitoring import collect_kafka_lag, collect_pipeline_metrics, write_pipeline_metrics  # noqa: E402
from quality.runner import format_dq_report, run_dq_suites  # noqa: E402
from silver.config import SilverConfig  # noqa: E402
from silver.pipeline import merge_cleansed, merge_quarantine  # noqa: E402
from silver.rules import REJECTED_COLUMNS, split_and_clean_batch  # noqa: E402


@pytest.fixture(scope="module")
def local_spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("dq_spark_warehouse")
    builder = (
        SparkSession.builder.appName("test-quality-local")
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


def _make_dq_and_gold_cfg(tmp_path: Path) -> tuple[DQConfig, GoldConfig]:
    g_cfg = GoldConfig(
        cleansed_path=str(tmp_path / "cleansed"),
        late_path=str(tmp_path / "late"),
        rejected_path=str(tmp_path / "rejected"),
        bronze_path=str(tmp_path / "raw"),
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
    d_cfg = DQConfig(
        bronze_path=g_cfg.bronze_path,
        cleansed_path=g_cfg.cleansed_path,
        rejected_path=g_cfg.rejected_path,
        late_path=g_cfg.late_path,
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
        sent_log_glob=str(tmp_path / "no_sent_*.jsonl"),
    )
    return d_cfg, g_cfg


def _make_pkt(pid: str, sid: str, seq: int, et: datetime, **overrides) -> dict:
    pkt = {
        "packet_id": pid,
        "station_id": sid,
        "seq_no": seq,
        "schema_ver": "1.0",
        "event_time": et.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "pm25": 35.0,
        "pm10": 55.0,
        "co": 800.0,
        "no2": 40.0,
        "so2": 18.0,
        "o3": 50.0,
        "temperature": 24.0,
        "humidity": 70.0,
        "pressure": 1012.0,
        "wind_speed": 2.0,
        "wind_dir": 100.0,
        "rainfall": 0.0,
    }
    pkt.update(overrides)
    return pkt


def _seed_full_lakehouse(spark, tmp_path: Path) -> tuple[DQConfig, GoldConfig, Path]:
    from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

    d_cfg, g_cfg = _make_dq_and_gold_cfg(tmp_path)
    init_all_reference_tables(spark, g_cfg, overwrite=True)

    # Sinh dữ liệu 2 ngày xuyên đêm (25 giờ) cho 5 trạm để có đủ hourly & daily
    start_utc = datetime(2026, 12, 3, 16, 0, 0, tzinfo=timezone.utc)
    kafka_rows = []
    sent_log_path = tmp_path / "sent_test.jsonl"
    offset = 1
    seq_map = {f"ST0{i}": 1 for i in range(1, 6)}

    with open(sent_log_path, "w", encoding="utf-8") as fh:
        for h in range(25):
            for st_idx in range(1, 6):
                sid = f"ST0{st_idx}"
                for m in range(2):
                    ts = start_utc + timedelta(hours=h, minutes=m * 10)
                    pid = f"pkt-{sid}-{h}-{m}"
                    pkt = _make_pkt(pid, sid, seq_map[sid], ts, pm25=25.0 + st_idx * 5.0)
                    seq_map[sid] += 1
                    payload = json.dumps(pkt)
                    kafka_rows.append((payload.encode("utf-8"), "aq.telemetry.raw", st_idx - 1, offset, sid.encode("utf-8"), ts))
                    fh.write(json.dumps({"packet_id": pid, "station_id": sid, "seq_no": seq_map[sid]}) + "\n")
                    offset += 1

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
    bronze_df = transform_kafka_to_bronze(spark.createDataFrame(kafka_rows, schema=kafka_schema))
    bronze_df.write.format("delta").mode("overwrite").partitionBy("ingest_date", "source_key").save(d_cfg.bronze_path)

    s_cfg = SilverConfig(clock_skew_enabled=False)
    stations = [f"ST0{i}" for i in range(1, 6)]
    c_df, r_df, _, _ = split_and_clean_batch(spark.read.format("delta").load(d_cfg.bronze_path), stations, s_cfg)
    merge_cleansed(spark, c_df, d_cfg.cleansed_path, ("event_date", "station_id"))
    merge_quarantine(spark, r_df, d_cfg.rejected_path, REJECTED_COLUMNS)

    run_hourly_pipeline(spark, g_cfg, expected_count=2)
    run_daily_pipeline(spark, g_cfg)
    return d_cfg, g_cfg, sent_log_path


def test_load_dq_config_defaults_and_env(monkeypatch) -> None:
    cfg = load_dq_config(str(ROOT_DIR / "config" / "dq.yaml"))
    assert cfg.kafka_bootstrap == "kafka:9092"
    assert cfg.kafka_topic == "aq.telemetry.raw"
    assert cfg.raw_min_json_parseable_pct == 95.0
    assert cfg.small_files_warn_count == 100
    assert cfg.severity_for("RAW_05") == "WARNING"
    assert cfg.severity_for("CUR_02") == "CRITICAL"
    assert len(cfg.rule_severities) == 28

    monkeypatch.setenv("KAFKA_BOOTSTRAP", "localhost:29092")
    cfg_env = load_dq_config(str(ROOT_DIR / "config" / "dq.yaml"))
    assert cfg_env.kafka_bootstrap == "localhost:29092"


def test_dq_suites_pass_end_to_end_and_persist(local_spark, tmp_path: Path) -> None:
    d_cfg, _, sent_log_path = _seed_full_lakehouse(local_spark, tmp_path)

    report = run_dq_suites(local_spark, d_cfg, sent_log_path=str(sent_log_path))
    assert report["ok"] is True
    assert report["total_rules"] == 28
    assert report["failed_critical"] == 0
    assert report["failed_warning"] == 0
    assert report["passed_rules"] == 28
    assert "KIEM TRA DQ THANH CONG" in format_dq_report(report)

    dq_df = local_spark.read.format("delta").load(d_cfg.ops_dq_results_path)
    assert dq_df.count() == 28
    assert local_spark.read.format("delta").load(d_cfg.ops_run_log_path).filter("pipeline_name = 'dq_check'").count() == 1


def test_dq_suites_detect_injected_violations(local_spark, tmp_path: Path) -> None:
    d_cfg, _, sent_log_path = _seed_full_lakehouse(local_spark, tmp_path)

    # 1. Thiếu gói ở sent_log -> RAW_06 FAIL; chèn trùng (ingest_date, stream, partition, offset) trong cùng ngày -> RAW_04 FAIL
    with open(sent_log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"packet_id": "missing-pkt-999", "station_id": "ST01", "seq_no": 999}) + "\n")
    dup_raw = local_spark.read.format("delta").load(d_cfg.bronze_path).limit(1)
    dup_raw.write.format("delta").mode("append").partitionBy("ingest_date", "source_key").save(d_cfg.bronze_path)
    raw_res = {r.rule_id: r for r in evaluate_raw_suite(local_spark, d_cfg, "r1", sent_log_path=str(sent_log_path))}
    assert raw_res["RAW_04"].passed is False
    assert raw_res["RAW_06"].passed is False

    # 2. Chèn trạm ngoài tọa độ Hà Nội vào dim_station -> REF_01 FAIL
    local_spark.sql(
        f"UPDATE delta.`{d_cfg.dim_station_path}` SET lat = 10.0 WHERE station_id = 'ST01'"
    )
    ref_res = {r.rule_id: r for r in evaluate_reference_suite(local_spark, d_cfg, "r2")}
    assert ref_res["REF_01"].passed is False

    # 3. Rò rỉ giá trị ngoài miền vật lý (pm25 = -10) vào cleansed -> CLN_06 FAIL
    local_spark.sql(
        f"UPDATE delta.`{d_cfg.cleansed_path}` SET pm25 = -10.0 WHERE station_id = 'ST01' AND seq_no = 1"
    )
    cln_res = {r.rule_id: r for r in evaluate_cleansed_suite(local_spark, d_cfg, "r3")}
    assert cln_res["CLN_06"].passed is False

    # 4. Phá nhất quán VN_AQI ở fact_aq_hourly & quy tắc O3 8h > 400 ở fact_aq_daily -> CUR_02 & CUR_07 FAIL
    local_spark.sql(
        f"UPDATE delta.`{d_cfg.fact_hourly_path}` SET aqi_hour = 999 WHERE station_id = 'ST01' AND aqi_hour IS NOT NULL"
    )
    local_spark.sql(
        f"UPDATE delta.`{d_cfg.fact_daily_path}` SET o3_8h_max = 450.0, aqi_o3_8h = 310 WHERE station_id = 'ST01'"
    )
    cur_res = {r.rule_id: r for r in evaluate_curated_suite(local_spark, d_cfg, "r4")}
    assert cur_res["CUR_02"].passed is False
    assert cur_res["CUR_07"].passed is False


def test_monitoring_metrics_and_kafka_lag(local_spark, tmp_path: Path) -> None:
    d_cfg, _, _ = _seed_full_lakehouse(local_spark, tmp_path)

    class FakeConsumer:
        def list_topics(self, topic, timeout=5.0):
            return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions={0: None, 1: None})})

        def get_watermark_offsets(self, tp, timeout=5.0):
            # Raw hiện tại có max offset ~250 ở các partition -> giả lập high watermark vượt hơn ở partition 0
            return (0, 300) if tp.partition == 0 else (0, 10)

        def close(self):
            pass

    now_future = datetime.now(timezone.utc) + timedelta(minutes=15)
    lag_metrics = collect_kafka_lag(local_spark, d_cfg, "snap-lag", now_future, consumer_factory=FakeConsumer)
    total_lag = next(m for m in lag_metrics if m.metric_name == "total_kafka_lag_messages")
    assert total_lag.metric_value > 0

    mon = collect_pipeline_metrics(local_spark, d_cfg, skip_kafka=False, now_utc=now_future, consumer_factory=FakeConsumer)
    assert set(mon["groups_present"]) == {
        "completeness",
        "error_rate",
        "kafka_lag",
        "latency",
        "station_health",
        "table_storage",
        "throughput",
    }
    offline_metric = next(
        m for m in mon["metrics"] if m.metric_group == "station_health" and m.metric_name == "offline_stations_count"
    )
    assert offline_metric.metric_value == 5.0
    assert offline_metric.status == "CRITICAL"

    written = write_pipeline_metrics(local_spark, d_cfg.ops_pipeline_metrics_path, mon["metrics"])
    assert written == mon["metrics_count"]
    assert local_spark.read.format("delta").load(d_cfg.ops_pipeline_metrics_path).count() == written
