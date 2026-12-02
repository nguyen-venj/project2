"""Kiểm thử tầng Bronze (tuần 7): cấu hình, đối soát và ghi Delta Lake phân vùng theo ngày và trạm."""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from ingestion.bronze import BRONZE_COLUMNS, transform_kafka_to_bronze  # noqa: E402
from ingestion.config import load_bronze_config, resolve_storage_path, validate_partition_columns  # noqa: E402
from ingestion.reconcile import evaluate_reconciliation, format_report, load_sent_log, reconcile_bronze_table  # noqa: E402


# ---------- Kiểm thử thuần Python ----------

def test_load_bronze_config_defaults(monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP", raising=False)
    cfg_path = Path(__file__).resolve().parents[1] / "config" / "bronze.yaml"
    cfg = load_bronze_config(str(cfg_path))
    assert cfg.kafka_bootstrap == "kafka:9092"
    assert cfg.kafka_topic == "aq.telemetry.raw"
    assert cfg.table_path == "raw/telemetry"
    assert cfg.checkpoint_path == "_checkpoints/raw/telemetry"
    assert cfg.partition_by == ("ingest_date", "source_key")
    assert cfg.trigger_interval == "10 seconds"
    assert cfg.available_now is False


def test_invalid_partition_column_raises():
    with pytest.raises(ValueError):
        validate_partition_columns(["ingest_date", "station_unknown"])
    with pytest.raises(ValueError):
        validate_partition_columns([])


def test_resolve_storage_path(monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "lakehouse")
    assert resolve_storage_path("raw/telemetry") == "s3a://lakehouse/raw/telemetry"
    assert resolve_storage_path("s3a://custom/bronze") == "s3a://custom/bronze"
    assert resolve_storage_path("/tmp/bronze_local") == "/tmp/bronze_local"


def _write_sample_sent_log(path: Path) -> None:
    rows = [
        {"packet_id": "p1", "station_id": "ST01", "seq_no": 1},
        {"packet_id": "p2", "station_id": "ST01", "seq_no": 2},
        {"packet_id": "p3", "station_id": "ST02", "seq_no": 1},
        # Gói trùng được gửi lần 2 bởi simulator
        {"packet_id": "p1", "station_id": "ST01", "seq_no": 1},
    ]
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


def test_reconciliation_exact_and_at_least_once(tmp_path):
    sent_path = tmp_path / "sent.jsonl"
    _write_sample_sent_log(sent_path)
    sent_info = load_sent_log(str(sent_path))

    # Trường hợp khớp chính xác + có 1 bản ghi thuộc lần chạy khác
    bronze_rows = [
        {"packet_id": "p1", "station_id": "ST01", "row_count": 2},
        {"packet_id": "p2", "station_id": "ST01", "row_count": 1},
        {"packet_id": "p3", "station_id": "ST02", "row_count": 1},
        {"packet_id": "other-run", "station_id": "ST01", "row_count": 5},
    ]
    null_counts = {"payload_raw": 0, "source_stream": 0, "source_partition": 0, "source_offset": 0, "ingest_time": 0, "ingest_date": 0}
    rep = evaluate_reconciliation(
        sent_info=sent_info,
        bronze_rows=bronze_rows,
        total_bronze_rows=9,
        distinct_natural_keys=9,
        null_metadata_counts=null_counts,
        partition_columns=["ingest_date", "source_key"],
    )
    assert rep["ok"] is True
    assert rep["missing_count"] == 0
    assert rep["diff_transmissions"] == 0
    assert rep["unrelated_rows"] == 5
    assert rep["per_station"]["ST01"]["missing_unique"] == 0
    assert rep["per_station"]["ST02"]["missing_unique"] == 0
    assert "DOI SOAT BRONZE THANH CONG" in format_report(rep)

    # Trường hợp gửi lại at-least-once (bridge khởi động lại nên p3 xuất hiện 2 lần trong Bronze)
    bronze_rows_redelivered = [
        {"packet_id": "p1", "station_id": "ST01", "row_count": 2},
        {"packet_id": "p2", "station_id": "ST01", "row_count": 1},
        {"packet_id": "p3", "station_id": "ST02", "row_count": 2},
    ]
    rep2 = evaluate_reconciliation(
        sent_info=sent_info,
        bronze_rows=bronze_rows_redelivered,
        total_bronze_rows=5,
        distinct_natural_keys=5,
        null_metadata_counts=null_counts,
        partition_columns=["ingest_date", "source_key"],
    )
    assert rep2["ok"] is True
    assert rep2["diff_transmissions"] == 1


def test_reconciliation_detects_missing_packet_and_duplicate_offset(tmp_path):
    sent_path = tmp_path / "sent.jsonl"
    _write_sample_sent_log(sent_path)
    sent_info = load_sent_log(str(sent_path))
    null_counts = {"payload_raw": 0, "source_stream": 0, "source_partition": 0, "source_offset": 0, "ingest_time": 0, "ingest_date": 0}

    # Thiếu p3 và có 1 bản ghi không parse được packet_id
    rep_missing = evaluate_reconciliation(
        sent_info=sent_info,
        bronze_rows=[
            {"packet_id": "p1", "station_id": "ST01", "row_count": 2},
            {"packet_id": "p2", "station_id": "ST01", "row_count": 1},
            {"packet_id": None, "station_id": "ST02", "row_count": 1},
        ],
        total_bronze_rows=4,
        distinct_natural_keys=4,
        null_metadata_counts=null_counts,
        partition_columns=["ingest_date", "source_key"],
    )
    assert rep_missing["ok"] is False
    assert rep_missing["missing_count"] == 1
    assert rep_missing["missing_sample"] == ["p3"]
    assert rep_missing["parse_errors"] == 1
    assert rep_missing["per_station"]["ST02"]["missing_unique"] == 1
    assert "DOI SOAT BRONZE THAT BAI" in format_report(rep_missing)

    # Đủ gói nhưng trùng khóa tự nhiên (stream, partition, offset)
    rep_dup_key = evaluate_reconciliation(
        sent_info=sent_info,
        bronze_rows=[
            {"packet_id": "p1", "station_id": "ST01", "row_count": 2},
            {"packet_id": "p2", "station_id": "ST01", "row_count": 1},
            {"packet_id": "p3", "station_id": "ST02", "row_count": 1},
        ],
        total_bronze_rows=4,
        distinct_natural_keys=3,
        null_metadata_counts=null_counts,
        partition_columns=["ingest_date", "source_key"],
    )
    assert rep_dup_key["ok"] is False
    assert rep_dup_key["duplicate_natural_keys"] == 1

    # Thiếu metadata bắt buộc
    rep_null_meta = evaluate_reconciliation(
        sent_info=sent_info,
        bronze_rows=[
            {"packet_id": "p1", "station_id": "ST01", "row_count": 2},
            {"packet_id": "p2", "station_id": "ST01", "row_count": 1},
            {"packet_id": "p3", "station_id": "ST02", "row_count": 1},
        ],
        total_bronze_rows=4,
        distinct_natural_keys=4,
        null_metadata_counts={**null_counts, "ingest_time": 1},
        partition_columns=["ingest_date", "source_key"],
    )
    assert rep_null_meta["ok"] is False


# ---------- Kiểm thử Spark + Delta cục bộ (không cần S3/Kafka) ----------

@pytest.fixture(scope="module")
def local_spark(tmp_path_factory):
    pyspark = pytest.importorskip("pyspark")
    delta = pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("spark_warehouse")
    builder = (
        SparkSession.builder.appName("test-bronze-local")
        .master("local[1]")
        .config("spark.driver.memory", "1g")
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


def _make_kafka_like_df(spark, records: list[tuple[str, str, int, int, str]]):
    from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

    kafka_schema = StructType([
        StructField("key", BinaryType(), True),
        StructField("value", BinaryType(), True),
        StructField("topic", StringType(), False),
        StructField("partition", IntegerType(), False),
        StructField("offset", LongType(), False),
        StructField("timestamp", TimestampType(), False),
    ])
    ts = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    rows = [
        (k.encode("utf-8"), v.encode("utf-8"), "aq.telemetry.raw", part, off, ts)
        for k, v, part, off, _ in records
    ]
    return spark.createDataFrame(rows, schema=kafka_schema)


def test_transform_kafka_to_bronze_preserves_raw_and_schema(local_spark):
    malformed = "{broken-json-payload"
    valid = json.dumps({"packet_id": "pkt-1", "station_id": "ST01", "pm25": -5.0})
    kafka_df = _make_kafka_like_df(
        local_spark,
        [
            ("ST01", valid, 0, 0, "valid"),
            ("ST02", malformed, 1, 0, "bad"),
        ],
    )
    bronze_df = transform_kafka_to_bronze(kafka_df)
    assert tuple(bronze_df.columns) == BRONZE_COLUMNS

    collected = {r["source_key"]: r for r in bronze_df.collect()}
    assert collected["ST01"]["payload_raw"] == valid
    assert collected["ST02"]["payload_raw"] == malformed
    assert collected["ST01"]["ingest_date"] == collected["ST01"]["ingest_time"].date()


def test_bronze_delta_partition_by_date_and_station(local_spark, tmp_path):
    from delta.tables import DeltaTable

    table_dir = tmp_path / "bronze_partitioned"
    p1 = json.dumps({"packet_id": "pkt-1", "station_id": "ST01"})
    p2 = json.dumps({"packet_id": "pkt-2", "station_id": "ST02"})
    kafka_df = _make_kafka_like_df(
        local_spark,
        [
            ("ST01", p1, 0, 10, "ok"),
            ("ST02", p2, 1, 20, "ok"),
        ],
    )
    bronze_df = transform_kafka_to_bronze(kafka_df)
    bronze_df.write.format("delta").mode("append").partitionBy("ingest_date", "source_key").save(str(table_dir))

    detail = DeltaTable.forPath(local_spark, str(table_dir)).detail().collect()[0]
    assert list(detail["partitionColumns"]) == ["ingest_date", "source_key"]

    partition_dirs = [p for p in table_dir.rglob("source_key=*") if p.is_dir()]
    station_parts = sorted(p.name for p in partition_dirs)
    assert station_parts == ["source_key=ST01", "source_key=ST02"]


def test_reconcile_bronze_table_end_to_end_local_delta(local_spark, tmp_path):
    table_dir = tmp_path / "bronze_e2e"
    sent_path = tmp_path / "sent_e2e.jsonl"

    sent_records = [
        {"packet_id": "u-1", "station_id": "ST01", "seq_no": 1},
        {"packet_id": "u-2", "station_id": "ST01", "seq_no": 2},
        {"packet_id": "u-3", "station_id": "ST02", "seq_no": 1},
        {"packet_id": "u-1", "station_id": "ST01", "seq_no": 1},  # dup_copy
    ]
    with open(sent_path, "w", encoding="utf-8") as fh:
        for r in sent_records:
            fh.write(json.dumps(r) + "\n")

    kafka_rows = [
        ("ST01", json.dumps({"packet_id": "u-1", "station_id": "ST01"}), 0, 0, "ok"),
        ("ST01", json.dumps({"packet_id": "u-2", "station_id": "ST01"}), 0, 1, "ok"),
        ("ST02", json.dumps({"packet_id": "u-3", "station_id": "ST02"}), 1, 0, "ok"),
        ("ST01", json.dumps({"packet_id": "u-1", "station_id": "ST01"}), 0, 2, "dup"),
        ("ST03", json.dumps({"packet_id": "old-run", "station_id": "ST03"}), 2, 0, "unrelated"),
    ]
    bronze_df = transform_kafka_to_bronze(_make_kafka_like_df(local_spark, kafka_rows))
    bronze_df.write.format("delta").mode("append").partitionBy("ingest_date", "source_key").save(str(table_dir))

    report = reconcile_bronze_table(local_spark, str(sent_path), str(table_dir))
    assert report["ok"] is True
    assert report["sent_unique_packets"] == 3
    assert report["bronze_unique_packets_for_run"] == 3
    assert report["missing_count"] == 0
    assert report["duplicate_natural_keys"] == 0
    assert report["unrelated_rows"] == 1
    assert report["partition_columns"] == ["ingest_date", "source_key"]
    assert report["per_station"]["ST01"]["bronze_rows"] == 3
    assert report["per_station"]["ST02"]["bronze_rows"] == 1
