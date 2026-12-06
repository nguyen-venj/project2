"""Kiểm thử tầng Silver (tuần 8): Q1-Q8, chuẩn hóa, khử trùng, watermark, batch validate và audit."""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from silver.audit import audit_silver_tables, evaluate_silver_audit, format_silver_report  # noqa: E402
from silver.config import (  # noqa: E402
    SilverConfig,
    load_silver_config,
    validate_silver_partition_columns,
)
from silver.pipeline import merge_cleansed, merge_quarantine, start_silver_stream  # noqa: E402
from silver.reference import (  # noqa: E402
    DIM_STATION_COLUMNS,
    ensure_dim_station,
    get_active_station_ids,
    load_stations_from_simulator_yaml,
)
from silver.rules import (  # noqa: E402
    CLEANSED_COLUMNS,
    LATE_COLUMNS,
    REJECTED_COLUMNS,
    apply_batch_q7_q8,
    split_and_clean_batch,
)
from silver.validate_batch import run_validate_batch  # noqa: E402


# ---------- Kiểm thử thuần Python ----------

def test_load_silver_config_defaults():
    cfg_path = Path(__file__).resolve().parents[1] / "config" / "silver.yaml"
    cfg = load_silver_config(str(cfg_path))
    assert cfg.bronze_path == "raw/telemetry"
    assert cfg.cleansed_path == "cleansed/telemetry"
    assert cfg.rejected_path == "quarantine/telemetry_rejected"
    assert cfg.late_path == "quarantine/telemetry_late"
    assert cfg.dim_station_path == "ref/dim_station"
    assert cfg.partition_by == ("event_date", "station_id")
    assert cfg.watermark_delay_s == 600
    assert cfg.clock_skew_tolerance_s == 300
    assert cfg.stuck_min_consecutive == 20
    assert cfg.stuck_min_duration_s == 140
    assert len(cfg.physical_bounds) == 12
    assert len(cfg.spike_delta_thresholds) == 6
    assert cfg.physical_bounds["humidity"] == (0.0, 100.0)


def test_invalid_silver_partition_columns():
    with pytest.raises(ValueError):
        validate_silver_partition_columns(["event_date", "unknown_col"])
    with pytest.raises(ValueError):
        validate_silver_partition_columns([])


def test_load_stations_from_simulator_yaml():
    sim_path = Path(__file__).resolve().parents[1] / "config" / "simulator.yaml"
    base_stations = load_stations_from_simulator_yaml(str(sim_path))
    assert [s["station_id"] for s in base_stations] == ["ST01", "ST02", "ST03", "ST04", "ST05"]
    st05 = next(s for s in base_stations if s["station_id"] == "ST05")
    assert st05["district_name"] == "Tây Hồ"  # đã strip dấu cách thừa
    assert all(s["is_current"] is True for s in base_stations)

    expanded = load_stations_from_simulator_yaml(str(sim_path), extra_stations=10)
    assert len(expanded) == 10
    assert expanded[-1]["station_id"] == "ST10"


def test_evaluate_silver_audit_pass_and_fail():
    base_kwargs = dict(
        total_cleansed=100,
        distinct_business_keys=100,
        null_required_keys={"packet_id": 0, "station_id": 0, "event_time": 0, "ingest_time": 0},
        unknown_stations_in_cleansed=0,
        out_of_range_leaks=0,
        invalid_quality_flags=0,
        quality_flag_counts={"OK": 95, "INVALID_PARTIAL": 3, "SUSPECT": 2},
        rule_counts={"Q1": 1, "Q4": 1, "Q5": 3, "Q7": 1},
        rejected_total=1,
        rejected_by_reason={"Q1:PARSE_ERROR": 1},
        late_total=2,
        aqi_eligible_rows=98,
        aqi_dust_ready_rows=97,
        partition_columns=["event_date", "station_id"],
        per_station={"ST01": {"total": 100, "ok": 95, "invalid_partial": 3, "suspect": 2}},
    )
    ok_rep = evaluate_silver_audit(**base_kwargs)
    assert ok_rep["ok"] is True
    assert "KIEM CHUNG SILVER THANH CONG" in format_silver_report(ok_rep)

    # Trùng khóa nghiệp vụ
    dup_rep = evaluate_silver_audit(**{**base_kwargs, "distinct_business_keys": 99})
    assert dup_rep["ok"] is False
    assert dup_rep["duplicate_business_keys"] == 1
    assert "KIEM CHUNG SILVER THAT BAI" in format_silver_report(dup_rep)

    # Lọt giá trị Q5
    leak_rep = evaluate_silver_audit(**{**base_kwargs, "out_of_range_leaks": 1})
    assert leak_rep["ok"] is False

    # Trạm lạ Q3
    unk_rep = evaluate_silver_audit(**{**base_kwargs, "unknown_stations_in_cleansed": 2})
    assert unk_rep["ok"] is False

    # Cờ sai
    flag_rep = evaluate_silver_audit(**{**base_kwargs, "invalid_quality_flags": 1})
    assert flag_rep["ok"] is False


# ---------- Kiểm thử Spark + Delta cục bộ ----------

@pytest.fixture(scope="module")
def local_spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("silver_spark_warehouse")
    builder = (
        SparkSession.builder.appName("test-silver-local")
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


def _make_packet(
    packet_id: str = "pkt-1",
    station_id: str = "ST01",
    seq_no: int = 1,
    event_time: datetime | None = None,
    **overrides,
) -> dict:
    et = (event_time or datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)).astimezone(timezone.utc)
    pkt = {
        "packet_id": packet_id,
        "station_id": station_id,
        "seq_no": seq_no,
        "schema_ver": "1.0",
        "event_time": et.strftime("%Y-%m-%dT%H:%M:%S.") + f"{et.microsecond // 1000:03d}Z",
        "pm25": 35.0,
        "pm10": 55.0,
        "co": 700.0,
        "no2": 40.0,
        "so2": 18.0,
        "o3": 50.0,
        "temperature": 24.5,
        "humidity": 72.0,
        "pressure": 1012.0,
        "wind_speed": 2.1,
        "wind_dir": 120.0,
        "rainfall": 0.0,
    }
    pkt.update(overrides)
    return pkt


def _make_bronze_df(spark, rows: list[tuple[str, str, int, int, datetime]]):
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

    schema = StructType(
        [
            StructField("payload_raw", StringType(), True),
            StructField("source_key", StringType(), True),
            StructField("source_partition", IntegerType(), False),
            StructField("source_offset", LongType(), False),
            StructField("ingest_time", TimestampType(), False),
        ]
    )
    data = [(payload, key, part, off, ing) for payload, key, part, off, ing in rows]
    df = spark.createDataFrame(data, schema=schema)
    return (
        df.withColumn("source_stream", F.lit("aq.telemetry.raw"))
        .withColumn("source_timestamp", F.col("ingest_time"))
        .withColumn("ingest_date", F.to_date(F.col("ingest_time")))
        .select(
            "payload_raw",
            "source_stream",
            "source_partition",
            "source_offset",
            "source_key",
            "source_timestamp",
            "ingest_time",
            "ingest_date",
        )
    )


def test_dim_station_delta_init_and_query(local_spark, tmp_path):
    sim_path = Path(__file__).resolve().parents[1] / "config" / "simulator.yaml"
    dim_dir = str(tmp_path / "ref_dim_station")
    ensure_dim_station(local_spark, dim_dir, str(sim_path))

    df = local_spark.read.format("delta").load(dim_dir)
    assert tuple(df.columns) == DIM_STATION_COLUMNS
    assert df.count() == 5
    assert get_active_station_ids(local_spark, dim_dir) == {"ST01", "ST02", "ST03", "ST04", "ST05"}


def test_q1_q2_q3_rejected_quarantine(local_spark):
    t0 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
    cfg = SilverConfig()
    bad_ts_pkt = _make_packet("p-bad-ts", "ST01", 1, event_time=t0)
    bad_ts_pkt["event_time"] = "not-a-timestamp"
    missing_key_pkt = _make_packet("p-miss-key", "ST01", 2, event_time=t0)
    missing_key_pkt["packet_id"] = ""
    unknown_st_pkt = _make_packet("p-unk-st", "ST99", 3, event_time=t0)
    ok_pkt = _make_packet("p-ok", "ST01", 4, event_time=t0)

    bronze_df = _make_bronze_df(
        local_spark,
        [
            ("{broken-json", "ST01", 0, 1, t0),
            (json.dumps(bad_ts_pkt), "ST01", 0, 2, t0),
            (json.dumps(missing_key_pkt), "ST01", 0, 3, t0),
            (json.dumps(unknown_st_pkt), "ST99", 0, 4, t0),
            (json.dumps(ok_pkt), "ST01", 0, 5, t0),
        ],
    )
    cleansed_df, rejected_df, late_df, _ = split_and_clean_batch(
        bronze_df, {"ST01", "ST02"}, cfg, current_watermark=None
    )

    assert tuple(cleansed_df.columns) == CLEANSED_COLUMNS
    assert tuple(rejected_df.columns) == REJECTED_COLUMNS
    assert tuple(late_df.columns) == LATE_COLUMNS

    assert cleansed_df.count() == 1
    assert cleansed_df.collect()[0]["packet_id"] == "p-ok"

    rej_rows = sorted(
        [(r["source_offset"], r["rule_code"], r["reason"]) for r in rejected_df.collect()]
    )
    assert rej_rows == [
        (1, "Q1", "PARSE_ERROR"),
        (2, "Q1", "PARSE_ERROR"),
        (3, "Q2", "MISSING_KEY"),
        (4, "Q3", "UNKNOWN_STATION"),
    ]


def test_q4_q5_q6_cleaning_and_schema_evolution(local_spark):
    t0 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
    cfg = SilverConfig()

    # Q4: lệch đồng hồ 20 phút (> 300s)
    pkt_q4 = _make_packet("p-q4", "ST01", 1, event_time=t0 - timedelta(minutes=20))
    # Q5: pm25 âm, humidity > 100 -> null và INVALID_PARTIAL, giữ các trường hợp lệ khác
    pkt_q5 = _make_packet("p-q5", "ST02", 2, event_time=t0, pm25=-5.0, humidity=120.0, pm10=62.0)
    # Q6: thiếu so2 -> giữ null, vẫn OK nhưng có Q6 trong rules_failed
    pkt_q6 = _make_packet("p-q6", "ST03", 3, event_time=t0, so2=None)
    # Q4 + Q5 kết hợp -> SUSPECT thắng INVALID_PARTIAL
    pkt_q4_q5 = _make_packet("p-q45", "ST04", 4, event_time=t0 - timedelta(minutes=15), co=-10.0)
    # Hợp lệ + trường lạ extra_sensor (schema evolution: bỏ qua an toàn, không lỗi Q1)
    pkt_extra = _make_packet("p-extra", "ST05", 5, event_time=t0, extra_sensor=99.9)

    bronze_df = _make_bronze_df(
        local_spark,
        [
            (json.dumps(pkt_q4), "ST01", 0, 1, t0),
            (json.dumps(pkt_q5), "ST02", 0, 2, t0),
            (json.dumps(pkt_q6), "ST03", 0, 3, t0),
            (json.dumps(pkt_q4_q5), "ST04", 0, 4, t0),
            (json.dumps(pkt_extra), "ST05", 0, 5, t0),
        ],
    )
    cleansed_df, rejected_df, _, _ = split_and_clean_batch(
        bronze_df, {"ST01", "ST02", "ST03", "ST04", "ST05"}, cfg
    )
    assert rejected_df.count() == 0
    by_pid = {r["packet_id"]: r for r in cleansed_df.collect()}

    assert by_pid["p-q4"]["quality_flag"] == "SUSPECT"
    assert by_pid["p-q4"]["rules_failed"] == ["Q4"]

    assert by_pid["p-q5"]["quality_flag"] == "INVALID_PARTIAL"
    assert by_pid["p-q5"]["rules_failed"] == ["Q5"]
    assert by_pid["p-q5"]["pm25"] is None
    assert by_pid["p-q5"]["humidity"] is None
    assert by_pid["p-q5"]["pm10"] == 62.0

    assert by_pid["p-q6"]["quality_flag"] == "OK"
    assert by_pid["p-q6"]["rules_failed"] == ["Q6"]
    assert by_pid["p-q6"]["so2"] is None

    assert by_pid["p-q45"]["quality_flag"] == "SUSPECT"
    assert set(by_pid["p-q45"]["rules_failed"]) == {"Q4", "Q5"}
    assert by_pid["p-q45"]["co"] is None

    assert by_pid["p-extra"]["quality_flag"] == "OK"
    assert by_pid["p-extra"]["rules_failed"] == []


def test_dedup_within_and_across_batches_idempotent(local_spark, tmp_path):
    t0 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
    cfg = SilverConfig()
    cleansed_uri = str(tmp_path / "cleansed_dedup")
    rejected_uri = str(tmp_path / "rejected_dedup")

    pkt_first = _make_packet("pkt-first", "ST01", 1, event_time=t0, pm25=31.0)
    pkt_dup_same = _make_packet("pkt-first", "ST01", 1, event_time=t0, pm25=99.0)
    pkt_dup_later = _make_packet("pkt-later", "ST01", 2, event_time=t0, pm25=88.0)

    batch1 = _make_bronze_df(
        local_spark,
        [
            (json.dumps(pkt_first), "ST01", 0, 10, t0),
            (json.dumps(pkt_dup_same), "ST01", 0, 11, t0 + timedelta(seconds=2)),
            ("{bad-json", "ST01", 0, 12, t0),
        ],
    )
    c1, r1, _, wm1 = split_and_clean_batch(batch1, {"ST01"}, cfg)
    merge_cleansed(local_spark, c1, cleansed_uri, ("event_date", "station_id"))
    merge_quarantine(local_spark, r1, rejected_uri, REJECTED_COLUMNS)

    # Lô 2 chứa bản ghi trùng khóa nghiệp vụ với lô 1 và cùng offset Q1 lặp lại
    batch2 = _make_bronze_df(
        local_spark,
        [
            (json.dumps(pkt_dup_later), "ST01", 0, 15, t0 + timedelta(seconds=10)),
            ("{bad-json", "ST01", 0, 12, t0),
        ],
    )
    c2, r2, _, _ = split_and_clean_batch(batch2, {"ST01"}, cfg, current_watermark=wm1)
    merge_cleansed(local_spark, c2, cleansed_uri, ("event_date", "station_id"))
    merge_quarantine(local_spark, r2, rejected_uri, REJECTED_COLUMNS)

    cleansed_rows = local_spark.read.format("delta").load(cleansed_uri).collect()
    assert len(cleansed_rows) == 1
    assert cleansed_rows[0]["packet_id"] == "pkt-first"
    assert cleansed_rows[0]["pm25"] == 31.0

    assert local_spark.read.format("delta").load(rejected_uri).count() == 1


def test_watermark_routing_and_clock_skew_isolation(local_spark):
    t0 = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)
    cfg = SilverConfig(watermark_delay_s=600, clock_skew_tolerance_s=300)

    # Lô 1: gói bình thường tại t0 và gói lệch đồng hồ dương +40 phút (Q4)
    pkt_normal = _make_packet("p-norm", "ST01", 1, event_time=t0)
    pkt_pos_skew = _make_packet("p-skew", "ST02", 1, event_time=t0 + timedelta(minutes=40))
    batch1 = _make_bronze_df(
        local_spark,
        [
            (json.dumps(pkt_normal), "ST01", 0, 1, t0),
            (json.dumps(pkt_pos_skew), "ST02", 0, 2, t0),
        ],
    )
    _, _, _, wm1 = split_and_clean_batch(batch1, {"ST01", "ST02"}, cfg, current_watermark=None)
    # Watermark phải là t0 - 10 phút, KHÔNG bị kéo lên t0 + 30 phút bởi gói Q4 dương
    assert wm1 == t0 - timedelta(minutes=10)

    # Lô 2: gói trễ 4 phút (trong watermark -> cleansed) và gói trễ 15 phút (vượt watermark -> late)
    pkt_in_wm = _make_packet("p-in-wm", "ST01", 2, event_time=t0 - timedelta(minutes=4))
    pkt_too_late = _make_packet("p-late", "ST01", 3, event_time=t0 - timedelta(minutes=15))
    batch2 = _make_bronze_df(
        local_spark,
        [
            (json.dumps(pkt_in_wm), "ST01", 0, 3, t0 + timedelta(seconds=10)),
            (json.dumps(pkt_too_late), "ST01", 0, 4, t0 + timedelta(seconds=10)),
        ],
    )
    c2, _, l2, _ = split_and_clean_batch(batch2, {"ST01", "ST02"}, cfg, current_watermark=wm1)
    assert [r["packet_id"] for r in c2.collect()] == ["p-in-wm"]
    late_rows = l2.collect()
    assert len(late_rows) == 1
    assert late_rows[0]["packet_id"] == "p-late"
    assert late_rows[0]["lateness_seconds"] == 900  # 15 phút = 900s > 600s


def test_batch_q7_spike_and_q8_stuck_idempotent(local_spark, tmp_path):
    t0 = datetime(2026, 12, 3, 14, 0, 0, tzinfo=timezone.utc)
    cleansed_uri = str(tmp_path / "cleansed_q7_q8")
    cfg = SilverConfig(
        cleansed_path=cleansed_uri,
        stuck_min_consecutive=5,
        stuck_min_duration_s=20,
    )

    # ST01 (dt=5s): mẫu #3 bị spike pm25 (250 so với nền ~35); mẫu #5..#9 (tổng khoảng 20s) bị kẹt temperature=24.0
    # Mẫu #10 có temperature=None (không bị đánh dấu kẹt); các cột khác biến thiên bình thường
    bronze_rows = []
    for i in range(11):
        ts = t0 + timedelta(seconds=5 * i)
        pm25 = 250.0 if i == 3 else 35.0 + (i % 2) * 0.5
        temp = 24.0 if 5 <= i <= 9 else (None if i == 10 else 22.0 + i * 0.3)
        pkt = _make_packet(
            f"p-{i}",
            "ST01",
            i + 1,
            event_time=ts,
            pm25=pm25,
            pm10=55.0 + i * 1.1,
            co=700.0 + i * 10.0,
            no2=40.0 + i * 0.8,
            so2=18.0 + i * 0.4,
            o3=50.0 + i * 0.9,
            temperature=temp,
            humidity=70.0 + i * 0.5,
            pressure=1012.0 + i * 0.2,
        )
        bronze_rows.append((json.dumps(pkt), "ST01", 0, i + 1, ts))

    # ST02 (dt=0.5s, mô phỏng S2): 5 mẫu temperature giống nhau chỉ kéo dài 2s (< 20s) -> KHÔNG báo giả Q8
    for j in range(5):
        ts = t0 + timedelta(milliseconds=500 * j)
        pkt = _make_packet(
            f"s2-{j}",
            "ST02",
            j + 1,
            event_time=ts,
            pm25=32.0 + j * 0.2,
            pm10=50.0 + j * 0.3,
            co=680.0 + j * 5.0,
            no2=38.0 + j * 0.2,
            so2=16.0 + j * 0.1,
            o3=48.0 + j * 0.3,
            temperature=25.0,
            humidity=74.0 + j * 0.2,
            pressure=1011.0 + j * 0.1,
        )
        bronze_rows.append((json.dumps(pkt), "ST02", 1, j + 1, ts))

    bronze_df = _make_bronze_df(local_spark, bronze_rows)
    c_df, _, _, _ = split_and_clean_batch(bronze_df, {"ST01", "ST02"}, cfg)
    merge_cleansed(local_spark, c_df, cleansed_uri, ("event_date", "station_id"))

    res1 = run_validate_batch(local_spark, cfg)
    assert res1["rows_scanned"] == 16
    assert res1["q7_flagged"] == 1
    assert res1["q8_flagged"] == 5
    assert res1["rows_updated"] == 6

    all_rows = local_spark.read.format("delta").load(cleansed_uri).collect()
    st01_rows = {r["seq_no"]: r for r in all_rows if r["station_id"] == "ST01"}
    st02_rows = [r for r in all_rows if r["station_id"] == "ST02"]
    # Chỉ đúng mẫu spike (seq_no=4, index 3) bị Q7; mẫu hồi phục (seq_no=5) vẫn OK
    assert st01_rows[4]["quality_flag"] == "SUSPECT"
    assert "Q7" in st01_rows[4]["rules_failed"]
    assert st01_rows[5]["quality_flag"] == "OK"
    # Chuỗi kẹt seq_no 6..10 bị Q8
    for seq in range(6, 11):
        assert st01_rows[seq]["quality_flag"] == "SUSPECT"
        assert "Q8" in st01_rows[seq]["rules_failed"]
    # Mẫu null cuối cùng không bị Q8
    assert "Q8" not in st01_rows[11]["rules_failed"]
    # ST02 (tần suất 0.5s trong 2s) không bị báo giả Q8
    assert all(r["quality_flag"] == "OK" and "Q8" not in r["rules_failed"] for r in st02_rows)

    # Chạy lại lần 2 phải idempotent: 0 dòng cập nhật thêm
    res2 = run_validate_batch(local_spark, cfg)
    assert res2["rows_updated"] == 0


def test_silver_stream_available_now_and_audit_end_to_end(local_spark, tmp_path):
    t0 = datetime(2026, 12, 3, 15, 0, 0, tzinfo=timezone.utc)
    sim_path = Path(__file__).resolve().parents[1] / "config" / "simulator.yaml"

    bronze_uri = str(tmp_path / "raw_telemetry")
    cleansed_uri = str(tmp_path / "cleansed_telemetry")
    rejected_uri = str(tmp_path / "quarantine_rejected")
    late_uri = str(tmp_path / "quarantine_late")
    dim_uri = str(tmp_path / "ref_dim_station")
    ckpt_uri = str(tmp_path / "ckpt_silver")

    rows = []
    # 6 mẫu hợp lệ ST01 (mẫu 2 bị spike Q7) + 1 trùng + 1 Q5 + 1 Q6 + 1 Q1 + 1 Q3
    for i in range(6):
        ts = t0 + timedelta(seconds=5 * i)
        pm25 = 300.0 if i == 2 else 30.0 + i
        rows.append((json.dumps(_make_packet(f"ok-{i}", "ST01", i + 1, ts, pm25=pm25)), "ST01", 0, i + 1, ts))
    rows.append((json.dumps(_make_packet("ok-0", "ST01", 1, t0, pm25=30.0)), "ST01", 0, 20, t0 + timedelta(seconds=1)))
    rows.append((json.dumps(_make_packet("bad-q5", "ST02", 1, t0, humidity=150.0)), "ST02", 1, 1, t0))
    rows.append((json.dumps(_make_packet("miss-q6", "ST03", 1, t0, no2=None)), "ST03", 2, 1, t0))
    rows.append(("{broken", "ST01", 0, 21, t0))
    rows.append((json.dumps(_make_packet("unk-q3", "ST99", 1, t0)), "ST99", 3, 1, t0))

    bronze_df = _make_bronze_df(local_spark, rows)
    bronze_df.write.format("delta").mode("append").partitionBy("ingest_date", "source_key").save(bronze_uri)

    cfg = SilverConfig(
        bronze_path=bronze_uri,
        cleansed_path=cleansed_uri,
        rejected_path=rejected_uri,
        late_path=late_uri,
        dim_station_path=dim_uri,
        checkpoint_path=ckpt_uri,
        simulator_config_path=str(sim_path),
        available_now=True,
    )

    query = start_silver_stream(local_spark, cfg)
    query.awaitTermination()
    assert query.exception() is None

    run_validate_batch(local_spark, cfg)
    report = audit_silver_tables(local_spark, cfg)

    assert report["ok"] is True
    assert report["total_cleansed"] == 8  # 6 ST01 + 1 ST02 (Q5) + 1 ST03 (Q6)
    assert report["duplicate_business_keys"] == 0
    assert report["out_of_range_leaks"] == 0
    assert report["unknown_stations_in_cleansed"] == 0
    assert report["rejected_total"] == 2
    assert report["rule_counts"]["Q7"] == 1
    assert report["partition_columns"] == ["event_date", "station_id"]

    # Kiểm tra thư mục phân vùng vật lý theo event_date và station_id
    station_dirs = sorted(p.name for p in (tmp_path / "cleansed_telemetry").rglob("station_id=*") if p.is_dir())
    assert station_dirs == ["station_id=ST01", "station_id=ST02", "station_id=ST03"]
