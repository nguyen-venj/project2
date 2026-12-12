"""Kiểm thử tầng Gold (tuần 9): Reference, P3 (giờ), P4 (ngày), P5 (bù trễ), P6 (compaction), Audit và Airflow."""
from __future__ import annotations

import ast
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))
sys.path.insert(0, str(ROOT_DIR / "airflow" / "dags"))

from docker_runner import run_in_spark  # noqa: E402
from gold.audit import audit_gold_tables, evaluate_gold_audit, format_gold_report  # noqa: E402
from gold.config import GoldConfig, load_gold_config  # noqa: E402
from gold.daily import run_daily_pipeline  # noqa: E402
from gold.hourly import compute_vector_wind_dir, local_hour_keys, run_hourly_pipeline  # noqa: E402
from gold.maintenance import run_table_maintenance  # noqa: E402
from gold.reference import (  # noqa: E402
    DIM_AQI_BREAKPOINT_COLUMNS,
    DIM_DATE_COLUMNS,
    DIM_DISTRICT_COLUMNS,
    DIM_STATION_COLUMNS,
    DIM_TIME_COLUMNS,
    build_dim_aqi_breakpoint_records,
    build_dim_date_records,
    build_dim_district_records,
    build_dim_time_records,
    init_all_reference_tables,
)
from gold.reprocess import run_late_reprocess  # noqa: E402
from lakehouse.aqi import classify_aqi_trend, round_sub_aqi  # noqa: E402
from silver.config import SilverConfig  # noqa: E402
from silver.pipeline import merge_cleansed, merge_quarantine  # noqa: E402
from silver.rules import LATE_COLUMNS, split_and_clean_batch  # noqa: E402


# ---------- Kiểm thử thuần Python ----------


def test_load_gold_config_defaults():
    cfg = load_gold_config(str(ROOT_DIR / "config" / "gold.yaml"))
    assert cfg.fact_hourly_path == "curated/fact_aq_hourly"
    assert cfg.fact_daily_path == "curated/fact_aq_daily"
    assert cfg.agg_district_hourly_path == "curated/agg_district_hourly"
    assert cfg.agg_district_daily_path == "curated/agg_district_daily"
    assert cfg.ops_run_log_path == "ops/pipeline_run_log"
    assert cfg.expected_count_for() == 720
    assert cfg.expected_count_for(1.0) == 3600
    assert cfg.hourly_min_valid_ratio == 0.75
    assert cfg.rolling_8h_min_hours == 6
    assert cfg.daily_min_hours == 18


def test_reference_builders():
    sim_path = str(ROOT_DIR / "config" / "simulator.yaml")
    districts = build_dim_district_records(sim_path)
    assert len(districts) == 5
    assert [d["district_key"] for d in districts] == [1, 2, 3, 4, 5]

    times = build_dim_time_records()
    assert len(times) == 24
    assert times[0]["time_key"] == 1 and times[0]["hour_label"] == "01:00"
    assert times[-1]["time_key"] == 24 and times[-1]["hour_label"] == "00:00"

    dates = build_dim_date_records("2026-01-01", "2026-12-31")
    assert len(dates) == 365
    seasons = {d["month"]: d["season"] for d in dates}
    assert (seasons[3], seasons[6], seasons[9], seasons[12]) == ("Xuân", "Hạ", "Thu", "Đông")

    bps = build_dim_aqi_breakpoint_records()
    assert len(bps) == 56  # 7 chuỗi x 8 mức
    o3_8h_nulls = [r for r in bps if r["pollutant"] == "o3" and r["avg_period"] == "8h" and r["bp_value"] is None]
    assert len(o3_8h_nulls) == 2


def test_vector_wind_direction_and_trend_helpers():
    import math

    s = math.sin(math.radians(350.0)) + math.sin(math.radians(10.0))
    c = math.cos(math.radians(350.0)) + math.cos(math.radians(10.0))
    deg = compute_vector_wind_dir(s, c, 2)
    assert deg is not None and (deg < 1.0 or deg > 359.0)

    lk = local_hour_keys(datetime(2026, 12, 3, 16, 0, 0, tzinfo=timezone.utc), utc_offset_hours=7)
    assert lk["event_date"] == date(2026, 12, 3)
    assert lk["time_key"] == 24
    assert lk["hour_label_local"] == "00:00"
    assert lk["hour_key"] == 2026120324

    assert round_sub_aqi(None) is None
    assert round_sub_aqi(59.5) == 60
    assert classify_aqi_trend(None) is None
    assert classify_aqi_trend(5) == "INCREASING"
    assert classify_aqi_trend(-6) == "DECREASING"
    assert classify_aqi_trend(2) == "STABLE"


def test_evaluate_gold_audit_pass_and_fail():
    base = dict(
        ref_counts={
            "dim_station": 5,
            "dim_district": 5,
            "dim_time": 24,
            "dim_date": 1095,
            "dim_aqi_breakpoint": 56,
        },
        hourly_total=24,
        hourly_distinct_keys=24,
        hourly_aqi_errors=0,
        hourly_valid_aqi=20,
        hourly_completeness_counts={"COMPLETE": 20, "INSUFFICIENT": 4},
        hourly_trend_counts={"STABLE": 15, "INCREASING": 5, "NULL": 4},
        district_hourly_total=24,
        district_hourly_distinct_keys=24,
        district_hourly_aqi_errors=0,
        daily_total=1,
        daily_distinct_keys=1,
        daily_aqi_errors=0,
        daily_valid_aqi=1,
        district_daily_total=1,
        district_daily_distinct_keys=1,
        district_daily_aqi_errors=0,
        ops_log_rows=3,
    )
    ok_rep = evaluate_gold_audit(**base)
    assert ok_rep["ok"] is True
    assert "KIEM CHUNG GOLD THANH CONG" in format_gold_report(ok_rep)

    bad_rep = evaluate_gold_audit(**{**base, "hourly_aqi_errors": 1})
    assert bad_rep["ok"] is False
    assert "KIEM CHUNG GOLD THAT BAI" in format_gold_report(bad_rep)


def test_docker_runner_pauses_and_resumes_on_success_and_error():
    events = []

    class FakeContainer:
        def __init__(self, name, status="running"):
            self.id = f"id-{name}"
            self.name = name
            self.status = status

        def reload(self):
            pass

        def stop(self, timeout=30):
            events.append(("stop", self.name))
            self.status = "exited"

        def start(self):
            events.append(("start", self.name))
            self.status = "running"

    class FakeContainers:
        def __init__(self, mapping):
            self._m = mapping

        def get(self, name):
            return self._m[name]

    class FakeAPI:
        def __init__(self, exit_code):
            self.exit_code = exit_code

        def exec_create(self, cid, cmd, workdir, stdout, stderr):
            events.append(("exec_create", cid, cmd))
            return {"Id": "exec-1"}

        def exec_start(self, eid, stream=True):
            yield b"line1\n"

        def exec_inspect(self, eid):
            return {"ExitCode": self.exit_code}

    mapping = {
        "spark": FakeContainer("spark"),
        "bronze": FakeContainer("bronze"),
        "silver": FakeContainer("silver"),
    }
    client_ok = SimpleNamespace(containers=FakeContainers(mapping), api=FakeAPI(0))
    assert run_in_spark(["python", "-V"], pause_containers=("bronze", "silver"), docker_client=client_ok) == 0
    assert events == [
        ("stop", "bronze"),
        ("stop", "silver"),
        ("exec_create", "id-spark", ["python", "-V"]),
        ("start", "silver"),
        ("start", "bronze"),
    ]

    events.clear()
    client_err = SimpleNamespace(containers=FakeContainers(mapping), api=FakeAPI(2))
    with pytest.raises(RuntimeError):
        run_in_spark(["python", "bad.py"], pause_containers=("silver",), docker_client=client_err)
    assert events == [
        ("stop", "silver"),
        ("exec_create", "id-spark", ["python", "bad.py"]),
        ("start", "silver"),
    ]


def test_airflow_dags_syntax_and_ids():
    dags_dir = ROOT_DIR / "airflow" / "dags"
    py_files = sorted(p for p in dags_dir.glob("*.py") if p.name != "docker_runner.py")
    assert len(py_files) == 7
    found_ids = set()
    for path in py_files:
        src = path.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg == "dag_id" and isinstance(node.value, ast.Constant):
                found_ids.add(node.value.value)
    assert found_ids == {
        "dq_raw_reconcile",
        "cleansed_validate_batch",
        "curated_hourly",
        "curated_daily",
        "late_reprocess",
        "table_maintenance",
        "dq_monitoring",
    }


# ---------- Kiểm thử Spark + Delta cục bộ ----------


@pytest.fixture(scope="module")
def local_spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("gold_spark_warehouse")
    builder = (
        SparkSession.builder.appName("test-gold-local")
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


def _make_cleansed_packet(
    packet_id: str,
    station_id: str,
    seq_no: int,
    event_time: datetime,
    **overrides,
) -> dict:
    et = event_time.astimezone(timezone.utc)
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
        "temperature": 24.0,
        "humidity": 70.0,
        "pressure": 1012.0,
        "wind_speed": 2.0,
        "wind_dir": 90.0,
        "rainfall": 0.1,
    }
    pkt.update(overrides)
    return pkt


def _write_cleansed_from_packets(spark, cleansed_uri: str, items: list[tuple[dict, datetime]]):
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
    rows = [(json.dumps(pkt), pkt["station_id"], 0, idx + 1, ing) for idx, (pkt, ing) in enumerate(items)]
    bronze_df = (
        spark.createDataFrame(rows, schema=schema)
        .withColumn("source_stream", F.lit("aq.telemetry.raw"))
        .withColumn("source_timestamp", F.col("ingest_time"))
        .withColumn("ingest_date", F.to_date(F.col("ingest_time")))
    )
    s_cfg = SilverConfig(clock_skew_enabled=True, clock_skew_tolerance_s=300)
    stations = sorted({pkt["station_id"] for pkt, _ in items})
    c_df, _, _, _ = split_and_clean_batch(bronze_df, stations, s_cfg)
    merge_cleansed(spark, c_df, cleansed_uri, ("event_date", "station_id"))


def _make_gold_cfg(tmp_path: Path) -> GoldConfig:
    return GoldConfig(
        cleansed_path=str(tmp_path / "cleansed"),
        late_path=str(tmp_path / "late"),
        rejected_path=str(tmp_path / "rejected"),
        bronze_path=str(tmp_path / "bronze"),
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


def test_init_all_reference_tables_delta(local_spark, tmp_path):
    cfg = _make_gold_cfg(tmp_path)
    res = init_all_reference_tables(local_spark, cfg, overwrite=True, extra_stations=6)

    assert res["dim_station"]["rows"] == 6
    assert res["dim_district"]["rows"] == 5
    assert res["dim_time"]["rows"] == 24
    assert res["dim_date"]["rows"] == 365
    assert res["dim_aqi_breakpoint"]["rows"] == 56

    assert tuple(local_spark.read.format("delta").load(cfg.dim_station_path).columns) == DIM_STATION_COLUMNS
    assert tuple(local_spark.read.format("delta").load(cfg.dim_district_path).columns) == DIM_DISTRICT_COLUMNS
    assert tuple(local_spark.read.format("delta").load(cfg.dim_time_path).columns) == DIM_TIME_COLUMNS
    assert tuple(local_spark.read.format("delta").load(cfg.dim_date_path).columns) == DIM_DATE_COLUMNS
    assert tuple(local_spark.read.format("delta").load(cfg.dim_aqi_breakpoint_path).columns) == DIM_AQI_BREAKPOINT_COLUMNS


def test_hourly_pipeline_nowcast_aqi_district_trends_idempotent(local_spark, tmp_path):
    # Dùng 6 trạm (ST01 và ST06 cùng quận Cầu Giấy) để kiểm tra tổng hợp nồng độ quận
    cfg = _make_gold_cfg(tmp_path)
    init_all_reference_tables(local_spark, cfg, overwrite=True, extra_stations=6)

    base_t = datetime(2026, 12, 4, 1, 0, 0, tzinfo=timezone.utc)  # 08:00 UTC+7
    items = []
    seq = 1
    # 3 giờ liên tiếp (expected_count=2 -> cần >=2 mẫu hợp lệ để tính avg)
    for h in range(3):
        t_h = base_t + timedelta(hours=h)
        pm_st01 = [20.0, 25.0, 65.0][h]  # giờ thứ 3 tăng mạnh -> INCREASING
        for m in range(2):
            ts = t_h + timedelta(minutes=m * 10)
            items.append((_make_cleansed_packet(f"s1-{seq}", "ST01", seq, ts, pm25=pm_st01, pm10=pm_st01 + 20), ts))
            seq += 1
            items.append((_make_cleansed_packet(f"s6-{seq}", "ST06", seq, ts, pm25=15.0, pm10=30.0), ts))
            seq += 1

    # ST01 có thêm 1 bản ghi Q4 SUSPECT tại giờ thứ 3 (phải bị loại khỏi phép tính)
    items.append(
        (
            _make_cleansed_packet("s1-suspect", "ST01", 999, base_t + timedelta(hours=2, minutes=20), pm25=999.0),
            base_t + timedelta(hours=3),
        )
    )
    # ST02 chỉ có 1 mẫu ở giờ 0 (< ceil(0.75 * 2) = 2) -> INSUFFICIENT_SAMPLES
    items.append((_make_cleansed_packet("s2-1", "ST02", 1, base_t, pm25=40.0), base_t))
    # ST03 có 2 mẫu ở giờ 0 nhưng thiếu bụi (Q5 humidity ngoài miền -> INVALID_PARTIAL, bụi None) -> MISSING_DUST
    for m in range(2):
        ts = base_t + timedelta(minutes=m * 10)
        items.append((_make_cleansed_packet(f"s3-{m}", "ST03", m + 1, ts, pm25=None, pm10=None, humidity=150.0), ts))

    _write_cleansed_from_packets(local_spark, cfg.cleansed_path, items)

    res1 = run_hourly_pipeline(local_spark, cfg, expected_count=2)
    assert res1["status"] == "SUCCESS"
    assert res1["station_hours_written"] == 8  # 3h*ST01 + 3h*ST06 + 1h*ST02 + 1h*ST03

    fact_rows = local_spark.read.format("delta").load(cfg.fact_hourly_path).collect()
    by_st_h = {(r["station_id"], r["time_key"]): r for r in fact_rows}

    # Giờ 1 (08:00 -> time_key=9): Nowcast cần >=2/3 giá trị gần nhất -> giờ đầu mới có 1 giờ nên INSUFFICIENT_NOWCAST
    r_h0 = by_st_h[("ST01", 9)]
    assert r_h0["sample_count"] == 2
    assert r_h0["aqi_status"] == "INSUFFICIENT_NOWCAST"
    assert r_h0["aqi_hour"] is None

    # Giờ 2 (time_key=10): có 2 giờ gần nhất -> VALID, không có pm25=999 của SUSPECT
    r_h1 = by_st_h[("ST01", 10)]
    assert r_h1["aqi_status"] == "VALID"
    assert r_h1["aqi_hour"] is not None

    # Giờ 3 (time_key=11): ST01 tăng mạnh pm25 lên 65 -> INCREASING, không lọt bản ghi SUSPECT (sample_count == 2)
    r_h2 = by_st_h[("ST01", 11)]
    assert r_h2["sample_count"] == 2
    assert r_h2["avg_pm25"] == 65.0
    assert r_h2["aqi_delta_1h"] is not None and r_h2["aqi_delta_1h"] > 0
    assert r_h2["aqi_trend"] == "INCREASING"
    assert r_h2["aqi_ma_3h"] is not None

    assert by_st_h[("ST02", 9)]["aqi_status"] == "INSUFFICIENT_SAMPLES"
    assert by_st_h[("ST03", 9)]["aqi_status"] == "INSUFFICIENT_SAMPLES"

    # Kiểm tra tổng hợp quận Cầu Giấy (district_key=1): gộp trung bình nồng độ ST01 (65) và ST06 (15) = 40.0
    dist_rows = {
        (r["district_key"], r["time_key"]): r
        for r in local_spark.read.format("delta").load(cfg.agg_district_hourly_path).collect()
    }
    cg_h2 = dist_rows[(1, 11)]
    assert cg_h2["station_count"] == 2
    assert cg_h2["avg_pm25"] == 40.0

    # Chạy lại lần 2 -> idempotent, không sinh dòng trùng
    res2 = run_hourly_pipeline(local_spark, cfg, expected_count=2)
    assert res2["status"] == "SUCCESS"
    assert local_spark.read.format("delta").load(cfg.fact_hourly_path).count() == 8
    assert local_spark.read.format("delta").load(cfg.ops_run_log_path).count() >= 2


def test_daily_pipeline_24h_o3_8h_cross_midnight_and_o3_gt_400_idempotent(local_spark, tmp_path):
    cfg = _make_gold_cfg(tmp_path)
    init_all_reference_tables(local_spark, cfg, overwrite=True)

    # 7 giờ cuối ngày 2026-12-03 UTC+7 (17:00..23:00 local = 10:00Z..16:00Z) + 24 giờ ngày 2026-12-04 UTC+7
    start_utc = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)
    items = []
    seq = 1
    for h in range(31):
        t_h = start_utc + timedelta(hours=h)
        # 7 giờ cuối ngày D-1 + giờ đầu ngày D có O3 = 450 ug/m3 -> trung bình 8h đầu ngày D = 450 (> 400 -> bỏ O3 8h)
        o3_val = 450.0 if h <= 7 else 60.0
        for m in range(2):
            ts = t_h + timedelta(minutes=m * 10)
            items.append(
                (
                    _make_cleansed_packet(
                        f"d-st1-{seq}", "ST01", seq, ts, pm25=30.0, pm10=50.0, o3=o3_val
                    ),
                    ts,
                )
            )
            seq += 1

    # ST02 chỉ có 10 giờ của ngày 2026-12-04 (< 18 giờ) -> INSUFFICIENT_HOURS
    day2_start_utc = datetime(2026, 12, 3, 17, 0, 0, tzinfo=timezone.utc)
    for h in range(10):
        t_h = day2_start_utc + timedelta(hours=h)
        for m in range(2):
            ts = t_h + timedelta(minutes=m * 10)
            items.append((_make_cleansed_packet(f"d-st2-{seq}", "ST02", seq, ts, pm25=25.0), ts))
            seq += 1

    _write_cleansed_from_packets(local_spark, cfg.cleansed_path, items)
    run_hourly_pipeline(local_spark, cfg, expected_count=2)

    d_res1 = run_daily_pipeline(local_spark, cfg, start_date=date(2026, 12, 4), end_date=date(2026, 12, 4))
    assert d_res1["status"] == "SUCCESS"
    assert d_res1["station_days_written"] == 2

    daily_by_st = {
        r["station_id"]: r for r in local_spark.read.format("delta").load(cfg.fact_daily_path).collect()
    }
    st1 = daily_by_st["ST01"]
    assert st1["valid_hours_total"] == 24
    assert st1["valid_hours_o3_8h"] == 24  # nhờ đọc 7 giờ cuối ngày 2026-12-03 xuyên đêm
    assert st1["o3_8h_max"] == 450.0
    assert st1["aqi_o3_8h"] is None  # Quy tắc QĐ 1459: o3_8h > 400 ug/m3 không tính theo 8h
    assert st1["aqi_o3_1h"] is not None and st1["aqi_o3"] == st1["aqi_o3_1h"]
    assert st1["dominant_pollutant"] == "o3"  # o3 1h=450 -> AQI ~ 212 > pm25 30 -> AQI ~ 60
    assert st1["aqi_day"] is not None and st1["aqi_day"] > 200
    assert st1["completeness_flag"] == "COMPLETE"

    st2 = daily_by_st["ST02"]
    assert st2["valid_hours_total"] == 10
    assert st2["aqi_day"] is None
    assert st2["aqi_status"] == "INSUFFICIENT_HOURS"
    assert st2["completeness_flag"] == "INSUFFICIENT"

    # Chạy lại lần 2 -> idempotent
    run_daily_pipeline(local_spark, cfg, start_date=date(2026, 12, 4), end_date=date(2026, 12, 4))
    assert local_spark.read.format("delta").load(cfg.fact_daily_path).count() == 2
    assert local_spark.read.format("delta").load(cfg.agg_district_daily_path).count() == 2


def test_late_reprocess_p5_and_idempotency(local_spark, tmp_path):
    cfg = _make_gold_cfg(tmp_path)
    init_all_reference_tables(local_spark, cfg, overwrite=True)

    t0 = datetime(2026, 12, 5, 1, 0, 0, tzinfo=timezone.utc)
    # Ban đầu Cleansed có 1 mẫu tại giờ t0 (chưa đủ min_valid_samples=2) và đủ 2 mẫu ở giờ t0+1h
    _write_cleansed_from_packets(
        local_spark,
        cfg.cleansed_path,
        [
            (_make_cleansed_packet("base-1", "ST01", 1, t0, pm25=20.0), t0),
            (_make_cleansed_packet("base-2", "ST01", 2, t0 + timedelta(hours=1), pm25=30.0), t0 + timedelta(hours=1)),
            (
                _make_cleansed_packet("base-3", "ST01", 3, t0 + timedelta(hours=1, minutes=10), pm25=30.0),
                t0 + timedelta(hours=1, minutes=10),
            ),
        ],
    )
    run_hourly_pipeline(local_spark, cfg, expected_count=2)

    # Chèn 1 gói trễ của giờ t0 vào quarantine.telemetry_late
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

    late_ts = t0 + timedelta(minutes=15)
    ing_ts = t0 + timedelta(hours=1)
    late_pkt = _make_cleansed_packet("late-1", "ST01", 4, late_ts, pm25=60.0)
    late_schema = StructType(
        [
            StructField("packet_id", StringType(), False),
            StructField("station_id", StringType(), False),
            StructField("seq_no", LongType(), False),
            StructField("schema_ver", StringType(), False),
            StructField("event_time", TimestampType(), False),
            StructField("ingest_time", TimestampType(), False),
            StructField("payload_raw", StringType(), False),
            StructField("source_stream", StringType(), False),
            StructField("source_partition", LongType(), False),
            StructField("source_offset", LongType(), False),
            StructField("watermark_at_detection", TimestampType(), False),
            StructField("lateness_seconds", LongType(), False),
            StructField("detected_time", TimestampType(), False),
        ]
    )
    late_df = local_spark.createDataFrame(
        [
            (
                "late-1",
                "ST01",
                4,
                "1.0",
                late_ts,
                ing_ts,
                json.dumps(late_pkt),
                "aq.telemetry.raw",
                0,
                99,
                ing_ts - timedelta(minutes=10),
                3600,
                ing_ts,
            )
        ],
        schema=late_schema,
    ).withColumn("detected_date", F.to_date(F.col("detected_time")))
    merge_quarantine(local_spark, late_df.select(*LATE_COLUMNS), cfg.late_path, LATE_COLUMNS)

    p5_res1 = run_late_reprocess(local_spark, cfg, expected_count=2)
    assert p5_res1["status"] == "SUCCESS"
    assert p5_res1["late_inserted"] == 1

    # Giờ t0 bây giờ đã đủ 2 mẫu (20.0 và 60.0 -> avg_pm25 = 40.0) và giờ t0+1h cập nhật Nowcast
    fh = {
        r["window_start"].replace(tzinfo=timezone.utc): r
        for r in local_spark.read.format("delta").load(cfg.fact_hourly_path).collect()
    }
    assert fh[t0]["sample_count"] == 2
    assert fh[t0]["avg_pm25"] == 40.0
    assert fh[t0 + timedelta(hours=1)]["aqi_hour"] is not None

    # Chạy lại P5 lần 2 -> không còn bản ghi mới -> SKIPPED, late_inserted == 0
    p5_res2 = run_late_reprocess(local_spark, cfg, expected_count=2)
    assert p5_res2["status"] == "SKIPPED"
    assert p5_res2["late_inserted"] == 0


def test_maintenance_p6_and_gold_audit_end_to_end(local_spark, tmp_path):
    cfg = _make_gold_cfg(tmp_path)
    init_all_reference_tables(local_spark, cfg, overwrite=True)

    t0 = datetime(2026, 12, 5, 1, 0, 0, tzinfo=timezone.utc)
    items = []
    seq = 1
    for h in range(3):
        for m in range(2):
            ts = t0 + timedelta(hours=h, minutes=m * 10)
            items.append((_make_cleansed_packet(f"m-{seq}", "ST01", seq, ts, pm25=30.0 + h * 5), ts))
            seq += 1
    _write_cleansed_from_packets(local_spark, cfg.cleansed_path, items)
    run_hourly_pipeline(local_spark, cfg, expected_count=2)
    run_daily_pipeline(local_spark, cfg)

    m_res = run_table_maintenance(
        local_spark,
        cfg,
        tables=[cfg.cleansed_path, cfg.fact_hourly_path, cfg.fact_daily_path],
        run_vacuum=False,
    )
    assert m_res["status"] == "SUCCESS"
    assert m_res["optimized_tables"] == 3

    report = audit_gold_tables(local_spark, cfg)
    assert report["ok"] is True
    assert report["reference_ok"] is True
    assert report["fact_aq_hourly"]["duplicate_keys"] == 0
    assert report["fact_aq_hourly"]["aqi_consistency_errors"] == 0
    assert report["fact_aq_daily"]["duplicate_keys"] == 0
    assert report["ops_pipeline_run_log_rows"] >= 3
