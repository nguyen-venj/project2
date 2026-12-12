"""Engine kiểm tra chất lượng dữ liệu khai báo theo từng vùng (Raw, Reference, Cleansed, Curated)."""
from __future__ import annotations

import glob
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import reduce
from operator import or_
from typing import Dict, List, Optional, Sequence

from ingestion.bronze import BRONZE_COLUMNS
from ingestion.reconcile import REQUIRED_METADATA_COLUMNS, reconcile_bronze_table
from silver.config import load_silver_config
from silver.rules import CLEANSED_COLUMNS, MEASUREMENT_COLUMNS, VALID_QUALITY_FLAGS

from .config import DQConfig, resolve_storage_path

VALID_AQI_COLORS = ("Xanh", "Vàng", "Da cam", "Đỏ", "Tím", "Nâu")
VALID_COMPLETENESS_FLAGS = ("COMPLETE", "PARTIAL", "INSUFFICIENT")
VALID_REJECTED_RULES = ("Q1", "Q2", "Q3")


@dataclass
class ExpectationResult:
    """Kết quả đánh giá một quy tắc chất lượng dữ liệu."""

    dq_run_id: str
    suite_name: str
    zone: str
    table_name: str
    rule_id: str
    rule_name: str
    expectation_type: str
    severity: str
    passed: bool
    observed_value: str
    threshold_desc: str
    failed_count: int
    total_count: int
    details: Dict[str, object] = field(default_factory=dict)
    evaluated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


def _make_result(
    dq_run_id: str,
    cfg: DQConfig,
    suite_name: str,
    zone: str,
    table_name: str,
    rule_id: str,
    rule_name: str,
    expectation_type: str,
    passed: bool,
    observed_value: object,
    threshold_desc: str,
    failed_count: int,
    total_count: int,
    details: Optional[Dict[str, object]] = None,
    now_utc: Optional[datetime] = None,
) -> ExpectationResult:
    return ExpectationResult(
        dq_run_id=dq_run_id,
        suite_name=suite_name,
        zone=zone,
        table_name=table_name,
        rule_id=rule_id,
        rule_name=rule_name,
        expectation_type=expectation_type,
        severity=cfg.severity_for(rule_id),
        passed=bool(passed),
        observed_value=str(observed_value),
        threshold_desc=threshold_desc,
        failed_count=int(failed_count),
        total_count=int(total_count),
        details=dict(details or {}),
        evaluated_at=now_utc or datetime.now(timezone.utc),
    )


def _missing_table_result(
    dq_run_id: str,
    cfg: DQConfig,
    suite_name: str,
    zone: str,
    table_name: str,
    rule_id: str,
    rule_name: str,
    expectation_type: str,
    threshold_desc: str,
    uri: str,
    now_utc: datetime,
) -> ExpectationResult:
    return _make_result(
        dq_run_id,
        cfg,
        suite_name,
        zone,
        table_name,
        rule_id,
        rule_name,
        expectation_type,
        passed=False,
        observed_value="TABLE_NOT_FOUND",
        threshold_desc=threshold_desc,
        failed_count=1,
        total_count=0,
        details={"uri": uri},
        now_utc=now_utc,
    )


def _hourly_consistency_error_cond():
    from pyspark.sql import functions as F

    sub_cols = ("aqi_pm25", "aqi_pm10", "aqi_co", "aqi_no2", "aqi_so2", "aqi_o3")
    max_sub = F.greatest(*[F.coalesce(F.col(c), F.lit(-1)) for c in sub_cols])
    return F.col("aqi_hour").isNotNull() & (
        (F.col("aqi_hour") != max_sub)
        | (F.col("aqi_hour") < F.lit(0))
        | (F.col("nowcast_pm25").isNull() & F.col("nowcast_pm10").isNull())
        | F.col("dominant_pollutant").isNull()
        | F.col("aqi_category").isNull()
        | F.col("aqi_color").isNull()
        | (~F.col("aqi_color").isin(list(VALID_AQI_COLORS)))
    )


def _daily_consistency_error_cond():
    from pyspark.sql import functions as F

    sub_cols = ("aqi_pm25", "aqi_pm10", "aqi_co", "aqi_so2", "aqi_no2", "aqi_o3")
    max_sub = F.greatest(*[F.coalesce(F.col(c), F.lit(-1)) for c in sub_cols])
    return (
        F.col("aqi_day").isNotNull()
        & (
            (F.col("aqi_day") != max_sub)
            | (F.col("aqi_day") < F.lit(0))
            | (F.col("pm25_24h_avg").isNull() & F.col("pm10_24h_avg").isNull())
            | F.col("dominant_pollutant").isNull()
            | F.col("aqi_category").isNull()
            | F.col("aqi_color").isNull()
            | (~F.col("aqi_color").isin(list(VALID_AQI_COLORS)))
        )
    ) | ((F.col("o3_8h_max") > F.lit(400.0)) & F.col("aqi_o3_8h").isNotNull())


def _find_latest_sent_log(cfg: DQConfig, sent_log_path: Optional[str]) -> Optional[str]:
    if sent_log_path:
        return sent_log_path
    files = sorted(glob.glob(cfg.sent_log_glob), key=os.path.getmtime)
    return files[-1] if files else None


def evaluate_raw_suite(
    spark,
    cfg: DQConfig,
    dq_run_id: str,
    sent_log_path: Optional[str] = None,
    now_utc: Optional[datetime] = None,
) -> List[ExpectationResult]:
    """Bộ 1 (raw_suite): Kiểm tra schema, dung lượng, metadata, khóa tự nhiên, JSON và đối soát Raw."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    ts = now_utc or datetime.now(timezone.utc)
    uri = resolve_storage_path(cfg.bronze_path)
    suite, zone, tbl = "raw_suite", "Raw", "raw.telemetry"

    if not DeltaTable.isDeltaTable(spark, uri):
        specs = [
            ("RAW_01", "Kiểm tra đầy đủ 8 cột chuẩn Bronze", "expect_table_columns_to_match_set", "Đủ 8 cột BRONZE_COLUMNS"),
            ("RAW_02", "Bảng raw.telemetry có dữ liệu", "expect_table_row_count_to_be_between", ">= 1 bản ghi"),
            ("RAW_03", "Không NULL 6 cột metadata bắt buộc", "expect_column_values_to_not_be_null", "0 giá trị NULL"),
            ("RAW_04", "Duy nhất khóa tự nhiên Kafka", "expect_compound_columns_to_be_unique", "0 bản ghi trùng khóa"),
            ("RAW_05", "Tỉ lệ payload phân tích được JSON", "expect_column_json_parseable_rate_to_be_between", f">= {cfg.raw_min_json_parseable_pct}%"),
            ("RAW_06", "Đối soát không mất gói so với sent_log", "expect_reconciliation_zero_missing_packets", "missing_count == 0"),
        ]
        return [_missing_table_result(dq_run_id, cfg, suite, zone, tbl, rid, rname, etype, th, uri, ts) for rid, rname, etype, th in specs]

    df = spark.read.format("delta").load(uri)
    missing_cols = [c for c in BRONZE_COLUMNS if c not in df.columns]
    results: List[ExpectationResult] = [
        _make_result(
            dq_run_id,
            cfg,
            suite,
            zone,
            tbl,
            "RAW_01",
            "Kiểm tra đầy đủ 8 cột chuẩn Bronze",
            "expect_table_columns_to_match_set",
            passed=(len(missing_cols) == 0),
            observed_value=f"present={len(df.columns)}, missing={missing_cols}",
            threshold_desc="Đủ 8 cột BRONZE_COLUMNS",
            failed_count=len(missing_cols),
            total_count=len(BRONZE_COLUMNS),
            details={"missing_columns": missing_cols, "actual_columns": list(df.columns)},
            now_utc=ts,
        )
    ]

    if missing_cols:
        for rid, rname, etype, th in [
            ("RAW_02", "Bảng raw.telemetry có dữ liệu", "expect_table_row_count_to_be_between", ">= 1 bản ghi"),
            ("RAW_03", "Không NULL 6 cột metadata bắt buộc", "expect_column_values_to_not_be_null", "0 giá trị NULL"),
            ("RAW_04", "Duy nhất khóa tự nhiên Kafka", "expect_compound_columns_to_be_unique", "0 bản ghi trùng khóa"),
            ("RAW_05", "Tỉ lệ payload phân tích được JSON", "expect_column_json_parseable_rate_to_be_between", f">= {cfg.raw_min_json_parseable_pct}%"),
            ("RAW_06", "Đối soát không mất gói so với sent_log", "expect_reconciliation_zero_missing_packets", "missing_count == 0"),
        ]:
            results.append(
                _make_result(
                    dq_run_id, cfg, suite, zone, tbl, rid, rname, etype,
                    passed=False, observed_value="SCHEMA_MISMATCH", threshold_desc=th,
                    failed_count=1, total_count=0, details={"missing_columns": missing_cols}, now_utc=ts,
                )
            )
        return results

    null_any = reduce(or_, [F.col(c).isNull() for c in REQUIRED_METADATA_COLUMNS])
    parsed_pid = F.get_json_object(F.col("payload_raw"), "$.packet_id")
    agg_row = df.agg(
        F.count("*").alias("total"),
        F.sum(F.when(null_any, 1).otherwise(0)).alias("null_meta_rows"),
        F.sum(F.when(parsed_pid.isNotNull() & (F.trim(parsed_pid) != ""), 1).otherwise(0)).alias("json_ok"),
        *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}") for c in REQUIRED_METADATA_COLUMNS],
    ).collect()[0]

    total = int(agg_row["total"] or 0)
    null_meta_rows = int(agg_row["null_meta_rows"] or 0)
    json_ok = int(agg_row["json_ok"] or 0)
    distinct_within_day = int(
        df.select("ingest_date", "source_stream", "source_partition", "source_offset").distinct().count()
    )
    distinct_global = int(df.select("source_stream", "source_partition", "source_offset").distinct().count())
    dup_within_day = max(0, total - distinct_within_day)
    cross_date_offset_reuse = max(0, distinct_within_day - distinct_global)
    parse_rate = round((json_ok / total) * 100.0, 2) if total > 0 else 0.0
    null_breakdown = {c: int(agg_row[f"null_{c}"] or 0) for c in REQUIRED_METADATA_COLUMNS}

    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "RAW_02", "Bảng raw.telemetry có dữ liệu", "expect_table_row_count_to_be_between",
            passed=(total >= 1), observed_value=total, threshold_desc=">= 1 bản ghi",
            failed_count=0 if total >= 1 else 1, total_count=total, now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "RAW_03", "Không NULL 6 cột metadata bắt buộc", "expect_column_values_to_not_be_null",
            passed=(null_meta_rows == 0), observed_value=null_meta_rows, threshold_desc="0 dòng có NULL metadata",
            failed_count=null_meta_rows, total_count=total, details=null_breakdown, now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "RAW_04", "Duy nhất khóa tự nhiên theo ngày (ingest_date, stream, partition, offset)", "expect_compound_columns_to_be_unique",
            passed=(dup_within_day == 0), observed_value=dup_within_day,
            threshold_desc="0 bản ghi trùng khóa tự nhiên trong cùng ingest_date",
            failed_count=dup_within_day, total_count=total,
            details={
                "distinct_within_day": distinct_within_day,
                "distinct_global": distinct_global,
                "cross_date_offset_reuse": cross_date_offset_reuse,
            },
            now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "RAW_05", "Tỉ lệ payload phân tích được JSON có packet_id", "expect_column_json_parseable_rate_to_be_between",
            passed=(total > 0 and parse_rate >= cfg.raw_min_json_parseable_pct),
            observed_value=f"{parse_rate}%",
            threshold_desc=f">= {cfg.raw_min_json_parseable_pct}%",
            failed_count=max(0, total - json_ok), total_count=total,
            details={"json_ok_rows": json_ok, "json_bad_rows": max(0, total - json_ok)}, now_utc=ts,
        )
    )

    resolved_log = _find_latest_sent_log(cfg, sent_log_path)
    if resolved_log and os.path.exists(resolved_log):
        rec = reconcile_bronze_table(spark, resolved_log, table_path=cfg.bronze_path)
        rec_ok = (rec["missing_count"] == 0) and (rec["diff_transmissions"] >= 0)
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, tbl,
                "RAW_06", "Đối soát không mất gói so với sent_log", "expect_reconciliation_zero_missing_packets",
                passed=rec_ok,
                observed_value=f"missing={rec['missing_count']}, diff_tx={rec['diff_transmissions']}",
                threshold_desc="missing_count == 0 và diff_transmissions >= 0",
                failed_count=int(rec["missing_count"]),
                total_count=int(rec["sent_unique_packets"]),
                details={
                    "sent_log": resolved_log,
                    "sent_unique_packets": rec["sent_unique_packets"],
                    "bronze_unique_packets_for_run": rec["bronze_unique_packets_for_run"],
                    "sent_transmissions": rec["sent_transmissions"],
                    "bronze_rows_for_run": rec["bronze_rows_for_run"],
                },
                now_utc=ts,
            )
        )
    else:
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, tbl,
                "RAW_06", "Đối soát không mất gói so với sent_log", "expect_reconciliation_zero_missing_packets",
                passed=(sent_log_path is None),
                observed_value="SKIPPED (no sent_log)" if sent_log_path is None else f"MISSING_FILE ({sent_log_path})",
                threshold_desc="missing_count == 0",
                failed_count=0 if sent_log_path is None else 1,
                total_count=0,
                details={"skipped": sent_log_path is None, "sent_log_path": sent_log_path},
                now_utc=ts,
            )
        )
    return results


def evaluate_reference_suite(
    spark,
    cfg: DQConfig,
    dq_run_id: str,
    now_utc: Optional[datetime] = None,
) -> List[ExpectationResult]:
    """Bộ 2 (reference_suite): Kiểm tra tính toàn vẹn 5 bảng vùng Reference."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    ts = now_utc or datetime.now(timezone.utc)
    suite, zone = "reference_suite", "Reference"
    results: List[ExpectationResult] = []

    lat_lo, lat_hi = cfg.hanoi_lat_bounds
    lon_lo, lon_hi = cfg.hanoi_lon_bounds

    # REF_01: ref.dim_station
    st_uri = resolve_storage_path(cfg.dim_station_path)
    if not DeltaTable.isDeltaTable(spark, st_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "ref.dim_station", "REF_01", "Toàn vẹn ref.dim_station (>= 5 trạm, tọa độ Hà Nội)", "expect_table_row_count_to_be_between", ">= 5 trạm hiện hành, 0 lỗi tọa độ/NULL", st_uri, ts))
    else:
        st_df = spark.read.format("delta").load(st_uri)
        bad_st = (
            F.col("station_key").isNull()
            | F.col("station_id").isNull()
            | F.col("district_key").isNull()
            | F.col("lat").isNull()
            | F.col("lon").isNull()
            | (F.col("lat") < F.lit(lat_lo))
            | (F.col("lat") > F.lit(lat_hi))
            | (F.col("lon") < F.lit(lon_lo))
            | (F.col("lon") > F.lit(lon_hi))
        )
        r = st_df.agg(
            F.count("*").alias("total"),
            F.sum(F.when(F.col("is_current") == F.lit(True), 1).otherwise(0)).alias("active_cnt"),
            F.countDistinct("station_key").alias("dist_keys"),
            F.sum(F.when(bad_st, 1).otherwise(0)).alias("bad_rows"),
        ).collect()[0]
        tot, active, dk, bad = int(r["total"] or 0), int(r["active_cnt"] or 0), int(r["dist_keys"] or 0), int(r["bad_rows"] or 0)
        dups = max(0, tot - dk)
        ok = active >= 5 and dups == 0 and bad == 0
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "ref.dim_station",
                "REF_01", "Toàn vẹn ref.dim_station (>= 5 trạm, tọa độ Hà Nội)", "expect_table_row_count_to_be_between",
                passed=ok, observed_value=f"active={active}, dups={dups}, bad={bad}",
                threshold_desc="active >= 5, dups == 0, tọa độ trong khung Hà Nội",
                failed_count=dups + bad + (0 if active >= 5 else 1), total_count=tot,
                details={"active_stations": active, "duplicate_keys": dups, "invalid_rows": bad}, now_utc=ts,
            )
        )

    # REF_02: ref.dim_district
    di_uri = resolve_storage_path(cfg.dim_district_path)
    if not DeltaTable.isDeltaTable(spark, di_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "ref.dim_district", "REF_02", "Toàn vẹn ref.dim_district (>= 5 quận)", "expect_table_row_count_to_be_between", ">= 5 quận, 0 trùng/NULL", di_uri, ts))
    else:
        di_df = spark.read.format("delta").load(di_uri)
        bad_di = F.col("district_key").isNull() | F.col("district_code").isNull() | F.col("district_name").isNull()
        r = di_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("district_key").alias("dist_keys"),
            F.sum(F.when(bad_di, 1).otherwise(0)).alias("bad_rows"),
        ).collect()[0]
        tot, dk, bad = int(r["total"] or 0), int(r["dist_keys"] or 0), int(r["bad_rows"] or 0)
        dups = max(0, tot - dk)
        ok = tot >= 5 and dups == 0 and bad == 0
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "ref.dim_district",
                "REF_02", "Toàn vẹn ref.dim_district (>= 5 quận)", "expect_table_row_count_to_be_between",
                passed=ok, observed_value=f"rows={tot}, dups={dups}, bad={bad}",
                threshold_desc=">= 5 quận, dups == 0, 0 NULL",
                failed_count=dups + bad + (0 if tot >= 5 else 1), total_count=tot, now_utc=ts,
            )
        )

    # REF_03: ref.dim_time
    ti_uri = resolve_storage_path(cfg.dim_time_path)
    if not DeltaTable.isDeltaTable(spark, ti_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "ref.dim_time", "REF_03", "Đủ 24 khung giờ ref.dim_time (01:00..00:00)", "expect_table_row_count_to_equal", "== 24 khung giờ hợp lệ", ti_uri, ts))
    else:
        ti_df = spark.read.format("delta").load(ti_uri)
        bad_ti = F.col("time_key").isNull() | F.col("hour_label").isNull() | (F.col("time_key") < 1) | (F.col("time_key") > 24)
        r = ti_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("time_key").alias("dist_keys"),
            F.sum(F.when(bad_ti, 1).otherwise(0)).alias("bad_rows"),
        ).collect()[0]
        tot, dk, bad = int(r["total"] or 0), int(r["dist_keys"] or 0), int(r["bad_rows"] or 0)
        ok = tot == 24 and dk == 24 and bad == 0
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "ref.dim_time",
                "REF_03", "Đủ 24 khung giờ ref.dim_time (01:00..00:00)", "expect_table_row_count_to_equal",
                passed=ok, observed_value=f"rows={tot}, distinct={dk}, bad={bad}",
                threshold_desc="Đúng 24 dòng và 24 time_key duy nhất (1..24)",
                failed_count=abs(24 - dk) + bad, total_count=tot, now_utc=ts,
            )
        )

    # REF_04: ref.dim_date
    da_uri = resolve_storage_path(cfg.dim_date_path)
    if not DeltaTable.isDeltaTable(spark, da_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "ref.dim_date", "REF_04", "Độ phủ bảng ngày ref.dim_date (>= 365 ngày)", "expect_table_row_count_to_be_between", ">= 365 ngày, 0 trùng/NULL", da_uri, ts))
    else:
        da_df = spark.read.format("delta").load(da_uri)
        bad_da = F.col("date_key").isNull() | F.col("full_date").isNull() | F.col("season").isNull()
        r = da_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("date_key").alias("dist_keys"),
            F.sum(F.when(bad_da, 1).otherwise(0)).alias("bad_rows"),
        ).collect()[0]
        tot, dk, bad = int(r["total"] or 0), int(r["dist_keys"] or 0), int(r["bad_rows"] or 0)
        dups = max(0, tot - dk)
        ok = tot >= 365 and dups == 0 and bad == 0
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "ref.dim_date",
                "REF_04", "Độ phủ bảng ngày ref.dim_date (>= 365 ngày)", "expect_table_row_count_to_be_between",
                passed=ok, observed_value=f"rows={tot}, dups={dups}, bad={bad}",
                threshold_desc=">= 365 ngày, dups == 0, 0 NULL",
                failed_count=dups + bad + (0 if tot >= 365 else 1), total_count=tot, now_utc=ts,
            )
        )

    # REF_05: ref.dim_aqi_breakpoint
    bp_uri = resolve_storage_path(cfg.dim_aqi_breakpoint_path)
    if not DeltaTable.isDeltaTable(spark, bp_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "ref.dim_aqi_breakpoint", "REF_05", "Đủ 56 ngưỡng chuẩn VN_AQI QĐ 1459/QĐ-TCMT", "expect_table_row_count_to_equal", "== 56 dòng (7 chuỗi x 8 mức)", bp_uri, ts))
    else:
        bp_df = spark.read.format("delta").load(bp_uri)
        bad_bp = (
            F.col("aqi_standard_key").isNull()
            | F.col("pollutant").isNull()
            | F.col("avg_period").isNull()
            | F.col("level_index").isNull()
            | F.col("i_value").isNull()
        )
        r = bp_df.agg(
            F.count("*").alias("total"),
            F.sum(F.when(bad_bp, 1).otherwise(0)).alias("bad_rows"),
        ).collect()[0]
        tot, bad = int(r["total"] or 0), int(r["bad_rows"] or 0)
        ok = tot == 56 and bad == 0
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "ref.dim_aqi_breakpoint",
                "REF_05", "Đủ 56 ngưỡng chuẩn VN_AQI QĐ 1459/QĐ-TCMT", "expect_table_row_count_to_equal",
                passed=ok, observed_value=f"rows={tot}, bad={bad}",
                threshold_desc="Đúng 56 dòng chuẩn VN_AQI và 0 NULL khóa",
                failed_count=abs(56 - tot) + bad, total_count=tot, now_utc=ts,
            )
        )

    return results


def evaluate_cleansed_suite(
    spark,
    cfg: DQConfig,
    dq_run_id: str,
    now_utc: Optional[datetime] = None,
) -> List[ExpectationResult]:
    """Bộ 3 (cleansed_suite): Kiểm tra toàn vẹn Silver & Quarantine theo Q1 - Q8."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from silver.reference import get_active_station_ids

    ts = now_utc or datetime.now(timezone.utc)
    suite, zone, tbl = "cleansed_suite", "Cleansed", "cleansed.telemetry"
    cleansed_uri = resolve_storage_path(cfg.cleansed_path)

    if not DeltaTable.isDeltaTable(spark, cleansed_uri):
        specs = [
            ("CLN_01", "Kiểm tra schema chuẩn Silver", "expect_table_columns_to_match_set", "Đủ cột CLEANSED_COLUMNS"),
            ("CLN_02", "Không NULL các cột khóa Silver", "expect_column_values_to_not_be_null", "0 giá trị NULL"),
            ("CLN_03", "Duy nhất khóa nghiệp vụ (station_id, event_time)", "expect_compound_columns_to_be_unique", "0 bản ghi trùng khóa"),
            ("CLN_04", "100% station_id thuộc dim_station (Q3)", "expect_column_values_to_be_in_set", "0 trạm lạ"),
            ("CLN_05", "quality_flag hợp lệ (OK/INVALID_PARTIAL/SUSPECT)", "expect_column_values_to_be_in_set", "0 cờ không hợp lệ"),
            ("CLN_06", "Không rò rỉ giá trị đo ngoài miền vật lý (Q5)", "expect_column_values_to_be_between", "0 giá trị ngoài miền"),
            ("CLN_07", "Tỉ lệ dữ liệu sạch đủ chuẩn tính VN_AQI", "expect_quality_ok_ratio_to_be_between", f"eligible >= {cfg.cleansed_min_aqi_eligible_pct}%"),
            ("CLN_08", "Toàn vẹn truy vết bảng Quarantine (rejected & late)", "expect_quarantine_traceability_valid", "0 lỗi truy vết"),
        ]
        return [_missing_table_result(dq_run_id, cfg, suite, zone, tbl, rid, rname, etype, th, cleansed_uri, ts) for rid, rname, etype, th in specs]

    s_cfg = load_silver_config(cfg.silver_config_path) if os.path.exists(cfg.silver_config_path) else load_silver_config(None)
    df = spark.read.format("delta").load(cleansed_uri)
    missing_cols = [c for c in CLEANSED_COLUMNS if c not in df.columns]
    results: List[ExpectationResult] = [
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_01", "Kiểm tra schema chuẩn Silver", "expect_table_columns_to_match_set",
            passed=(len(missing_cols) == 0),
            observed_value=f"present={len(df.columns)}, missing={missing_cols}",
            threshold_desc="Đủ cột CLEANSED_COLUMNS",
            failed_count=len(missing_cols), total_count=len(CLEANSED_COLUMNS),
            details={"missing_columns": missing_cols}, now_utc=ts,
        )
    ]

    if missing_cols:
        return results

    dim_uri = resolve_storage_path(cfg.dim_station_path)
    valid_stations = sorted(get_active_station_ids(spark, cfg.dim_station_path)) if DeltaTable.isDeltaTable(spark, dim_uri) else []

    req_cols = ("packet_id", "station_id", "event_time", "ingest_time", "quality_flag")
    null_key_cond = reduce(or_, [F.col(c).isNull() for c in req_cols])
    unknown_st_cond = (~F.col("station_id").isin(valid_stations)) if valid_stations else F.lit(True)
    bad_flag_cond = ~F.col("quality_flag").isin(list(VALID_QUALITY_FLAGS))

    leak_checks = [
        F.col(col_name).isNotNull() & ((F.col(col_name) < F.lit(float(lo))) | (F.col(col_name) > F.lit(float(hi))))
        for col_name, (lo, hi) in s_cfg.physical_bounds.items()
        if col_name in MEASUREMENT_COLUMNS
    ]
    leak_cond = reduce(or_, leak_checks) if leak_checks else F.lit(False)

    agg_row = df.agg(
        F.count("*").alias("total"),
        F.sum(F.when(null_key_cond, 1).otherwise(0)).alias("null_keys"),
        F.sum(F.when(unknown_st_cond, 1).otherwise(0)).alias("unknown_stations"),
        F.sum(F.when(bad_flag_cond, 1).otherwise(0)).alias("bad_flags"),
        F.sum(F.when(leak_cond, 1).otherwise(0)).alias("q5_leaks"),
        F.sum(F.when(F.col("quality_flag") == "OK", 1).otherwise(0)).alias("ok_rows"),
        F.sum(F.when(F.col("quality_flag") == "INVALID_PARTIAL", 1).otherwise(0)).alias("invalid_partial_rows"),
        F.sum(F.when(F.col("quality_flag") == "SUSPECT", 1).otherwise(0)).alias("suspect_rows"),
        *[F.sum(F.when(F.array_contains(F.col("rules_failed"), code), 1).otherwise(0)).alias(f"cnt_{code}") for code in ("Q4", "Q5", "Q6", "Q7", "Q8")],
    ).collect()[0]

    total = int(agg_row["total"] or 0)
    distinct_keys = int(df.select("station_id", "event_time").distinct().count())
    dup_keys = max(0, total - distinct_keys)
    null_keys = int(agg_row["null_keys"] or 0)
    unknown_stations = int(agg_row["unknown_stations"] or 0)
    bad_flags = int(agg_row["bad_flags"] or 0)
    q5_leaks = int(agg_row["q5_leaks"] or 0)
    ok_rows = int(agg_row["ok_rows"] or 0)
    invalid_partial_rows = int(agg_row["invalid_partial_rows"] or 0)
    suspect_rows = int(agg_row["suspect_rows"] or 0)
    eligible_rows = ok_rows + invalid_partial_rows

    ok_pct = round((ok_rows / total) * 100.0, 2) if total > 0 else 0.0
    eligible_pct = round((eligible_rows / total) * 100.0, 2) if total > 0 else 0.0
    rule_breakdown = {code: int(agg_row[f"cnt_{code}"] or 0) for code in ("Q4", "Q5", "Q6", "Q7", "Q8")}

    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_02", "Không NULL các cột khóa Silver", "expect_column_values_to_not_be_null",
            passed=(null_keys == 0), observed_value=null_keys, threshold_desc="0 dòng NULL khóa",
            failed_count=null_keys, total_count=total, now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_03", "Duy nhất khóa nghiệp vụ (station_id, event_time)", "expect_compound_columns_to_be_unique",
            passed=(total > 0 and dup_keys == 0), observed_value=f"total={total}, dups={dup_keys}",
            threshold_desc="total > 0 và 0 bản ghi trùng khóa",
            failed_count=dup_keys + (0 if total > 0 else 1), total_count=total,
            details={"distinct_business_keys": distinct_keys}, now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_04", "100% station_id thuộc dim_station đang hiệu lực (Q3)", "expect_column_values_to_be_in_set",
            passed=(unknown_stations == 0), observed_value=unknown_stations,
            threshold_desc="0 mã trạm lạ trong Cleansed",
            failed_count=unknown_stations, total_count=total, details={"valid_stations": valid_stations}, now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_05", "quality_flag thuộc tập chuẩn (OK/INVALID_PARTIAL/SUSPECT)", "expect_column_values_to_be_in_set",
            passed=(bad_flags == 0), observed_value=bad_flags, threshold_desc="0 cờ chất lượng sai",
            failed_count=bad_flags, total_count=total,
            details={"OK": ok_rows, "INVALID_PARTIAL": invalid_partial_rows, "SUSPECT": suspect_rows}, now_utc=ts,
        )
    )
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_06", "Không rò rỉ giá trị đo ngoài miền vật lý (Q5)", "expect_column_values_to_be_between",
            passed=(q5_leaks == 0), observed_value=q5_leaks, threshold_desc="0 giá trị đo ngoài physical_bounds",
            failed_count=q5_leaks, total_count=total, now_utc=ts,
        )
    )

    # Đọc Quarantine để bổ sung thống kê và đánh giá CLN_08
    rej_uri = resolve_storage_path(cfg.rejected_path)
    late_uri = resolve_storage_path(cfg.late_path)
    rej_total, rej_bad, late_total, late_bad = 0, 0, 0, 0
    if DeltaTable.isDeltaTable(spark, rej_uri):
        rej_df = spark.read.format("delta").load(rej_uri)
        bad_rej_cond = (~F.col("rule_code").isin(list(VALID_REJECTED_RULES))) | F.col("payload_raw").isNull() | F.col("reason").isNull()
        rr = rej_df.agg(F.count("*").alias("tot"), F.sum(F.when(bad_rej_cond, 1).otherwise(0)).alias("bad")).collect()[0]
        rej_total, rej_bad = int(rr["tot"] or 0), int(rr["bad"] or 0)
        for grp in rej_df.groupBy("rule_code").count().collect():
            rule_breakdown[str(grp["rule_code"])] = int(grp["count"])

    if DeltaTable.isDeltaTable(spark, late_uri):
        late_df = spark.read.format("delta").load(late_uri)
        bad_late_cond = F.col("packet_id").isNull() | F.col("station_id").isNull() | F.col("event_time").isNull() | F.col("lateness_seconds").isNull() | (F.col("lateness_seconds") <= F.lit(0))
        lr = late_df.agg(F.count("*").alias("tot"), F.sum(F.when(bad_late_cond, 1).otherwise(0)).alias("bad")).collect()[0]
        late_total, late_bad = int(lr["tot"] or 0), int(lr["bad"] or 0)

    cln7_ok = total > 0 and eligible_pct >= cfg.cleansed_min_aqi_eligible_pct and ok_pct >= cfg.cleansed_min_ok_pct
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, tbl,
            "CLN_07", "Tỉ lệ dữ liệu sạch đủ chuẩn tính VN_AQI", "expect_quality_ok_ratio_to_be_between",
            passed=cln7_ok,
            observed_value=f"eligible={eligible_pct}%, ok={ok_pct}%",
            threshold_desc=f"eligible >= {cfg.cleansed_min_aqi_eligible_pct}% và ok >= {cfg.cleansed_min_ok_pct}%",
            failed_count=suspect_rows, total_count=total,
            details={
                "ok_pct": ok_pct,
                "aqi_eligible_pct": eligible_pct,
                "rules_q1_q8": rule_breakdown,
                "rejected_total": rej_total,
                "late_total": late_total,
            },
            now_utc=ts,
        )
    )

    q_bad = rej_bad + late_bad
    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, "quarantine.*",
            "CLN_08", "Toàn vẹn truy vết bảng Quarantine (rejected & late)", "expect_quarantine_traceability_valid",
            passed=(q_bad == 0),
            observed_value=f"rejected={rej_total} (err={rej_bad}), late={late_total} (err={late_bad})",
            threshold_desc="0 bản ghi Quarantine thiếu khóa truy vết hoặc sai mã Q1 - Q3",
            failed_count=q_bad, total_count=rej_total + late_total,
            details={"rejected_total": rej_total, "rejected_errors": rej_bad, "late_total": late_total, "late_errors": late_bad},
            now_utc=ts,
        )
    )
    return results


def evaluate_curated_suite(
    spark,
    cfg: DQConfig,
    dq_run_id: str,
    now_utc: Optional[datetime] = None,
) -> List[ExpectationResult]:
    """Bộ 4 (curated_suite): Kiểm tra duy nhất khóa, toàn vẹn tham chiếu và nhất quán VN_AQI tầng Gold."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    ts = now_utc or datetime.now(timezone.utc)
    suite, zone = "curated_suite", "Curated"
    results: List[ExpectationResult] = []

    fh_uri = resolve_storage_path(cfg.fact_hourly_path)
    dh_uri = resolve_storage_path(cfg.agg_district_hourly_path)
    fd_uri = resolve_storage_path(cfg.fact_daily_path)
    dd_uri = resolve_storage_path(cfg.agg_district_daily_path)
    st_uri = resolve_storage_path(cfg.dim_station_path)
    di_uri = resolve_storage_path(cfg.dim_district_path)

    # CUR_01..CUR_04: curated.fact_aq_hourly
    fh_df = None
    if not DeltaTable.isDeltaTable(spark, fh_uri):
        for rid, rname, etype, th in [
            ("CUR_01", "Duy nhất khóa fact_aq_hourly", "expect_compound_columns_to_be_unique", "total >= 1 và 0 trùng khóa"),
            ("CUR_02", "Nhất quán công thức VN_AQI giờ (QĐ 1459)", "expect_custom_vn_aqi_hourly_consistency", "0 lỗi nhất quán VN_AQI giờ"),
            ("CUR_03", "Hợp lệ completeness_flag và sample_count >= 0", "expect_column_values_to_be_in_set", "0 dòng sai cờ đầy đủ"),
            ("CUR_04", "Tỉ lệ cửa sổ giờ tính được VN_AQI hợp lệ", "expect_completeness_rate_to_be_between", f">= {cfg.curated_hourly_min_valid_aqi_pct}%"),
        ]:
            results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "curated.fact_aq_hourly", rid, rname, etype, th, fh_uri, ts))
    else:
        fh_df = spark.read.format("delta").load(fh_uri)
        bad_comp = (~F.col("completeness_flag").isin(list(VALID_COMPLETENESS_FLAGS))) | F.col("completeness_flag").isNull() | (F.col("sample_count") < F.lit(0)) | F.col("sample_count").isNull()
        r = fh_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("hour_key", "station_key", "aqi_standard_key").alias("dist_k"),
            F.sum(F.when(_hourly_consistency_error_cond(), 1).otherwise(0)).alias("aqi_errs"),
            F.sum(F.when(bad_comp, 1).otherwise(0)).alias("comp_errs"),
            F.sum(F.when(F.col("aqi_hour").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
        ).collect()[0]
        tot, dk, aqi_err, comp_err, valid_aqi = int(r["total"] or 0), int(r["dist_k"] or 0), int(r["aqi_errs"] or 0), int(r["comp_errs"] or 0), int(r["valid_aqi"] or 0)
        dups = max(0, tot - dk)
        valid_pct = round((valid_aqi / tot) * 100.0, 2) if tot > 0 else 0.0
        comp_dist = {str(x["completeness_flag"]): int(x["count"]) for x in fh_df.groupBy("completeness_flag").count().collect()}

        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.fact_aq_hourly",
                "CUR_01", "Duy nhất khóa (hour_key, station_key, aqi_standard_key)", "expect_compound_columns_to_be_unique",
                passed=(tot > 0 and dups == 0), observed_value=f"total={tot}, dups={dups}",
                threshold_desc="total >= 1 và 0 trùng khóa", failed_count=dups + (0 if tot > 0 else 1), total_count=tot, now_utc=ts,
            )
        )
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.fact_aq_hourly",
                "CUR_02", "Nhất quán VN_AQI giờ (max sub-AQI, bắt buộc có bụi, màu QĐ 1459)", "expect_custom_vn_aqi_hourly_consistency",
                passed=(aqi_err == 0), observed_value=aqi_err, threshold_desc="0 lỗi nhất quán VN_AQI giờ",
                failed_count=aqi_err, total_count=tot, details={"valid_aqi_rows": valid_aqi}, now_utc=ts,
            )
        )
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.fact_aq_hourly",
                "CUR_03", "Hợp lệ completeness_flag và sample_count >= 0", "expect_column_values_to_be_in_set",
                passed=(comp_err == 0), observed_value=comp_err, threshold_desc="0 dòng sai completeness_flag hoặc sample_count < 0",
                failed_count=comp_err, total_count=tot, details=comp_dist, now_utc=ts,
            )
        )
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.fact_aq_hourly",
                "CUR_04", "Tỉ lệ cửa sổ giờ có VN_AQI hợp lệ", "expect_completeness_rate_to_be_between",
                passed=(tot > 0 and valid_pct >= cfg.curated_hourly_min_valid_aqi_pct),
                observed_value=f"{valid_pct}%", threshold_desc=f">= {cfg.curated_hourly_min_valid_aqi_pct}%",
                failed_count=max(0, tot - valid_aqi), total_count=tot, details={"completeness_counts": comp_dist}, now_utc=ts,
            )
        )

    # CUR_05: curated.agg_district_hourly
    dh_df = None
    if not DeltaTable.isDeltaTable(spark, dh_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "curated.agg_district_hourly", "CUR_05", "Duy nhất khóa và nhất quán VN_AQI agg_district_hourly", "expect_compound_columns_to_be_unique", "total >= 1, 0 trùng khóa, 0 lỗi VN_AQI", dh_uri, ts))
    else:
        dh_df = spark.read.format("delta").load(dh_uri)
        r = dh_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("hour_key", "district_key", "aqi_standard_key").alias("dist_k"),
            F.sum(F.when(_hourly_consistency_error_cond(), 1).otherwise(0)).alias("aqi_errs"),
        ).collect()[0]
        tot, dk, aqi_err = int(r["total"] or 0), int(r["dist_k"] or 0), int(r["aqi_errs"] or 0)
        dups = max(0, tot - dk)
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.agg_district_hourly",
                "CUR_05", "Duy nhất khóa và nhất quán VN_AQI agg_district_hourly", "expect_compound_columns_to_be_unique",
                passed=(tot > 0 and dups == 0 and aqi_err == 0),
                observed_value=f"total={tot}, dups={dups}, aqi_errs={aqi_err}",
                threshold_desc="total >= 1, 0 trùng khóa và 0 lỗi VN_AQI",
                failed_count=dups + aqi_err + (0 if tot > 0 else 1), total_count=tot, now_utc=ts,
            )
        )

    # CUR_06..CUR_07: curated.fact_aq_daily
    fd_df = None
    if not DeltaTable.isDeltaTable(spark, fd_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "curated.fact_aq_daily", "CUR_06", "Duy nhất khóa fact_aq_daily", "expect_compound_columns_to_be_unique", "0 trùng khóa (date_key, station_key, aqi_standard_key)", fd_uri, ts))
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "curated.fact_aq_daily", "CUR_07", "Nhất quán VN_AQI ngày và quy tắc O3 8h > 400", "expect_custom_vn_aqi_daily_consistency", "0 lỗi nhất quán VN_AQI ngày", fd_uri, ts))
    else:
        fd_df = spark.read.format("delta").load(fd_uri)
        r = fd_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("date_key", "station_key", "aqi_standard_key").alias("dist_k"),
            F.sum(F.when(_daily_consistency_error_cond(), 1).otherwise(0)).alias("aqi_errs"),
            F.sum(F.when(F.col("aqi_day").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
        ).collect()[0]
        tot, dk, aqi_err, valid_aqi = int(r["total"] or 0), int(r["dist_k"] or 0), int(r["aqi_errs"] or 0), int(r["valid_aqi"] or 0)
        dups = max(0, tot - dk)
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.fact_aq_daily",
                "CUR_06", "Duy nhất khóa (date_key, station_key, aqi_standard_key)", "expect_compound_columns_to_be_unique",
                passed=(tot > 0 and dups == 0), observed_value=f"total={tot}, dups={dups}",
                threshold_desc="total >= 1 và 0 trùng khóa ngày",
                failed_count=dups + (0 if tot > 0 else 1), total_count=tot, now_utc=ts,
            )
        )
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.fact_aq_daily",
                "CUR_07", "Nhất quán VN_AQI ngày (bụi 24h, O3 8h > 400 => NULL, màu QĐ 1459)", "expect_custom_vn_aqi_daily_consistency",
                passed=(aqi_err == 0), observed_value=aqi_err, threshold_desc="0 lỗi nhất quán VN_AQI ngày",
                failed_count=aqi_err, total_count=tot, details={"valid_aqi_rows": valid_aqi}, now_utc=ts,
            )
        )

    # CUR_08: curated.agg_district_daily
    dd_df = None
    if not DeltaTable.isDeltaTable(spark, dd_uri):
        results.append(_missing_table_result(dq_run_id, cfg, suite, zone, "curated.agg_district_daily", "CUR_08", "Duy nhất khóa và nhất quán VN_AQI agg_district_daily", "expect_compound_columns_to_be_unique", "0 trùng khóa, 0 lỗi VN_AQI ngày quận", dd_uri, ts))
    else:
        dd_df = spark.read.format("delta").load(dd_uri)
        r = dd_df.agg(
            F.count("*").alias("total"),
            F.countDistinct("date_key", "district_key", "aqi_standard_key").alias("dist_k"),
            F.sum(F.when(_daily_consistency_error_cond(), 1).otherwise(0)).alias("aqi_errs"),
        ).collect()[0]
        tot, dk, aqi_err = int(r["total"] or 0), int(r["dist_k"] or 0), int(r["aqi_errs"] or 0)
        dups = max(0, tot - dk)
        results.append(
            _make_result(
                dq_run_id, cfg, suite, zone, "curated.agg_district_daily",
                "CUR_08", "Duy nhất khóa và nhất quán VN_AQI agg_district_daily", "expect_compound_columns_to_be_unique",
                passed=(tot > 0 and dups == 0 and aqi_err == 0),
                observed_value=f"total={tot}, dups={dups}, aqi_errs={aqi_err}",
                threshold_desc="total >= 1, 0 trùng khóa và 0 lỗi VN_AQI",
                failed_count=dups + aqi_err + (0 if tot > 0 else 1), total_count=tot, now_utc=ts,
            )
        )

    # CUR_09: Toàn vẹn tham chiếu khóa ngoại (station_key, district_key)
    orphan_total = 0
    checked_total = 0
    orphan_details: Dict[str, int] = {}
    if DeltaTable.isDeltaTable(spark, st_uri) and DeltaTable.isDeltaTable(spark, di_uri):
        valid_sk = [int(r["station_key"]) for r in spark.read.format("delta").load(st_uri).select("station_key").distinct().collect()]
        valid_dk = [int(r["district_key"]) for r in spark.read.format("delta").load(di_uri).select("district_key").distinct().collect()]

        for name, sub_df, fk_col, valid_vals in [
            ("fact_aq_hourly", fh_df, "station_key", valid_sk),
            ("fact_aq_daily", fd_df, "station_key", valid_sk),
            ("agg_district_hourly", dh_df, "district_key", valid_dk),
            ("agg_district_daily", dd_df, "district_key", valid_dk),
        ]:
            if sub_df is None:
                continue
            row = sub_df.agg(
                F.count("*").alias("tot"),
                F.sum(F.when(~F.col(fk_col).isin(valid_vals) | F.col(fk_col).isNull(), 1).otherwise(0)).alias("orph"),
            ).collect()[0]
            checked_total += int(row["tot"] or 0)
            orph = int(row["orph"] or 0)
            orphan_details[name] = orph
            orphan_total += orph

        ref_ri_ok = orphan_total == 0 and checked_total > 0
    else:
        ref_ri_ok = False
        orphan_total = 1
        orphan_details["missing_reference"] = 1

    results.append(
        _make_result(
            dq_run_id, cfg, suite, zone, "curated.*",
            "CUR_09", "Toàn vẹn tham chiếu station_key và district_key với vùng Reference", "expect_referential_integrity",
            passed=ref_ri_ok, observed_value=orphan_total, threshold_desc="0 khóa ngoại mồ côi",
            failed_count=orphan_total, total_count=checked_total, details=orphan_details, now_utc=ts,
        )
    )
    return results


__all__ = [
    "ExpectationResult",
    "VALID_AQI_COLORS",
    "VALID_COMPLETENESS_FLAGS",
    "evaluate_cleansed_suite",
    "evaluate_curated_suite",
    "evaluate_raw_suite",
    "evaluate_reference_suite",
]
