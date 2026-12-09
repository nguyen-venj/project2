"""Kiểm chứng chất lượng và tính nhất quán của tầng Gold (Reference, Curated, Ops)."""
from __future__ import annotations

from typing import Dict

from .config import GoldConfig, resolve_storage_path


def evaluate_gold_audit(
    ref_counts: Dict[str, int],
    hourly_total: int,
    hourly_distinct_keys: int,
    hourly_aqi_errors: int,
    hourly_valid_aqi: int,
    hourly_completeness_counts: Dict[str, int],
    hourly_trend_counts: Dict[str, int],
    district_hourly_total: int,
    district_hourly_distinct_keys: int,
    district_hourly_aqi_errors: int,
    daily_total: int,
    daily_distinct_keys: int,
    daily_aqi_errors: int,
    daily_valid_aqi: int,
    district_daily_total: int,
    district_daily_distinct_keys: int,
    district_daily_aqi_errors: int,
    ops_log_rows: int,
) -> dict:
    """Đánh giá đạt/không đạt tầng Gold dựa trên số liệu đã thu thập."""
    hourly_dups = max(0, hourly_total - hourly_distinct_keys)
    dist_h_dups = max(0, district_hourly_total - district_hourly_distinct_keys)
    daily_dups = max(0, daily_total - daily_distinct_keys)
    dist_d_dups = max(0, district_daily_total - district_daily_distinct_keys)

    ref_ok = (
        ref_counts.get("dim_station", 0) >= 5
        and ref_counts.get("dim_district", 0) >= 5
        and ref_counts.get("dim_time", 0) == 24
        and ref_counts.get("dim_date", 0) >= 365
        and ref_counts.get("dim_aqi_breakpoint", 0) == 56
    )

    ok = (
        ref_ok
        and hourly_total > 0
        and hourly_dups == 0
        and hourly_aqi_errors == 0
        and district_hourly_total > 0
        and dist_h_dups == 0
        and district_hourly_aqi_errors == 0
        and daily_dups == 0
        and daily_aqi_errors == 0
        and dist_d_dups == 0
        and district_daily_aqi_errors == 0
        and ops_log_rows > 0
    )

    return {
        "ok": ok,
        "reference_ok": ref_ok,
        "reference_counts": ref_counts,
        "fact_aq_hourly": {
            "total": hourly_total,
            "distinct_keys": hourly_distinct_keys,
            "duplicate_keys": hourly_dups,
            "aqi_consistency_errors": hourly_aqi_errors,
            "valid_aqi_rows": hourly_valid_aqi,
            "completeness_counts": hourly_completeness_counts,
            "trend_counts": hourly_trend_counts,
        },
        "agg_district_hourly": {
            "total": district_hourly_total,
            "distinct_keys": district_hourly_distinct_keys,
            "duplicate_keys": dist_h_dups,
            "aqi_consistency_errors": district_hourly_aqi_errors,
        },
        "fact_aq_daily": {
            "total": daily_total,
            "distinct_keys": daily_distinct_keys,
            "duplicate_keys": daily_dups,
            "aqi_consistency_errors": daily_aqi_errors,
            "valid_aqi_rows": daily_valid_aqi,
        },
        "agg_district_daily": {
            "total": district_daily_total,
            "distinct_keys": district_daily_distinct_keys,
            "duplicate_keys": dist_d_dups,
            "aqi_consistency_errors": district_daily_aqi_errors,
        },
        "ops_pipeline_run_log_rows": ops_log_rows,
    }


def _audit_hourly_table(spark, uri: str, entity_col: str) -> tuple[int, int, int, int, dict, dict]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, uri):
        return 0, 0, 0, 0, {}, {}

    df = spark.read.format("delta").load(uri)
    sub_cols = ["aqi_pm25", "aqi_pm10", "aqi_co", "aqi_no2", "aqi_so2", "aqi_o3"]
    max_sub = F.greatest(*[F.coalesce(F.col(c), F.lit(-1)) for c in sub_cols])
    err_cond = (
        F.col("aqi_hour").isNotNull()
        & (
            (F.col("aqi_hour") != max_sub)
            | (F.col("nowcast_pm25").isNull() & F.col("nowcast_pm10").isNull())
            | F.col("aqi_category").isNull()
            | F.col("aqi_color").isNull()
        )
    )
    stats = df.agg(
        F.count("*").alias("total"),
        F.countDistinct("hour_key", entity_col, "aqi_standard_key").alias("distinct_k"),
        F.sum(F.when(err_cond, 1).otherwise(0)).alias("errs"),
        F.sum(F.when(F.col("aqi_hour").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
    ).collect()[0]

    comp_rows = df.groupBy("completeness_flag").count().collect()
    comp_counts = {str(r["completeness_flag"]): int(r["count"]) for r in comp_rows}

    trend_rows = df.groupBy("aqi_trend").count().collect()
    trend_counts = {str(r["aqi_trend"] or "NULL"): int(r["count"]) for r in trend_rows}

    return (
        int(stats["total"] or 0),
        int(stats["distinct_k"] or 0),
        int(stats["errs"] or 0),
        int(stats["valid_aqi"] or 0),
        comp_counts,
        trend_counts,
    )


def _audit_daily_table(spark, uri: str, entity_col: str) -> tuple[int, int, int, int]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, uri):
        return 0, 0, 0, 0

    df = spark.read.format("delta").load(uri)
    sub_cols = ["aqi_pm25", "aqi_pm10", "aqi_co", "aqi_so2", "aqi_no2", "aqi_o3"]
    max_sub = F.greatest(*[F.coalesce(F.col(c), F.lit(-1)) for c in sub_cols])
    err_cond = (
        (
            F.col("aqi_day").isNotNull()
            & (
                (F.col("aqi_day") != max_sub)
                | (F.col("pm25_24h_avg").isNull() & F.col("pm10_24h_avg").isNull())
                | F.col("aqi_category").isNull()
                | F.col("aqi_color").isNull()
            )
        )
        | ((F.col("o3_8h_max") > F.lit(400.0)) & F.col("aqi_o3_8h").isNotNull())
    )
    stats = df.agg(
        F.count("*").alias("total"),
        F.countDistinct("date_key", entity_col, "aqi_standard_key").alias("distinct_k"),
        F.sum(F.when(err_cond, 1).otherwise(0)).alias("errs"),
        F.sum(F.when(F.col("aqi_day").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
    ).collect()[0]

    return (
        int(stats["total"] or 0),
        int(stats["distinct_k"] or 0),
        int(stats["errs"] or 0),
        int(stats["valid_aqi"] or 0),
    )


def audit_gold_tables(spark, cfg: GoldConfig) -> dict:
    """Đọc các bảng Reference, Curated và Ops trong kho Delta và đánh giá toàn vẹn."""
    from delta.tables import DeltaTable

    ref_paths = {
        "dim_station": cfg.dim_station_path,
        "dim_district": cfg.dim_district_path,
        "dim_time": cfg.dim_time_path,
        "dim_date": cfg.dim_date_path,
        "dim_aqi_breakpoint": cfg.dim_aqi_breakpoint_path,
    }
    ref_counts: Dict[str, int] = {}
    for name, rel in ref_paths.items():
        uri = resolve_storage_path(rel)
        if DeltaTable.isDeltaTable(spark, uri):
            ref_counts[name] = int(spark.read.format("delta").load(uri).count())
        else:
            ref_counts[name] = 0

    h_tot, h_dist, h_err, h_valid, h_comp, h_trend = _audit_hourly_table(
        spark, resolve_storage_path(cfg.fact_hourly_path), "station_key"
    )
    dh_tot, dh_dist, dh_err, _, _, _ = _audit_hourly_table(
        spark, resolve_storage_path(cfg.agg_district_hourly_path), "district_key"
    )
    d_tot, d_dist, d_err, d_valid = _audit_daily_table(
        spark, resolve_storage_path(cfg.fact_daily_path), "station_key"
    )
    dd_tot, dd_dist, dd_err, _ = _audit_daily_table(
        spark, resolve_storage_path(cfg.agg_district_daily_path), "district_key"
    )

    ops_uri = resolve_storage_path(cfg.ops_run_log_path)
    ops_rows = (
        int(spark.read.format("delta").load(ops_uri).count())
        if DeltaTable.isDeltaTable(spark, ops_uri)
        else 0
    )

    return evaluate_gold_audit(
        ref_counts=ref_counts,
        hourly_total=h_tot,
        hourly_distinct_keys=h_dist,
        hourly_aqi_errors=h_err,
        hourly_valid_aqi=h_valid,
        hourly_completeness_counts=h_comp,
        hourly_trend_counts=h_trend,
        district_hourly_total=dh_tot,
        district_hourly_distinct_keys=dh_dist,
        district_hourly_aqi_errors=dh_err,
        daily_total=d_tot,
        daily_distinct_keys=d_dist,
        daily_aqi_errors=d_err,
        daily_valid_aqi=d_valid,
        district_daily_total=dd_tot,
        district_daily_distinct_keys=dd_dist,
        district_daily_aqi_errors=dd_err,
        ops_log_rows=ops_rows,
    )


def format_gold_report(report: dict) -> str:
    status = "KIEM CHUNG GOLD THANH CONG" if report["ok"] else "KIEM CHUNG GOLD THAT BAI"
    fh = report["fact_aq_hourly"]
    fd = report["fact_aq_daily"]
    lines = [
        f"=== {status} ===",
        f"Reference counts        : {report['reference_counts']} (ok={report['reference_ok']})",
        f"fact_aq_hourly          : total={fh['total']}, valid_aqi={fh['valid_aqi_rows']}, "
        f"dups={fh['duplicate_keys']}, errs={fh['aqi_consistency_errors']}",
        f"  completeness          : {fh['completeness_counts']}",
        f"  trends                : {fh['trend_counts']}",
        f"agg_district_hourly     : {report['agg_district_hourly']}",
        f"fact_aq_daily           : total={fd['total']}, valid_aqi={fd['valid_aqi_rows']}, "
        f"dups={fd['duplicate_keys']}, errs={fd['aqi_consistency_errors']}",
        f"agg_district_daily      : {report['agg_district_daily']}",
        f"ops.pipeline_run_log    : {report['ops_pipeline_run_log_rows']} dong",
    ]
    return "\n".join(lines)
