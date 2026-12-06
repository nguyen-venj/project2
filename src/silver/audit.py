"""Kiểm chứng chất lượng và tính toàn vẹn của tầng Silver (Cleansed & Quarantine)."""
from __future__ import annotations

from typing import Dict, List

from .config import SilverConfig, resolve_storage_path
from .rules import CLEANSED_COLUMNS, MEASUREMENT_COLUMNS, VALID_QUALITY_FLAGS


def evaluate_silver_audit(
    total_cleansed: int,
    distinct_business_keys: int,
    null_required_keys: Dict[str, int],
    unknown_stations_in_cleansed: int,
    out_of_range_leaks: int,
    invalid_quality_flags: int,
    quality_flag_counts: Dict[str, int],
    rule_counts: Dict[str, int],
    rejected_total: int,
    rejected_by_reason: Dict[str, int],
    late_total: int,
    aqi_eligible_rows: int,
    aqi_dust_ready_rows: int,
    partition_columns: List[str],
    per_station: Dict[str, dict],
    table_stats: dict | None = None,
) -> dict:
    """Đánh giá đạt/không đạt đối với tầng Silver từ các số liệu tổng hợp."""
    duplicate_business_keys = total_cleansed - distinct_business_keys
    null_key_total = sum(int(v) for v in null_required_keys.values())

    ok = (
        duplicate_business_keys == 0
        and null_key_total == 0
        and unknown_stations_in_cleansed == 0
        and out_of_range_leaks == 0
        and invalid_quality_flags == 0
    )

    return {
        "ok": ok,
        "total_cleansed": total_cleansed,
        "distinct_business_keys": distinct_business_keys,
        "duplicate_business_keys": duplicate_business_keys,
        "null_required_keys": dict(null_required_keys),
        "unknown_stations_in_cleansed": unknown_stations_in_cleansed,
        "out_of_range_leaks": out_of_range_leaks,
        "invalid_quality_flags": invalid_quality_flags,
        "quality_flag_counts": dict(quality_flag_counts),
        "rule_counts": dict(rule_counts),
        "rejected_total": rejected_total,
        "rejected_by_reason": dict(rejected_by_reason),
        "late_total": late_total,
        "aqi_eligible_rows": aqi_eligible_rows,
        "aqi_dust_ready_rows": aqi_dust_ready_rows,
        "partition_columns": list(partition_columns),
        "table_stats": table_stats or {},
        "per_station": per_station,
    }


def audit_silver_tables(spark, cfg: SilverConfig) -> dict:
    """Đọc các bảng Delta Silver, Quarantine và Reference để kiểm chứng toàn diện."""
    from functools import reduce
    from operator import or_

    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    from .reference import get_active_station_ids

    cleansed_uri = resolve_storage_path(cfg.cleansed_path)
    rejected_uri = resolve_storage_path(cfg.rejected_path)
    late_uri = resolve_storage_path(cfg.late_path)

    if not DeltaTable.isDeltaTable(spark, cleansed_uri):
        raise FileNotFoundError(f"Không tìm thấy bảng Delta Silver tại {cleansed_uri}")

    df = spark.read.format("delta").load(cleansed_uri)
    missing_cols = [c for c in CLEANSED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Bảng cleansed.telemetry thiếu cột theo thiết kế: {missing_cols}")

    detail_row = (
        DeltaTable.forPath(spark, cleansed_uri)
        .detail()
        .select("partitionColumns", "numFiles", "sizeInBytes")
        .collect()[0]
    )
    partition_columns = list(detail_row["partitionColumns"] or [])
    table_stats = {
        "table_uri": cleansed_uri,
        "num_files": int(detail_row["numFiles"] or 0),
        "size_in_bytes": int(detail_row["sizeInBytes"] or 0),
    }

    total_cleansed = df.count()
    distinct_business_keys = df.select("station_id", "event_time").distinct().count()

    req_cols = ("packet_id", "station_id", "event_time", "ingest_time")
    null_row = df.agg(
        *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in req_cols]
    ).collect()[0]
    null_required_keys = {c: int(null_row[c] or 0) for c in req_cols}

    valid_stations = sorted(get_active_station_ids(spark, cfg.dim_station_path))
    if valid_stations:
        unknown_stations = df.filter(~F.col("station_id").isin(valid_stations)).count()
    else:
        unknown_stations = total_cleansed

    leak_checks = []
    for col_name, (lo, hi) in cfg.physical_bounds.items():
        if col_name not in MEASUREMENT_COLUMNS:
            continue
        leak_checks.append(
            F.col(col_name).isNotNull()
            & ((F.col(col_name) < F.lit(float(lo))) | (F.col(col_name) > F.lit(float(hi))))
        )
    out_of_range_leaks = df.filter(reduce(or_, leak_checks)).count() if leak_checks else 0

    invalid_flags = df.filter(~F.col("quality_flag").isin(list(VALID_QUALITY_FLAGS))).count()

    flag_rows = df.groupBy("quality_flag").count().collect()
    quality_flag_counts = {str(r["quality_flag"]): int(r["count"]) for r in flag_rows}

    rule_counts: Dict[str, int] = {}
    for code in ("Q4", "Q5", "Q6", "Q7", "Q8"):
        rule_counts[code] = df.filter(F.array_contains(F.col("rules_failed"), code)).count()

    # Sẵn sàng cho VN_AQI (QĐ 1459/QĐ-TCMT): bỏ SUSPECT và yêu cầu ít nhất một thông số bụi
    eligible_df = df.filter(F.col("quality_flag") != F.lit("SUSPECT"))
    aqi_eligible_rows = eligible_df.count()
    aqi_dust_ready_rows = eligible_df.filter(
        F.col("pm25").isNotNull() | F.col("pm10").isNotNull()
    ).count()

    station_rows = (
        df.groupBy("station_id")
        .agg(
            F.count("*").alias("total"),
            F.sum(F.when(F.col("quality_flag") == "OK", 1).otherwise(0)).alias("ok_count"),
            F.sum(F.when(F.col("quality_flag") == "INVALID_PARTIAL", 1).otherwise(0)).alias(
                "invalid_partial_count"
            ),
            F.sum(F.when(F.col("quality_flag") == "SUSPECT", 1).otherwise(0)).alias("suspect_count"),
            F.min("event_time").alias("min_event_time"),
            F.max("event_time").alias("max_event_time"),
        )
        .orderBy("station_id")
        .collect()
    )
    per_station = {
        str(r["station_id"]): {
            "total": int(r["total"]),
            "ok": int(r["ok_count"]),
            "invalid_partial": int(r["invalid_partial_count"]),
            "suspect": int(r["suspect_count"]),
            "min_event_time": str(r["min_event_time"]),
            "max_event_time": str(r["max_event_time"]),
        }
        for r in station_rows
    }

    rejected_total = 0
    rejected_by_reason: Dict[str, int] = {}
    if DeltaTable.isDeltaTable(spark, rejected_uri):
        rej_df = spark.read.format("delta").load(rejected_uri)
        rejected_total = rej_df.count()
        for r in rej_df.groupBy("rule_code", "reason").count().collect():
            key = f"{r['rule_code']}:{r['reason']}"
            rejected_by_reason[key] = int(r["count"])
            rule_counts[str(r["rule_code"])] = rule_counts.get(str(r["rule_code"]), 0) + int(r["count"])

    late_total = 0
    if DeltaTable.isDeltaTable(spark, late_uri):
        late_total = spark.read.format("delta").load(late_uri).count()

    return evaluate_silver_audit(
        total_cleansed=total_cleansed,
        distinct_business_keys=distinct_business_keys,
        null_required_keys=null_required_keys,
        unknown_stations_in_cleansed=unknown_stations,
        out_of_range_leaks=out_of_range_leaks,
        invalid_quality_flags=invalid_flags,
        quality_flag_counts=quality_flag_counts,
        rule_counts=rule_counts,
        rejected_total=rejected_total,
        rejected_by_reason=rejected_by_reason,
        late_total=late_total,
        aqi_eligible_rows=aqi_eligible_rows,
        aqi_dust_ready_rows=aqi_dust_ready_rows,
        partition_columns=partition_columns,
        per_station=per_station,
        table_stats=table_stats,
    )


def format_silver_report(report: dict) -> str:
    """Định dạng báo cáo kiểm chứng tầng Silver dễ đọc trên terminal."""
    lines = [
        f"Bang cleansed.telemetry: {report['total_cleansed']} dong "
        f"(khoa (station_id, event_time) duy nhat: {report['distinct_business_keys']}, "
        f"trung khoa: {report['duplicate_business_keys']})",
        f"Cot phan vung Delta: {report['partition_columns']}",
        f"Tram la trong Cleansed: {report['unknown_stations_in_cleansed']}; "
        f"gia tri ngoai mien Q5 lot vao: {report['out_of_range_leaks']}; "
        f"co quality_flag sai: {report['invalid_quality_flags']}",
        f"Phan bo quality_flag: {report['quality_flag_counts']}",
        f"Thong ke quy tac vi pham (Q1-Q8): {report['rule_counts']}",
        f"Quarantine rejected: {report['rejected_total']} ({report['rejected_by_reason']}); "
        f"Quarantine late: {report['late_total']}",
        f"San sang tinh VN_AQI (khong SUSPECT): {report['aqi_eligible_rows']} dong; "
        f"co it nhat 1 thong so bui: {report['aqi_dust_ready_rows']} dong",
        "Chi tiet theo tram:",
    ]
    for sid, st in report["per_station"].items():
        lines.append(
            f"  - {sid}: tong={st['total']}, OK={st['ok']}, "
            f"INVALID_PARTIAL={st['invalid_partial']}, SUSPECT={st['suspect']}"
        )
    if report["ok"]:
        lines.append("KIEM CHUNG SILVER THANH CONG: du lieu sach, khong trung khoa, dat quy tac Q1-Q8.")
    else:
        lines.append(
            f"KIEM CHUNG SILVER THAT BAI: trung_khoa={report['duplicate_business_keys']}, "
            f"tram_la={report['unknown_stations_in_cleansed']}, lot_Q5={report['out_of_range_leaks']}, "
            f"null_keys={report['null_required_keys']}"
        )
    return "\n".join(lines)
