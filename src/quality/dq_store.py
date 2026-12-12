"""Lưu trữ kết quả kiểm tra chất lượng dữ liệu vào bảng Delta ops.dq_results."""
from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Sequence

from .config import resolve_storage_path

OPS_DQ_RESULTS_COLUMNS = (
    "dq_run_id",
    "suite_name",
    "zone",
    "table_name",
    "rule_id",
    "rule_name",
    "expectation_type",
    "severity",
    "passed",
    "observed_value",
    "threshold_desc",
    "failed_count",
    "total_count",
    "details_json",
    "evaluated_at",
    "run_date",
)


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def write_dq_results(spark, dq_results_path: str, results: Sequence) -> int:
    """Ghi danh sách ExpectationResult vào bảng Delta ops.dq_results (phân vùng theo run_date)."""
    if not results:
        return 0

    from pyspark.sql.types import (
        BooleanType,
        DateType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("dq_run_id", StringType(), False),
            StructField("suite_name", StringType(), False),
            StructField("zone", StringType(), False),
            StructField("table_name", StringType(), False),
            StructField("rule_id", StringType(), False),
            StructField("rule_name", StringType(), False),
            StructField("expectation_type", StringType(), False),
            StructField("severity", StringType(), False),
            StructField("passed", BooleanType(), False),
            StructField("observed_value", StringType(), True),
            StructField("threshold_desc", StringType(), False),
            StructField("failed_count", LongType(), False),
            StructField("total_count", LongType(), False),
            StructField("details_json", StringType(), True),
            StructField("evaluated_at", TimestampType(), False),
            StructField("run_date", DateType(), False),
        ]
    )

    rows = []
    for item in results:
        rec = asdict(item) if hasattr(item, "__dataclass_fields__") else dict(item)
        eval_dt = _as_utc(rec["evaluated_at"])
        details = rec.get("details")
        details_json = json.dumps(details, ensure_ascii=False, default=str) if details is not None else "{}"
        rows.append(
            {
                "dq_run_id": str(rec["dq_run_id"]),
                "suite_name": str(rec["suite_name"]),
                "zone": str(rec["zone"]),
                "table_name": str(rec["table_name"]),
                "rule_id": str(rec["rule_id"]),
                "rule_name": str(rec["rule_name"]),
                "expectation_type": str(rec["expectation_type"]),
                "severity": str(rec["severity"]),
                "passed": bool(rec["passed"]),
                "observed_value": None if rec.get("observed_value") is None else str(rec["observed_value"]),
                "threshold_desc": str(rec["threshold_desc"]),
                "failed_count": int(rec["failed_count"]),
                "total_count": int(rec["total_count"]),
                "details_json": details_json,
                "evaluated_at": eval_dt,
                "run_date": eval_dt.date(),
            }
        )

    uri = resolve_storage_path(dq_results_path)
    df = spark.createDataFrame(rows, schema=schema).select(*OPS_DQ_RESULTS_COLUMNS)
    df.write.format("delta").mode("append").partitionBy("run_date").save(uri)
    return len(rows)
