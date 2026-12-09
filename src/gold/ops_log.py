"""Ghi nhận nhật ký chạy pipeline vào bảng Delta ops.pipeline_run_log."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from lakehouse.aqi import AQI_STANDARD_VERSION

from .config import resolve_storage_path

OPS_RUN_LOG_COLUMNS = (
    "run_id",
    "pipeline_name",
    "target_window_start",
    "target_window_end",
    "rows_in",
    "rows_out",
    "rows_rejected",
    "status",
    "started_at",
    "finished_at",
    "duration_ms",
    "code_version",
    "aqi_version",
    "message",
    "run_date",
)


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def log_pipeline_run(
    spark,
    ops_log_path: str,
    pipeline_name: str,
    status: str,
    started_at: datetime,
    finished_at: Optional[datetime] = None,
    rows_in: int = 0,
    rows_out: int = 0,
    rows_rejected: int = 0,
    target_window_start: Optional[datetime] = None,
    target_window_end: Optional[datetime] = None,
    code_version: str = "week09-mvp",
    aqi_version: str = AQI_STANDARD_VERSION,
    message: Optional[str] = None,
    run_id: Optional[str] = None,
) -> str:
    """Ghi một bản ghi nhật ký thực thi vào bảng Delta ops.pipeline_run_log."""
    from pyspark.sql.types import (
        DateType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    s_utc = _as_utc(started_at)
    f_utc = _as_utc(finished_at or datetime.now(timezone.utc))
    rid = run_id or str(uuid.uuid4())
    dur_ms = max(0, int((f_utc - s_utc).total_seconds() * 1000))

    schema = StructType(
        [
            StructField("run_id", StringType(), False),
            StructField("pipeline_name", StringType(), False),
            StructField("target_window_start", TimestampType(), True),
            StructField("target_window_end", TimestampType(), True),
            StructField("rows_in", LongType(), False),
            StructField("rows_out", LongType(), False),
            StructField("rows_rejected", LongType(), False),
            StructField("status", StringType(), False),
            StructField("started_at", TimestampType(), False),
            StructField("finished_at", TimestampType(), False),
            StructField("duration_ms", LongType(), False),
            StructField("code_version", StringType(), False),
            StructField("aqi_version", StringType(), False),
            StructField("message", StringType(), True),
            StructField("run_date", DateType(), False),
        ]
    )

    row = {
        "run_id": rid,
        "pipeline_name": str(pipeline_name),
        "target_window_start": _as_utc(target_window_start),
        "target_window_end": _as_utc(target_window_end),
        "rows_in": int(rows_in),
        "rows_out": int(rows_out),
        "rows_rejected": int(rows_rejected),
        "status": str(status),
        "started_at": s_utc,
        "finished_at": f_utc,
        "duration_ms": dur_ms,
        "code_version": str(code_version),
        "aqi_version": str(aqi_version),
        "message": str(message) if message is not None else None,
        "run_date": f_utc.date(),
    }

    uri = resolve_storage_path(ops_log_path)
    df = spark.createDataFrame([row], schema=schema).select(*OPS_RUN_LOG_COLUMNS)
    df.write.format("delta").mode("append").partitionBy("run_date").save(uri)
    return rid
