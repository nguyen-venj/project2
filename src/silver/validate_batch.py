"""Tác vụ batch cleansed_validate_batch: kiểm tra quy tắc Q7 (spike) và Q8 (stuck) theo cửa sổ."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional, Sequence

from .config import SilverConfig, load_silver_config, resolve_storage_path
from .rules import apply_batch_q7_q8


def _parse_iso_utc(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def run_validate_batch(
    spark,
    cfg: SilverConfig,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    buffer_minutes: int = 15,
) -> dict:
    """Chạy Q7/Q8 trên bảng cleansed.telemetry và cập nhật idempotent bằng Delta MERGE."""
    from delta.tables import DeltaTable
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    cleansed_uri = resolve_storage_path(cfg.cleansed_path)
    if not DeltaTable.isDeltaTable(spark, cleansed_uri):
        raise FileNotFoundError(f"Không tìm thấy bảng Delta Silver tại {cleansed_uri}")

    base_df = spark.read.format("delta").load(cleansed_uri)
    buf = timedelta(minutes=int(buffer_minutes))
    if start_time is not None:
        base_df = base_df.filter(F.col("event_time") >= F.lit(start_time - buf).cast("timestamp"))
    if end_time is not None:
        base_df = base_df.filter(F.col("event_time") <= F.lit(end_time + buf).cast("timestamp"))

    # Giữ lại cờ/quy tắc cũ trực tiếp trên luồng dữ liệu để bỏ self-join khi lọc dòng thay đổi
    base_df = base_df.withColumns(
        {"_old_flag": F.col("quality_flag"), "_old_rules": F.col("rules_failed")}
    )

    validated_df = apply_batch_q7_q8(base_df, cfg, keep_extra_cols=True)
    if start_time is not None:
        validated_df = validated_df.filter(F.col("event_time") >= F.lit(start_time).cast("timestamp"))
    if end_time is not None:
        validated_df = validated_df.filter(F.col("event_time") <= F.lit(end_time).cast("timestamp"))

    changed_cond = (F.col("quality_flag") != F.col("_old_flag")) | (
        F.array_sort(F.col("rules_failed")) != F.array_sort(F.col("_old_rules"))
    )
    validated_df = validated_df.withColumn("_changed", changed_cond).persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:
        stats = validated_df.agg(
            F.count("*").alias("rows_scanned"),
            F.sum(F.when(F.array_contains(F.col("rules_failed"), "Q7"), 1).otherwise(0)).alias(
                "q7_flagged"
            ),
            F.sum(F.when(F.array_contains(F.col("rules_failed"), "Q8"), 1).otherwise(0)).alias(
                "q8_flagged"
            ),
            F.sum(F.when(F.col("_changed"), 1).otherwise(0)).alias("rows_updated"),
        ).collect()[0]

        rows_scanned = int(stats["rows_scanned"] or 0)
        q7_flagged = int(stats["q7_flagged"] or 0)
        q8_flagged = int(stats["q8_flagged"] or 0)
        rows_updated = int(stats["rows_updated"] or 0)

        if rows_updated > 0:
            changed_df = validated_df.filter(F.col("_changed")).select(
                F.col("station_id"),
                F.col("event_time"),
                F.col("quality_flag"),
                F.col("rules_failed"),
                F.current_timestamp().alias("processed_time"),
            )
            target = DeltaTable.forPath(spark, cleansed_uri)
            (
                target.alias("t")
                .merge(
                    changed_df.alias("s"),
                    "t.station_id = s.station_id AND t.event_time = s.event_time",
                )
                .whenMatchedUpdate(
                    set={
                        "quality_flag": "s.quality_flag",
                        "rules_failed": "s.rules_failed",
                        "processed_time": "s.processed_time",
                    }
                )
                .execute()
            )
    finally:
        validated_df.unpersist()

    return {
        "cleansed_uri": cleansed_uri,
        "rows_scanned": rows_scanned,
        "q7_flagged": q7_flagged,
        "q8_flagged": q8_flagged,
        "rows_updated": rows_updated,
    }


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Kiểm tra Q7 (spike) và Q8 (stuck) theo cửa sổ cho tầng Silver")
    ap.add_argument("--config", default="config/silver.yaml", help="Đường dẫn file YAML cấu hình")
    ap.add_argument("--cleansed-path", help="Đường dẫn bảng Delta Silver")
    ap.add_argument("--start-time", help="Thời điểm bắt đầu (ISO 8601 UTC)")
    ap.add_argument("--end-time", help="Thời điểm kết thúc (ISO 8601 UTC)")
    ap.add_argument("--buffer-minutes", type=int, default=15, help="Đệm ngữ cảnh trước/sau cửa sổ (phút)")
    ap.add_argument("--stuck-min-consecutive", type=int, help="Số mẫu liên tiếp tối thiểu đánh dấu kẹt (Q8)")
    ap.add_argument("--stuck-min-duration-s", type=int, help="Thời lượng không đổi tối thiểu (giây) cho Q8; <= 0 để chỉ đếm mẫu")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    from lakehouse.spark_session import get_spark

    args = parse_args(argv)
    cfg = load_silver_config(args.config)
    if args.cleansed_path:
        cfg.cleansed_path = args.cleansed_path
    if args.stuck_min_consecutive is not None:
        cfg.stuck_min_consecutive = args.stuck_min_consecutive
    if args.stuck_min_duration_s is not None:
        cfg.stuck_min_duration_s = args.stuck_min_duration_s

    start_dt = _parse_iso_utc(args.start_time)
    end_dt = _parse_iso_utc(args.end_time)

    spark = get_spark("cleansed-validate-batch", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        res = run_validate_batch(
            spark,
            cfg,
            start_time=start_dt,
            end_time=end_dt,
            buffer_minutes=args.buffer_minutes,
        )
    finally:
        spark.stop()

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
