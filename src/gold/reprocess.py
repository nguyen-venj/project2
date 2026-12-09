"""Pipeline P5 (late_reprocess): bù dữ liệu đến trễ từ Quarantine và tái tính Curated."""
from __future__ import annotations

import argparse
import copy
import json
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Optional, Sequence

from silver.config import SilverConfig, load_silver_config
from silver.pipeline import merge_cleansed
from silver.reference import ensure_dim_station, get_active_station_ids
from silver.rules import split_and_clean_batch
from silver.validate_batch import run_validate_batch

from .config import GoldConfig, load_gold_config, resolve_storage_path
from .daily import run_daily_pipeline
from .hourly import run_hourly_pipeline
from .ops_log import log_pipeline_run
from .reference import ensure_all_reference_tables


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def run_late_reprocess(
    spark,
    gold_cfg: GoldConfig,
    silver_cfg: Optional[SilverConfig] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    expected_count: Optional[int] = None,
    force: bool = False,
    skip_ops_log: bool = False,
) -> dict:
    """Nạp gói trễ từ quarantine.telemetry_late vào cleansed, chạy Q7/Q8 và tính lại P3, P4."""
    from delta.tables import DeltaTable
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    started_at = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    s_cfg = copy.deepcopy(silver_cfg or SilverConfig())
    s_cfg.cleansed_path = gold_cfg.cleansed_path
    s_cfg.late_path = gold_cfg.late_path
    s_cfg.dim_station_path = gold_cfg.dim_station_path
    s_cfg.clock_skew_enabled = False

    late_uri = resolve_storage_path(gold_cfg.late_path)
    cleansed_uri = resolve_storage_path(gold_cfg.cleansed_path)

    if not DeltaTable.isDeltaTable(spark, late_uri):
        msg = f"Chua co bang quarantine.telemetry_late tai {late_uri}; bo qua."
        if not skip_ops_log:
            log_pipeline_run(
                spark,
                gold_cfg.ops_run_log_path,
                pipeline_name="late_reprocess",
                status="SKIPPED",
                started_at=started_at,
                code_version=gold_cfg.code_version,
                message=msg,
                run_id=run_id,
            )
        return {"run_id": run_id, "status": "SKIPPED", "late_inserted": 0, "message": msg}

    late_df = spark.read.format("delta").load(late_uri)
    if start_date is not None:
        late_df = late_df.filter(F.to_date(F.col("event_time")) >= F.lit(start_date - timedelta(days=1)))
    if end_date is not None:
        late_df = late_df.filter(F.to_date(F.col("event_time")) <= F.lit(end_date + timedelta(days=1)))

    ensure_all_reference_tables(spark, gold_cfg)
    ensure_dim_station(spark, s_cfg.dim_station_path, gold_cfg.simulator_config_path)
    station_ids = get_active_station_ids(spark, s_cfg.dim_station_path)

    raw_like_df = late_df.withColumns(
        {
            "source_key": F.col("station_id"),
            "source_timestamp": F.col("ingest_time"),
            "ingest_date": F.to_date(F.col("ingest_time")),
        }
    ).select(
        "payload_raw",
        "source_stream",
        "source_partition",
        "source_offset",
        "source_key",
        "source_timestamp",
        "ingest_time",
        "ingest_date",
    )

    cleaned_df, _, _, _ = split_and_clean_batch(
        raw_like_df,
        valid_station_ids=station_ids,
        cfg=s_cfg,
        current_watermark=None,
    )

    if start_date is not None:
        offset = timedelta(hours=int(gold_cfg.utc_offset_hours))
        w_start = datetime(start_date.year, start_date.month, start_date.day, tzinfo=timezone.utc) - offset
        cleaned_df = cleaned_df.filter(F.col("event_time") >= F.lit(w_start).cast("timestamp"))
    if end_date is not None:
        offset = timedelta(hours=int(gold_cfg.utc_offset_hours))
        w_end = (
            datetime(end_date.year, end_date.month, end_date.day, tzinfo=timezone.utc)
            + timedelta(days=1)
            - offset
        )
        cleaned_df = cleaned_df.filter(F.col("event_time") < F.lit(w_end).cast("timestamp"))

    if DeltaTable.isDeltaTable(spark, cleansed_uri):
        existing_keys = spark.read.format("delta").load(cleansed_uri).select("station_id", "event_time").distinct()
        new_candidates = cleaned_df.join(existing_keys, on=["station_id", "event_time"], how="left_anti")
    else:
        new_candidates = cleaned_df

    new_candidates = new_candidates.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        agg_row = new_candidates.agg(
            F.count("*").alias("cnt"),
            F.min("event_time").alias("min_et"),
            F.max("event_time").alias("max_et"),
        ).collect()[0]
        new_count = int(agg_row["cnt"] or 0)
        min_et = _as_utc(agg_row["min_et"])
        max_et = _as_utc(agg_row["max_et"])

        if new_count == 0 and not force:
            msg = "Khong co ban ghi tre moi can bu vao cleansed.telemetry."
            if not skip_ops_log:
                log_pipeline_run(
                    spark,
                    gold_cfg.ops_run_log_path,
                    pipeline_name="late_reprocess",
                    status="SKIPPED",
                    started_at=started_at,
                    code_version=gold_cfg.code_version,
                    message=msg,
                    run_id=run_id,
                )
            return {"run_id": run_id, "status": "SKIPPED", "late_inserted": 0, "message": msg}

        if new_count > 0:
            merge_cleansed(spark, new_candidates, cleansed_uri, s_cfg.partition_by)
    finally:
        new_candidates.unpersist()

    if new_count > 0 and min_et is not None and max_et is not None:
        val_res = run_validate_batch(
            spark, s_cfg, start_time=min_et, end_time=max_et, buffer_minutes=15
        )
        # Tính lại từ giờ chứa min_et đến giờ chứa max_et + 11 giờ tiếp theo (cập nhật Nowcast 12h)
        h_start = min_et.replace(minute=0, second=0, microsecond=0)
        h_end = max_et.replace(minute=0, second=0, microsecond=0) + timedelta(hours=12)
        hourly_res = run_hourly_pipeline(
            spark,
            gold_cfg,
            start_time=h_start,
            end_time=h_end,
            expected_count=expected_count,
            respect_watermark=False,
            skip_ops_log=True,
        )
        offset = timedelta(hours=int(gold_cfg.utc_offset_hours))
        d_start = (h_start + offset).date()
        d_end = (h_end - timedelta(seconds=1) + offset).date()
        daily_res = run_daily_pipeline(
            spark,
            gold_cfg,
            start_date=d_start,
            end_date=d_end,
            skip_ops_log=True,
        )
    else:
        # Chế độ force khi không có gói trễ mới nhưng yêu cầu tính lại khoảng ngày
        val_res = {"rows_updated": 0}
        recomp = run_recompute_range(
            spark,
            gold_cfg,
            start_date=start_date,
            end_date=end_date,
            expected_count=expected_count,
            skip_ops_log=True,
        )
        hourly_res = recomp["hourly"]
        daily_res = recomp["daily"]

    if not skip_ops_log:
        log_pipeline_run(
            spark,
            gold_cfg.ops_run_log_path,
            pipeline_name="late_reprocess",
            status="SUCCESS",
            started_at=started_at,
            rows_in=new_count,
            rows_out=int(hourly_res.get("station_hours_written", 0)),
            target_window_start=min_et,
            target_window_end=max_et,
            code_version=gold_cfg.code_version,
            message=(
                f"late_inserted={new_count}, val_updated={val_res.get('rows_updated', 0)}, "
                f"hourly={hourly_res.get('station_hours_written', 0)}, "
                f"daily={daily_res.get('station_days_written', 0)}"
            ),
            run_id=run_id,
        )

    return {
        "run_id": run_id,
        "status": "SUCCESS",
        "late_inserted": new_count,
        "validate": val_res,
        "hourly": hourly_res,
        "daily": daily_res,
    }


def run_recompute_range(
    spark,
    gold_cfg: GoldConfig,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    expected_count: Optional[int] = None,
    skip_ops_log: bool = False,
) -> dict:
    """Tính lại trực tiếp Curated (P3 + P4) từ cleansed.telemetry cho một khoảng ngày địa phương."""
    started_at = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    offset = timedelta(hours=int(gold_cfg.utc_offset_hours))

    s_utc = (
        datetime(start_date.year, start_date.month, start_date.day, tzinfo=timezone.utc) - offset
        if start_date is not None
        else None
    )
    e_utc = (
        datetime(end_date.year, end_date.month, end_date.day, tzinfo=timezone.utc) + timedelta(days=1) - offset
        if end_date is not None
        else None
    )

    hourly_res = run_hourly_pipeline(
        spark,
        gold_cfg,
        start_time=s_utc,
        end_time=e_utc,
        expected_count=expected_count,
        respect_watermark=False,
        skip_ops_log=True,
    )
    daily_res = run_daily_pipeline(
        spark,
        gold_cfg,
        start_date=start_date,
        end_date=end_date,
        skip_ops_log=True,
    )

    if not skip_ops_log:
        log_pipeline_run(
            spark,
            gold_cfg.ops_run_log_path,
            pipeline_name="recompute_curated",
            status="SUCCESS",
            started_at=started_at,
            rows_in=int(hourly_res.get("rows_in", 0)),
            rows_out=int(hourly_res.get("station_hours_written", 0)),
            target_window_start=s_utc,
            target_window_end=e_utc,
            code_version=gold_cfg.code_version,
            message=f"hourly={hourly_res.get('station_hours_written', 0)}, daily={daily_res.get('station_days_written', 0)}",
            run_id=run_id,
        )

    return {"run_id": run_id, "status": "SUCCESS", "hourly": hourly_res, "daily": daily_res}


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Pipeline P5: bù gói trễ và tái xử lý Curated")
    ap.add_argument("--mode", choices=["late", "recompute"], default="late", help="Chế độ chạy P5")
    ap.add_argument("--config", default="config/gold.yaml", help="Đường dẫn YAML cấu hình Gold")
    ap.add_argument("--silver-config", default="config/silver.yaml", help="Đường dẫn YAML cấu hình Silver")
    ap.add_argument("--start-date", help="Ngày địa phương bắt đầu (YYYY-MM-DD)")
    ap.add_argument("--end-date", help="Ngày địa phương kết thúc (YYYY-MM-DD)")
    ap.add_argument("--expected-count", type=int, help="Số mẫu kỳ vọng mỗi giờ")
    ap.add_argument("--force", action="store_true", help="Ép tính lại ngay cả khi không có gói trễ mới")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    from lakehouse.spark_session import get_spark

    args = parse_args(argv)
    g_cfg = load_gold_config(args.config)
    s_cfg = load_silver_config(args.silver_config)
    s_date = date.fromisoformat(args.start_date) if args.start_date else None
    e_date = date.fromisoformat(args.end_date) if args.end_date else None

    spark = get_spark("p5-late-reprocess", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "late":
            res = run_late_reprocess(
                spark,
                g_cfg,
                s_cfg,
                start_date=s_date,
                end_date=e_date,
                expected_count=args.expected_count,
                force=args.force,
                skip_ops_log=args.skip_ops_log,
            )
        else:
            res = run_recompute_range(
                spark,
                g_cfg,
                start_date=s_date,
                end_date=e_date,
                expected_count=args.expected_count,
                skip_ops_log=args.skip_ops_log,
            )
    finally:
        spark.stop()

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
