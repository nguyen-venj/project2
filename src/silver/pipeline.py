"""Pipeline P2: đọc luồng Delta Bronze (raw.telemetry) sang Silver (cleansed.telemetry) và Quarantine."""
from __future__ import annotations

import argparse
import signal
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Iterable, Optional, Sequence

from .config import (
    SilverConfig,
    load_silver_config,
    resolve_storage_path,
    validate_silver_partition_columns,
)
from .reference import ensure_dim_station, get_active_station_ids
from .rules import (
    CLEANSED_COLUMNS,
    LATE_COLUMNS,
    REJECTED_COLUMNS,
    detect_unknown_json_fields,
    split_and_clean_batch,
)


def log(msg: str) -> None:
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


def merge_cleansed(
    spark,
    df,
    table_uri: str,
    partition_by: tuple[str, ...],
    extra_columns: Sequence[str] = (),
    merge_schema: bool = False,
    backfill_extra_cols: bool = False,
) -> int:
    """Ghi nối idempotent vào bảng Delta cleansed.telemetry theo khóa (station_id, event_time)."""
    from delta.tables import DeltaTable

    count = df.count()
    if count == 0:
        return 0
    extra_cols = tuple(dict.fromkeys(c for c in extra_columns if c and c not in CLEANSED_COLUMNS))
    ordered = df.select(*(CLEANSED_COLUMNS + extra_cols))
    if not DeltaTable.isDeltaTable(spark, table_uri):
        ordered.write.format("delta").mode("append").partitionBy(*partition_by).save(table_uri)
        return count

    try:
        prev_auto_merge = spark.conf.get("spark.databricks.delta.schema.autoMerge.enabled")
    except Exception:
        prev_auto_merge = "false"
    if merge_schema:
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    try:
        target = DeltaTable.forPath(spark, table_uri)
        merge_builder = target.alias("t").merge(
            ordered.alias("s"),
            "t.station_id = s.station_id AND t.event_time = s.event_time",
        )
        if backfill_extra_cols and extra_cols:
            merge_builder = merge_builder.whenMatchedUpdate(
                set={c: f"coalesce(t.{c}, s.{c})" for c in extra_cols}
            )
        merge_builder.whenNotMatchedInsertAll().execute()
    finally:
        if merge_schema:
            spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", prev_auto_merge)
    return count


def merge_quarantine(
    spark,
    df,
    table_uri: str,
    columns: tuple[str, ...],
    partition_by: tuple[str, ...] = ("detected_date",),
) -> int:
    """Ghi idempotent vào bảng Quarantine theo vị trí Kafka (source_stream, source_partition, source_offset)."""
    from delta.tables import DeltaTable

    count = df.count()
    if count == 0:
        return 0
    ordered = df.select(*columns)
    if not DeltaTable.isDeltaTable(spark, table_uri):
        ordered.write.format("delta").mode("append").partitionBy(*partition_by).save(table_uri)
        return count

    target = DeltaTable.forPath(spark, table_uri)
    (
        target.alias("t")
        .merge(
            ordered.alias("s"),
            "t.source_stream = s.source_stream "
            "AND t.source_partition = s.source_partition "
            "AND t.source_offset = s.source_offset",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return count


def read_initial_watermark(spark, cleansed_uri: str, watermark_delay_s: int) -> Optional[datetime]:
    """Khôi phục watermark từ bảng cleansed.telemetry hiện có (bỏ qua dòng lệch đồng hồ Q4)."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, cleansed_uri):
        return None
    df = spark.read.format("delta").load(cleansed_uri)
    row = (
        df.filter(~F.array_contains(F.col("rules_failed"), "Q4"))
        .agg(F.max("event_time").alias("max_et"))
        .collect()[0]
    )
    max_et = row["max_et"]
    if max_et is None:
        return None
    if max_et.tzinfo is None:
        max_et = max_et.replace(tzinfo=timezone.utc)
    else:
        max_et = max_et.astimezone(timezone.utc)
    return max_et - timedelta(seconds=int(watermark_delay_s))


def start_silver_stream(
    spark,
    cfg: SilverConfig,
    valid_station_ids: Optional[Iterable[str]] = None,
):
    """Khởi tạo và chạy Structured Streaming P2 từ raw.telemetry sang cleansed + quarantine."""
    bronze_uri = resolve_storage_path(cfg.bronze_path)
    cleansed_uri = resolve_storage_path(cfg.cleansed_path)
    rejected_uri = resolve_storage_path(cfg.rejected_path)
    late_uri = resolve_storage_path(cfg.late_path)
    checkpoint_uri = resolve_storage_path(cfg.checkpoint_path)

    if valid_station_ids is None:
        if cfg.auto_init_dim_station:
            ensure_dim_station(spark, cfg.dim_station_path, cfg.simulator_config_path)
        station_ids = get_active_station_ids(spark, cfg.dim_station_path)
    else:
        station_ids = set(valid_station_ids)

    state: dict[str, Optional[datetime]] = {
        "watermark": read_initial_watermark(spark, cleansed_uri, cfg.watermark_delay_s)
    }

    def process_batch(batch_df, batch_id: int) -> None:
        raw_count = batch_df.count()
        if raw_count == 0:
            return
        unknown_fields = detect_unknown_json_fields(batch_df, cfg.extra_measurement_columns)
        if unknown_fields:
            log(f"WARN Silver Batch {batch_id}: phat hien truong JSON la {unknown_fields} (bo qua theo schema hien hanh)")
        cleansed_df, rejected_df, late_df, new_wm = split_and_clean_batch(
            batch_df=batch_df,
            valid_station_ids=station_ids,
            cfg=cfg,
            current_watermark=state["watermark"],
        )
        n_rejected = merge_quarantine(spark, rejected_df, rejected_uri, REJECTED_COLUMNS)
        n_late = merge_quarantine(spark, late_df, late_uri, LATE_COLUMNS)
        n_cleansed = merge_cleansed(
            spark,
            cleansed_df,
            cleansed_uri,
            cfg.partition_by,
            extra_columns=cfg.extra_measurement_columns,
            merge_schema=cfg.merge_schema,
        )
        state["watermark"] = new_wm
        wm_str = new_wm.isoformat() if new_wm else "None"
        log(
            f"Silver Batch {batch_id}: raw={raw_count}, cleansed_candidates={n_cleansed}, "
            f"rejected={n_rejected}, late={n_late}, watermark={wm_str}"
        )

    stream_df = (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", str(cfg.max_files_per_trigger))
        .load(bronze_uri)
    )
    writer = (
        stream_df.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint_uri)
    )
    if cfg.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=cfg.trigger_interval)
    return writer.start()


def run_silver(cfg: SilverConfig) -> int:
    """Chạy job streaming P2 với xử lý dừng an toàn và chờ bảng Bronze sẵn sàng."""
    from delta.tables import DeltaTable
    from lakehouse.spark_session import get_spark

    spark = get_spark(cfg.app_name, with_kafka=False)
    spark.sparkContext.setLogLevel("WARN")

    stop_event = threading.Event()

    def handle_signal(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    bronze_uri = resolve_storage_path(cfg.bronze_path)
    cleansed_uri = resolve_storage_path(cfg.cleansed_path)
    checkpoint_uri = resolve_storage_path(cfg.checkpoint_path)
    mode = "availableNow" if cfg.available_now else f"processingTime={cfg.trigger_interval}"

    log(
        f"Khoi dong P2 Silver: bronze={bronze_uri}, cleansed={cleansed_uri}, "
        f"checkpoint={checkpoint_uri}, partition_by={list(cfg.partition_by)}, "
        f"watermark_delay_s={cfg.watermark_delay_s}, trigger={mode}"
    )

    try:
        # Nếu chạy liên tục mà Bronze chưa tạo bảng, chờ an toàn thay vì văng lỗi
        waited = 0
        while not DeltaTable.isDeltaTable(spark, bronze_uri):
            if stop_event.is_set():
                log("Nhan tin hieu dung trong luc cho bang Bronze.")
                return 0
            if cfg.available_now:
                raise FileNotFoundError(f"Không tìm thấy bảng Delta Bronze tại {bronze_uri}")
            if waited % 10 == 0:
                log(f"Dang cho bang Delta Bronze tai {bronze_uri}...")
            time.sleep(2)
            waited += 2

        query = start_silver_stream(spark, cfg)
        while query.isActive:
            if stop_event.is_set():
                log("Nhan tin hieu dung, dang dung stream Silver...")
                query.stop()
                break
            query.awaitTermination(1.0)
        if query.exception() is not None:
            raise query.exception()
    finally:
        spark.stop()
        log("Da dung P2 Silver.")
    return 0


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Pipeline P2: Bronze -> Silver (cleansed & quarantine)")
    ap.add_argument("--config", default="config/silver.yaml", help="Đường dẫn file YAML cấu hình")
    ap.add_argument("--bronze-path", help="Đường dẫn bảng Delta Bronze")
    ap.add_argument("--cleansed-path", help="Đường dẫn bảng Delta Silver (cleansed)")
    ap.add_argument("--rejected-path", help="Đường dẫn bảng quarantine.telemetry_rejected")
    ap.add_argument("--late-path", help="Đường dẫn bảng quarantine.telemetry_late")
    ap.add_argument("--dim-station-path", help="Đường dẫn bảng ref.dim_station")
    ap.add_argument("--checkpoint-path", help="Đường dẫn checkpoint")
    ap.add_argument("--partition-by", help="Cột phân vùng cách nhau dấu phẩy (event_date,station_id)")
    ap.add_argument("--trigger-interval", help="Chu kỳ kích hoạt micro-batch")
    ap.add_argument("--available-now", action="store_true", help="Chạy hết dữ liệu hiện có rồi dừng")
    ap.add_argument("--watermark-delay-s", type=int, help="Ngưỡng watermark (giây)")
    ap.add_argument("--disable-clock-skew", action="store_true", help="Tắt kiểm tra Q4 (khi tái xử lý lịch sử)")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_silver_config(args.config)
    if args.bronze_path:
        cfg.bronze_path = args.bronze_path
    if args.cleansed_path:
        cfg.cleansed_path = args.cleansed_path
    if args.rejected_path:
        cfg.rejected_path = args.rejected_path
    if args.late_path:
        cfg.late_path = args.late_path
    if args.dim_station_path:
        cfg.dim_station_path = args.dim_station_path
    if args.checkpoint_path:
        cfg.checkpoint_path = args.checkpoint_path
    if args.partition_by:
        cfg.partition_by = validate_silver_partition_columns(args.partition_by.split(","))
    if args.trigger_interval:
        cfg.trigger_interval = args.trigger_interval
    if args.available_now:
        cfg.available_now = True
    if args.watermark_delay_s is not None:
        cfg.watermark_delay_s = args.watermark_delay_s
    if args.disable_clock_skew:
        cfg.clock_skew_enabled = False
    return run_silver(cfg)


if __name__ == "__main__":
    sys.exit(main())
