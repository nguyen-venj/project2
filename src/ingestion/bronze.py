"""Pipeline P1: đọc luồng Kafka aq.telemetry.raw và ghi nối thêm vào bảng Delta raw.telemetry (Bronze)."""
from __future__ import annotations

import argparse
import signal
import sys
import threading
import time
from typing import Sequence

from .config import BronzeConfig, load_bronze_config, resolve_storage_path, validate_partition_columns

BRONZE_COLUMNS = (
    "payload_raw",
    "source_stream",
    "source_partition",
    "source_offset",
    "source_key",
    "source_timestamp",
    "ingest_time",
    "ingest_date",
)


def log(msg: str) -> None:
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


def transform_kafka_to_bronze(raw_df):
    """Giữ nguyên payload thô dạng chuỗi và bổ sung metadata nhận từ Kafka."""
    from pyspark.sql import functions as F

    return raw_df.select(
        F.col("value").cast("string").alias("payload_raw"),
        F.col("topic").alias("source_stream"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("key").cast("string").alias("source_key"),
        F.col("timestamp").alias("source_timestamp"),
        F.current_timestamp().alias("ingest_time"),
    ).withColumn("ingest_date", F.to_date(F.col("ingest_time")))


def start_bronze_stream(spark, cfg: BronzeConfig):
    """Khởi tạo và chạy Structured Streaming từ Kafka vào bảng Delta tầng Bronze."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.kafka_topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("failOnDataLoss", str(cfg.fail_on_data_loss).lower())
    )
    if cfg.max_offsets_per_trigger is not None:
        reader = reader.option("maxOffsetsPerTrigger", str(cfg.max_offsets_per_trigger))

    bronze_df = transform_kafka_to_bronze(reader.load())

    table_uri = resolve_storage_path(cfg.table_path)
    checkpoint_uri = resolve_storage_path(cfg.checkpoint_path)

    writer = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_uri)
        .partitionBy(*cfg.partition_by)
    )
    if cfg.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=cfg.trigger_interval)

    return writer.start(table_uri)


def run_bronze(cfg: BronzeConfig) -> int:
    """Chạy job P1 với xử lý dừng an toàn và ghi nhật ký tiến độ từng micro-batch."""
    from lakehouse.spark_session import get_spark

    spark = get_spark(cfg.app_name, with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")

    stop_event = threading.Event()

    def handle_signal(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    table_uri = resolve_storage_path(cfg.table_path)
    checkpoint_uri = resolve_storage_path(cfg.checkpoint_path)
    mode = "availableNow" if cfg.available_now else f"processingTime={cfg.trigger_interval}"
    log(
        f"Khoi dong P1 Bronze: topic={cfg.kafka_topic}, bootstrap={cfg.kafka_bootstrap}, "
        f"table={table_uri}, checkpoint={checkpoint_uri}, partition_by={list(cfg.partition_by)}, trigger={mode}"
    )

    last_batch_id = -1
    query = start_bronze_stream(spark, cfg)
    try:
        while query.isActive:
            if stop_event.is_set():
                log("Nhan tin hieu dung, dang dung stream Bronze...")
                query.stop()
                break
            query.awaitTermination(1.0)
            progress = query.lastProgress
            if progress:
                batch_id = progress.get("batchId", -1)
                if batch_id > last_batch_id:
                    last_batch_id = batch_id
                    num_rows = progress.get("numInputRows", 0)
                    duration_ms = progress.get("batchDuration", 0)
                    rate = progress.get("processedRowsPerSecond", 0.0) or 0.0
                    log(
                        f"Batch {batch_id}: inputRows={num_rows}, "
                        f"batchDurationMs={duration_ms}, processedRowsPerSec={rate:.1f}"
                    )
        if query.exception() is not None:
            raise query.exception()
    finally:
        spark.stop()
        log("Da dung P1 Bronze.")
    return 0


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Pipeline P1: Kafka -> Delta Bronze (raw.telemetry)")
    ap.add_argument("--config", default="config/bronze.yaml", help="Đường dẫn file YAML cấu hình")
    ap.add_argument("--bootstrap", help="Kafka bootstrap servers")
    ap.add_argument("--topic", help="Kafka topic đầu vào")
    ap.add_argument("--table-path", help="Đường dẫn bảng Delta đích")
    ap.add_argument("--checkpoint-path", help="Đường dẫn checkpoint")
    ap.add_argument(
        "--partition-by",
        help="Danh sách cột phân vùng cách nhau bởi dấu phẩy (ví dụ: ingest_date,source_key hoặc ingest_date)",
    )
    ap.add_argument("--trigger-interval", help="Chu kỳ kích hoạt micro-batch (ví dụ: 10 seconds)")
    ap.add_argument("--available-now", action="store_true", help="Chạy hết dữ liệu hiện có rồi dừng")
    ap.add_argument("--starting-offsets", help="Vị trí đọc ban đầu (earliest/latest)")
    ap.add_argument("--max-offsets-per-trigger", type=int, help="Số offset tối đa mỗi micro-batch")
    ap.add_argument("--allow-data-loss", action="store_true", help="Tắt failOnDataLoss khi đọc Kafka")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_bronze_config(args.config)
    if args.bootstrap:
        cfg.kafka_bootstrap = args.bootstrap
    if args.topic:
        cfg.kafka_topic = args.topic
    if args.table_path:
        cfg.table_path = args.table_path
    if args.checkpoint_path:
        cfg.checkpoint_path = args.checkpoint_path
    if args.partition_by:
        cfg.partition_by = validate_partition_columns(args.partition_by.split(","))
    if args.trigger_interval:
        cfg.trigger_interval = args.trigger_interval
    if args.available_now:
        cfg.available_now = True
    if args.starting_offsets:
        cfg.starting_offsets = args.starting_offsets
    if args.max_offsets_per_trigger is not None:
        cfg.max_offsets_per_trigger = args.max_offsets_per_trigger
    if args.allow_data_loss:
        cfg.fail_on_data_loss = False
    return run_bronze(cfg)


if __name__ == "__main__":
    sys.exit(main())
