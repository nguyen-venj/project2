"""Cấu hình pipeline P1 thu nhận từ Kafka vào tầng Bronze."""
from __future__ import annotations

import os
from dataclasses import dataclass

VALID_PARTITION_COLUMNS = ("ingest_date", "source_key")


@dataclass
class BronzeConfig:
    """Tham số cấu hình cho job streaming P1 và bảng raw.telemetry."""

    kafka_bootstrap: str = "kafka:9092"
    kafka_topic: str = "aq.telemetry.raw"
    starting_offsets: str = "earliest"
    max_offsets_per_trigger: int | None = 20000
    fail_on_data_loss: bool = True
    table_path: str = "raw/telemetry"
    checkpoint_path: str = "_checkpoints/raw/telemetry"
    partition_by: tuple[str, ...] = ("ingest_date", "source_key")
    app_name: str = "p1-kafka-to-bronze"
    trigger_interval: str = "10 seconds"
    available_now: bool = False


def validate_partition_columns(columns: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """Kiểm tra danh sách cột phân vùng hợp lệ và không rỗng."""
    cols = tuple(c.strip() for c in columns if c and c.strip())
    if not cols:
        raise ValueError("partition_by phải chứa ít nhất một cột.")
    invalid = [c for c in cols if c not in VALID_PARTITION_COLUMNS]
    if invalid:
        raise ValueError(
            f"Cột phân vùng không hợp lệ: {invalid}. Chỉ hỗ trợ {VALID_PARTITION_COLUMNS}."
        )
    # Loại bỏ trùng lặp nhưng giữ nguyên thứ tự
    return tuple(dict.fromkeys(cols))


def load_bronze_config(config_path: str | None = None) -> BronzeConfig:
    """Đọc cấu hình Bronze từ YAML (nếu có) và áp dụng biến môi trường."""
    cfg = BronzeConfig()
    if config_path:
        import yaml

        with open(config_path, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
        kafka = raw.get("kafka", {})
        table = raw.get("table", {})
        streaming = raw.get("streaming", {})

        if "bootstrap_servers" in kafka:
            cfg.kafka_bootstrap = str(kafka["bootstrap_servers"])
        if "topic" in kafka:
            cfg.kafka_topic = str(kafka["topic"])
        if "starting_offsets" in kafka:
            cfg.starting_offsets = str(kafka["starting_offsets"])
        if "max_offsets_per_trigger" in kafka:
            val = kafka["max_offsets_per_trigger"]
            cfg.max_offsets_per_trigger = int(val) if val is not None else None
        if "fail_on_data_loss" in kafka:
            cfg.fail_on_data_loss = bool(kafka["fail_on_data_loss"])

        if "path" in table:
            cfg.table_path = str(table["path"])
        if "checkpoint_path" in table:
            cfg.checkpoint_path = str(table["checkpoint_path"])
        if "partition_by" in table:
            cfg.partition_by = validate_partition_columns(table["partition_by"])

        if "app_name" in streaming:
            cfg.app_name = str(streaming["app_name"])
        if "trigger_interval" in streaming:
            cfg.trigger_interval = str(streaming["trigger_interval"])
        if "available_now" in streaming:
            cfg.available_now = bool(streaming["available_now"])

    env_bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    if env_bootstrap:
        cfg.kafka_bootstrap = env_bootstrap

    cfg.partition_by = validate_partition_columns(cfg.partition_by)
    return cfg


def resolve_storage_path(path: str, bucket: str | None = None) -> str:
    """Chuyển đường dẫn tương đối thành đường dẫn s3a://<bucket>/..., giữ nguyên URL đầy đủ hoặc đường dẫn cục bộ."""
    if (
        path.startswith("s3a://")
        or path.startswith("file://")
        or path.startswith("/")
        or (len(path) >= 2 and path[1] == ":")
    ):
        return path
    target_bucket = bucket or os.environ.get("S3_BUCKET", "lakehouse")
    return f"s3a://{target_bucket}/{path.lstrip('/')}"
