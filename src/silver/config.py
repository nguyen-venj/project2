"""Cấu hình pipeline P2 và kiểm tra chất lượng tầng Silver (tuần 8)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple

from ingestion.config import resolve_storage_path

VALID_SILVER_PARTITION_COLUMNS = ("event_date", "station_id")

DEFAULT_PHYSICAL_BOUNDS: Dict[str, Tuple[float, float]] = {
    "pm25": (0.0, 5000.0),
    "pm10": (0.0, 5000.0),
    "co": (0.0, 200000.0),
    "no2": (0.0, 10000.0),
    "so2": (0.0, 10000.0),
    "o3": (0.0, 5000.0),
    "temperature": (-50.0, 60.0),
    "humidity": (0.0, 100.0),
    "pressure": (850.0, 1100.0),
    "wind_speed": (0.0, 100.0),
    "wind_dir": (0.0, 360.0),
    "rainfall": (0.0, 500.0),
}

DEFAULT_SPIKE_DELTA_THRESHOLDS: Dict[str, float] = {
    "pm25": 40.0,
    "pm10": 70.0,
    "co": 700.0,
    "no2": 45.0,
    "so2": 20.0,
    "o3": 50.0,
}

DEFAULT_STUCK_COLUMNS: Tuple[str, ...] = (
    "pm25",
    "pm10",
    "co",
    "no2",
    "so2",
    "o3",
    "temperature",
    "humidity",
    "pressure",
)


@dataclass
class SilverConfig:
    """Tham số cấu hình cho pipeline Silver (P2) và batch kiểm tra Q7/Q8."""

    bronze_path: str = "raw/telemetry"
    cleansed_path: str = "cleansed/telemetry"
    rejected_path: str = "quarantine/telemetry_rejected"
    late_path: str = "quarantine/telemetry_late"
    dim_station_path: str = "ref/dim_station"
    checkpoint_path: str = "_checkpoints/cleansed/telemetry"
    partition_by: Tuple[str, ...] = ("event_date", "station_id")

    simulator_config_path: str = "config/simulator.yaml"
    auto_init_dim_station: bool = True

    app_name: str = "p2-bronze-to-silver"
    trigger_interval: str = "10 seconds"
    available_now: bool = False
    max_files_per_trigger: int = 20

    watermark_delay_s: int = 600
    clock_skew_enabled: bool = True
    clock_skew_tolerance_s: int = 300
    physical_bounds: Dict[str, Tuple[float, float]] = field(
        default_factory=lambda: dict(DEFAULT_PHYSICAL_BOUNDS)
    )
    spike_delta_thresholds: Dict[str, float] = field(
        default_factory=lambda: dict(DEFAULT_SPIKE_DELTA_THRESHOLDS)
    )
    stuck_columns: Tuple[str, ...] = DEFAULT_STUCK_COLUMNS
    stuck_min_consecutive: int = 20
    stuck_min_duration_s: int = 140
    extra_measurement_columns: Tuple[str, ...] = ()
    merge_schema: bool = False


def validate_silver_partition_columns(columns: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """Kiểm tra danh sách cột phân vùng hợp lệ của bảng cleansed.telemetry."""
    cols = tuple(c.strip() for c in columns if c and c.strip())
    if not cols:
        raise ValueError("partition_by của Silver phải chứa ít nhất một cột.")
    invalid = [c for c in cols if c not in VALID_SILVER_PARTITION_COLUMNS]
    if invalid:
        raise ValueError(
            f"Cột phân vùng Silver không hợp lệ: {invalid}. Chỉ hỗ trợ {VALID_SILVER_PARTITION_COLUMNS}."
        )
    return tuple(dict.fromkeys(cols))


def load_silver_config(config_path: str | None = None) -> SilverConfig:
    """Đọc cấu hình Silver từ YAML (nếu có)."""
    cfg = SilverConfig()
    if config_path:
        import yaml

        with open(config_path, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}

        tables = raw.get("tables", {})
        reference = raw.get("reference", {})
        streaming = raw.get("streaming", {})
        quality = raw.get("quality", {})
        schema_cfg = raw.get("schema", {})

        if "bronze_path" in tables:
            cfg.bronze_path = str(tables["bronze_path"])
        if "cleansed_path" in tables:
            cfg.cleansed_path = str(tables["cleansed_path"])
        if "rejected_path" in tables:
            cfg.rejected_path = str(tables["rejected_path"])
        if "late_path" in tables:
            cfg.late_path = str(tables["late_path"])
        if "dim_station_path" in tables:
            cfg.dim_station_path = str(tables["dim_station_path"])
        if "checkpoint_path" in tables:
            cfg.checkpoint_path = str(tables["checkpoint_path"])
        if "partition_by" in tables:
            cfg.partition_by = validate_silver_partition_columns(tables["partition_by"])

        if "simulator_config_path" in reference:
            cfg.simulator_config_path = str(reference["simulator_config_path"])
        if "auto_init_dim_station" in reference:
            cfg.auto_init_dim_station = bool(reference["auto_init_dim_station"])

        if "app_name" in streaming:
            cfg.app_name = str(streaming["app_name"])
        if "trigger_interval" in streaming:
            cfg.trigger_interval = str(streaming["trigger_interval"])
        if "available_now" in streaming:
            cfg.available_now = bool(streaming["available_now"])
        if "max_files_per_trigger" in streaming:
            cfg.max_files_per_trigger = int(streaming["max_files_per_trigger"])

        if "watermark_delay_s" in quality:
            cfg.watermark_delay_s = int(quality["watermark_delay_s"])
        if "clock_skew_enabled" in quality:
            cfg.clock_skew_enabled = bool(quality["clock_skew_enabled"])
        if "clock_skew_tolerance_s" in quality:
            cfg.clock_skew_tolerance_s = int(quality["clock_skew_tolerance_s"])
        if "physical_bounds" in quality:
            cfg.physical_bounds = {
                str(k): (float(v[0]), float(v[1]))
                for k, v in (quality["physical_bounds"] or {}).items()
            }
        if "spike_delta_thresholds" in quality:
            cfg.spike_delta_thresholds = {
                str(k): float(v)
                for k, v in (quality["spike_delta_thresholds"] or {}).items()
            }
        if "stuck_columns" in quality:
            cfg.stuck_columns = tuple(str(c) for c in (quality["stuck_columns"] or []))
        if "stuck_min_consecutive" in quality:
            cfg.stuck_min_consecutive = int(quality["stuck_min_consecutive"])
        if "stuck_min_duration_s" in quality:
            cfg.stuck_min_duration_s = int(quality["stuck_min_duration_s"])

        if "extra_measurement_columns" in schema_cfg:
            cfg.extra_measurement_columns = tuple(
                str(c).strip() for c in (schema_cfg["extra_measurement_columns"] or ()) if str(c).strip()
            )
        if "merge_schema" in schema_cfg:
            cfg.merge_schema = bool(schema_cfg["merge_schema"])

    cfg.partition_by = validate_silver_partition_columns(cfg.partition_by)
    return cfg


__all__ = [
    "DEFAULT_PHYSICAL_BOUNDS",
    "DEFAULT_SPIKE_DELTA_THRESHOLDS",
    "DEFAULT_STUCK_COLUMNS",
    "SilverConfig",
    "VALID_SILVER_PARTITION_COLUMNS",
    "load_silver_config",
    "resolve_storage_path",
    "validate_silver_partition_columns",
]
