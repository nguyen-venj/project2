"""Cấu hình tầng Gold (Curated, Reference, Ops) và các pipeline P3, P4, P5, P6 (tuần 9)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional, Tuple

from ingestion.config import resolve_storage_path

DEFAULT_MAINTENANCE_TABLES: Tuple[str, ...] = (
    "raw/telemetry",
    "cleansed/telemetry",
    "quarantine/telemetry_rejected",
    "quarantine/telemetry_late",
    "curated/fact_aq_hourly",
    "curated/fact_aq_daily",
    "curated/agg_district_hourly",
    "curated/agg_district_daily",
    "ops/pipeline_run_log",
    "ops/dq_results",
    "ops/pipeline_metrics",
)


@dataclass
class GoldConfig:
    """Tham số cấu hình cho vùng Reference, Curated, Ops và bảo trì bảng Delta."""

    cleansed_path: str = "cleansed/telemetry"
    late_path: str = "quarantine/telemetry_late"
    rejected_path: str = "quarantine/telemetry_rejected"
    bronze_path: str = "raw/telemetry"

    dim_station_path: str = "ref/dim_station"
    dim_district_path: str = "ref/dim_district"
    dim_time_path: str = "ref/dim_time"
    dim_date_path: str = "ref/dim_date"
    dim_aqi_breakpoint_path: str = "ref/dim_aqi_breakpoint"

    fact_hourly_path: str = "curated/fact_aq_hourly"
    fact_daily_path: str = "curated/fact_aq_daily"
    agg_district_hourly_path: str = "curated/agg_district_hourly"
    agg_district_daily_path: str = "curated/agg_district_daily"
    ops_run_log_path: str = "ops/pipeline_run_log"

    simulator_config_path: str = "config/simulator.yaml"
    dim_date_start: str = "2025-01-01"
    dim_date_end: str = "2027-12-31"

    timezone: str = "Asia/Ho_Chi_Minh"
    utc_offset_hours: int = 7
    default_interval_s: float = 5.0
    hourly_min_valid_ratio: float = 0.75
    rolling_8h_min_hours: int = 6
    daily_min_hours: int = 18
    watermark_delay_s: int = 600
    trend_delta_threshold: int = 5
    code_version: str = "week09-mvp"

    vacuum_retention_hours: int = 168
    run_vacuum: bool = False
    maintenance_tables: Tuple[str, ...] = field(default_factory=lambda: DEFAULT_MAINTENANCE_TABLES)

    def expected_count_for(self, interval_s: Optional[float] = None) -> int:
        """Số mẫu kỳ vọng trong một giờ ứng với chu kỳ lấy mẫu (mặc định 5s -> 720)."""
        dt = float(interval_s if interval_s is not None else self.default_interval_s)
        if dt <= 0:
            raise ValueError(f"interval_s phải > 0, nhận {dt}")
        return max(1, round(3600.0 / dt))


def load_gold_config(config_path: str | None = None) -> GoldConfig:
    """Đọc cấu hình tầng Gold từ YAML (nếu có)."""
    cfg = GoldConfig()
    if config_path:
        import yaml

        with open(config_path, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}

        tables = raw.get("tables", {})
        reference = raw.get("reference", {})
        agg = raw.get("aggregation", {})
        maint = raw.get("maintenance", {})

        for attr in (
            "cleansed_path",
            "late_path",
            "rejected_path",
            "bronze_path",
            "dim_station_path",
            "dim_district_path",
            "dim_time_path",
            "dim_date_path",
            "dim_aqi_breakpoint_path",
            "fact_hourly_path",
            "fact_daily_path",
            "agg_district_hourly_path",
            "agg_district_daily_path",
            "ops_run_log_path",
        ):
            if attr in tables and tables[attr] is not None:
                setattr(cfg, attr, str(tables[attr]))

        if "simulator_config_path" in reference:
            cfg.simulator_config_path = str(reference["simulator_config_path"])
        if "dim_date_start" in reference:
            cfg.dim_date_start = str(reference["dim_date_start"])
        if "dim_date_end" in reference:
            cfg.dim_date_end = str(reference["dim_date_end"])

        if "timezone" in agg:
            cfg.timezone = str(agg["timezone"])
        if "utc_offset_hours" in agg:
            cfg.utc_offset_hours = int(agg["utc_offset_hours"])
        if "default_interval_s" in agg:
            cfg.default_interval_s = float(agg["default_interval_s"])
        if "hourly_min_valid_ratio" in agg:
            cfg.hourly_min_valid_ratio = float(agg["hourly_min_valid_ratio"])
        if "rolling_8h_min_hours" in agg:
            cfg.rolling_8h_min_hours = int(agg["rolling_8h_min_hours"])
        if "daily_min_hours" in agg:
            cfg.daily_min_hours = int(agg["daily_min_hours"])
        if "watermark_delay_s" in agg:
            cfg.watermark_delay_s = int(agg["watermark_delay_s"])
        if "trend_delta_threshold" in agg:
            cfg.trend_delta_threshold = int(agg["trend_delta_threshold"])
        if "code_version" in agg:
            cfg.code_version = str(agg["code_version"])

        if "vacuum_retention_hours" in maint:
            cfg.vacuum_retention_hours = int(maint["vacuum_retention_hours"])
        if "run_vacuum" in maint:
            cfg.run_vacuum = bool(maint["run_vacuum"])
        if "tables" in maint and maint["tables"] is not None:
            cfg.maintenance_tables = tuple(str(t) for t in maint["tables"] if str(t).strip())

    return cfg


__all__ = [
    "DEFAULT_MAINTENANCE_TABLES",
    "GoldConfig",
    "load_gold_config",
    "resolve_storage_path",
]
