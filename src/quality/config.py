"""Cấu hình kiểm tra chất lượng dữ liệu (DQ) và giám sát pipeline (tuần 11)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, Tuple

from ingestion.config import resolve_storage_path

DEFAULT_SUITE_SEVERITIES: Dict[str, str] = {
    "RAW_01": "CRITICAL",
    "RAW_02": "CRITICAL",
    "RAW_03": "CRITICAL",
    "RAW_04": "CRITICAL",
    "RAW_05": "WARNING",
    "RAW_06": "CRITICAL",
    "REF_01": "CRITICAL",
    "REF_02": "CRITICAL",
    "REF_03": "CRITICAL",
    "REF_04": "CRITICAL",
    "REF_05": "CRITICAL",
    "CLN_01": "CRITICAL",
    "CLN_02": "CRITICAL",
    "CLN_03": "CRITICAL",
    "CLN_04": "CRITICAL",
    "CLN_05": "CRITICAL",
    "CLN_06": "CRITICAL",
    "CLN_07": "WARNING",
    "CLN_08": "CRITICAL",
    "CUR_01": "CRITICAL",
    "CUR_02": "CRITICAL",
    "CUR_03": "CRITICAL",
    "CUR_04": "WARNING",
    "CUR_05": "CRITICAL",
    "CUR_06": "CRITICAL",
    "CUR_07": "CRITICAL",
    "CUR_08": "CRITICAL",
    "CUR_09": "CRITICAL",
}


@dataclass
class DQConfig:
    """Tham số cấu hình cho bộ kiểm tra chất lượng dữ liệu và giám sát pipeline."""

    bronze_path: str = "raw/telemetry"
    cleansed_path: str = "cleansed/telemetry"
    rejected_path: str = "quarantine/telemetry_rejected"
    late_path: str = "quarantine/telemetry_late"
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
    ops_dq_results_path: str = "ops/dq_results"
    ops_pipeline_metrics_path: str = "ops/pipeline_metrics"

    kafka_bootstrap: str = "kafka:9092"
    kafka_topic: str = "aq.telemetry.raw"

    silver_config_path: str = "config/silver.yaml"
    gold_config_path: str = "config/gold.yaml"
    sent_log_glob: str = "data/sent_log/sent_*.jsonl"

    raw_min_json_parseable_pct: float = 95.0
    cleansed_min_aqi_eligible_pct: float = 80.0
    cleansed_min_ok_pct: float = 70.0
    curated_hourly_min_valid_aqi_pct: float = 50.0
    hanoi_lat_bounds: Tuple[float, float] = (20.5, 21.5)
    hanoi_lon_bounds: Tuple[float, float] = (105.2, 106.2)

    ingest_latency_p95_warn_s: float = 30.0
    silver_latency_p95_warn_s: float = 30.0
    hourly_e2e_latency_p95_warn_min: float = 20.0
    kafka_lag_warn_messages: int = 1000
    kafka_lag_crit_messages: int = 10000
    station_offline_minutes: float = 5.0
    small_files_warn_count: int = 100
    small_files_crit_count: int = 500
    table_freshness_warn_minutes: float = 60.0

    rule_severities: Dict[str, str] = field(default_factory=lambda: dict(DEFAULT_SUITE_SEVERITIES))

    def severity_for(self, rule_id: str, default: str = "CRITICAL") -> str:
        return str(self.rule_severities.get(rule_id, default)).upper()


def load_dq_config(config_path: str | None = None) -> DQConfig:
    """Đọc cấu hình DQ & Monitoring từ YAML (nếu có) và áp dụng biến môi trường."""
    cfg = DQConfig()
    if config_path:
        import yaml

        with open(config_path, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}

        tables = raw.get("tables", {})
        for attr in (
            "bronze_path",
            "cleansed_path",
            "rejected_path",
            "late_path",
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
            "ops_dq_results_path",
            "ops_pipeline_metrics_path",
        ):
            if attr in tables and tables[attr] is not None:
                setattr(cfg, attr, str(tables[attr]))

        kafka = raw.get("kafka", {})
        if "bootstrap_servers" in kafka and kafka["bootstrap_servers"]:
            cfg.kafka_bootstrap = str(kafka["bootstrap_servers"])
        if "topic" in kafka and kafka["topic"]:
            cfg.kafka_topic = str(kafka["topic"])

        for attr in ("silver_config_path", "gold_config_path", "sent_log_glob"):
            if attr in raw and raw[attr] is not None:
                setattr(cfg, attr, str(raw[attr]))

        thresholds = raw.get("thresholds", {})
        for attr in (
            "raw_min_json_parseable_pct",
            "cleansed_min_aqi_eligible_pct",
            "cleansed_min_ok_pct",
            "curated_hourly_min_valid_aqi_pct",
            "ingest_latency_p95_warn_s",
            "silver_latency_p95_warn_s",
            "hourly_e2e_latency_p95_warn_min",
            "station_offline_minutes",
            "table_freshness_warn_minutes",
        ):
            if attr in thresholds and thresholds[attr] is not None:
                setattr(cfg, attr, float(thresholds[attr]))

        for attr in ("kafka_lag_warn_messages", "kafka_lag_crit_messages", "small_files_warn_count", "small_files_crit_count"):
            if attr in thresholds and thresholds[attr] is not None:
                setattr(cfg, attr, int(thresholds[attr]))

        if "hanoi_lat_bounds" in thresholds and thresholds["hanoi_lat_bounds"] is not None:
            lo, hi = thresholds["hanoi_lat_bounds"]
            cfg.hanoi_lat_bounds = (float(lo), float(hi))
        if "hanoi_lon_bounds" in thresholds and thresholds["hanoi_lon_bounds"] is not None:
            lo, hi = thresholds["hanoi_lon_bounds"]
            cfg.hanoi_lon_bounds = (float(lo), float(hi))

        suites = raw.get("suites", {})
        for suite_cfg in suites.values():
            for rule in suite_cfg.get("rules", []):
                rid = rule.get("rule_id")
                sev = rule.get("severity")
                if rid and sev:
                    cfg.rule_severities[str(rid)] = str(sev).upper()

    env_bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    if env_bootstrap:
        cfg.kafka_bootstrap = env_bootstrap

    return cfg


__all__ = [
    "DEFAULT_SUITE_SEVERITIES",
    "DQConfig",
    "load_dq_config",
    "resolve_storage_path",
]
