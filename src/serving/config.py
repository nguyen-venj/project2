"""Đọc cấu hình lớp Serving (Trino & Grafana) từ YAML và biến môi trường."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import List, Optional

import yaml


@dataclass(frozen=True)
class TableSpec:
    schema: str
    table: str
    path: str
    required: bool = True

    @property
    def full_name(self) -> str:
        return f"{self.schema}.{self.table}"

    def s3_uri(self, bucket: str) -> str:
        clean_path = self.path.lstrip("/")
        return f"s3://{bucket}/{clean_path}"


@dataclass(frozen=True)
class ServingConfig:
    trino_host: str = "trino"
    trino_port: int = 8080
    trino_user: str = "serving_admin"
    delta_catalog: str = "delta"
    serving_catalog: str = "serving"
    serving_schema: str = "aq"
    s3_bucket: str = "lakehouse"

    grafana_url: str = "http://grafana:3000"
    grafana_user: str = "admin"
    grafana_password: str = "admin"
    grafana_datasource_uid: str = "trino-lakehouse"
    grafana_dashboard_uid: str = "lakehouse-aq-overview"

    aqi_unhealthy_threshold: int = 101
    station_offline_minutes: int = 5
    hourly_latency_minutes: int = 20

    tables: List[TableSpec] = field(default_factory=list)

    @property
    def trino_url(self) -> str:
        return f"http://{self.trino_host}:{self.trino_port}"


def load_serving_config(path: Optional[str] = "config/serving.yaml") -> ServingConfig:
    """Nạp cấu hình Serving từ file YAML và cho phép ghi đè bằng biến môi trường."""
    raw: dict = {}
    if path:
        with open(path, encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}

    trino = raw.get("trino", {})
    grafana = raw.get("grafana", {})
    alerts = raw.get("alerts", {})
    raw_tables = raw.get("tables", [])

    tables = [
        TableSpec(
            schema=str(item["schema"]),
            table=str(item["table"]),
            path=str(item["path"]),
            required=bool(item.get("required", True)),
        )
        for item in raw_tables
    ]

    return ServingConfig(
        trino_host=os.environ.get("TRINO_HOST", str(trino.get("host", "trino"))),
        trino_port=int(os.environ.get("TRINO_PORT", trino.get("port", 8080))),
        trino_user=os.environ.get("TRINO_USER", str(trino.get("user", "serving_admin"))),
        delta_catalog=str(trino.get("delta_catalog", "delta")),
        serving_catalog=str(trino.get("serving_catalog", "serving")),
        serving_schema=str(trino.get("serving_schema", "aq")),
        s3_bucket=os.environ.get("S3_BUCKET", str(trino.get("s3_bucket", "lakehouse"))),
        grafana_url=os.environ.get("GRAFANA_URL", str(grafana.get("url", "http://grafana:3000"))).rstrip("/"),
        grafana_user=os.environ.get("GRAFANA_ADMIN_USER", str(grafana.get("user", "admin"))),
        grafana_password=os.environ.get("GRAFANA_ADMIN_PASSWORD", str(grafana.get("password", "admin"))),
        grafana_datasource_uid=str(grafana.get("datasource_uid", "trino-lakehouse")),
        grafana_dashboard_uid=str(grafana.get("dashboard_uid", "lakehouse-aq-overview")),
        aqi_unhealthy_threshold=int(alerts.get("aqi_unhealthy_threshold", 101)),
        station_offline_minutes=int(alerts.get("station_offline_minutes", 5)),
        hourly_latency_minutes=int(alerts.get("hourly_latency_minutes", 20)),
        tables=tables,
    )
