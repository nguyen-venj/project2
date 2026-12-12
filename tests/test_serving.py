"""Kiểm thử tự động cho lớp Serving (cấu hình, Trino client, DDL/views và Grafana provisioning)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import yaml

SRC_DIR = str(Path(__file__).resolve().parents[1] / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from serving.config import load_serving_config  # noqa: E402
from serving.sql_catalog import (  # noqa: E402
    SERVING_VIEW_NAMES,
    build_register_table_sql,
    build_schema_ddls,
    build_view_ddls,
)
from serving.trino_client import TrinoClient, TrinoQueryError  # noqa: E402

ROOT_DIR = Path(__file__).resolve().parents[1]


def test_load_serving_config_and_env_override(monkeypatch) -> None:
    cfg = load_serving_config(str(ROOT_DIR / "config" / "serving.yaml"))
    assert cfg.trino_host == "trino"
    assert cfg.trino_port == 8080
    assert len(cfg.tables) == 16
    assert cfg.aqi_unhealthy_threshold == 101
    assert cfg.station_offline_minutes == 5
    assert cfg.hourly_latency_minutes == 20

    monkeypatch.setenv("TRINO_HOST", "localhost")
    monkeypatch.setenv("TRINO_PORT", "8081")
    monkeypatch.setenv("S3_BUCKET", "custom-bucket")
    monkeypatch.setenv("GRAFANA_URL", "http://localhost:3000/")
    cfg_env = load_serving_config(str(ROOT_DIR / "config" / "serving.yaml"))
    assert cfg_env.trino_url == "http://localhost:8081"
    assert cfg_env.grafana_url == "http://localhost:3000"
    assert cfg_env.tables[0].s3_uri(cfg_env.s3_bucket) == "s3://custom-bucket/raw/telemetry"


def test_sql_catalog_ddls_and_views() -> None:
    cfg = load_serving_config(str(ROOT_DIR / "config" / "serving.yaml"))
    schema_ddls = build_schema_ddls(cfg)
    assert len(schema_ddls) == 7  # 6 schema delta + 1 schema serving.aq
    assert "CREATE SCHEMA IF NOT EXISTS delta.curated" in schema_ddls
    assert "CREATE SCHEMA IF NOT EXISTS serving.aq" in schema_ddls

    reg_sql = build_register_table_sql(cfg, cfg.tables[9])
    assert "delta.system.register_table" in reg_sql
    assert "s3://lakehouse/curated/fact_aq_hourly" in reg_sql

    views = build_view_ddls(cfg)
    assert tuple(views.keys()) == SERVING_VIEW_NAMES
    assert len(views) == 10
    assert "quarantine.telemetry_rejected" in views["v_data_quality_summary"]
    assert "quarantine.telemetry_late" in views["v_data_quality_summary"]
    assert "ops.dq_results" in views["v_dq_results_latest"]
    assert "ops.pipeline_metrics" in views["v_pipeline_metrics_latest"]

    # Khi thiếu bảng quarantine/ops tùy chọn, view vẫn sinh SQL hợp lệ
    views_no_q = build_view_ddls(cfg, registered_tables=["cleansed.telemetry"])
    assert "quarantine.telemetry_rejected" not in views_no_q["v_data_quality_summary"]
    assert "cleansed.telemetry" in views_no_q["v_data_quality_summary"]
    assert "WHERE 1 = 0" in views_no_q["v_dq_results_latest"]


def test_trino_client_pagination_and_error(monkeypatch) -> None:
    responses = [
        {
            "id": "q_123",
            "columns": [{"name": "station_id"}, {"name": "aqi_hour"}],
            "data": [["ST01", 55]],
            "nextUri": "http://trino:8080/v1/statement/executing/q_123/1",
        },
        {
            "id": "q_123",
            "columns": [{"name": "station_id"}, {"name": "aqi_hour"}],
            "data": [["ST02", 62]],
        },
    ]
    calls = []

    def fake_fetch(self, req):
        calls.append((req.get_method(), req.full_url))
        return responses.pop(0)

    monkeypatch.setattr(TrinoClient, "_fetch_json", fake_fetch)
    client = TrinoClient("http://trino:8080")
    res = client.execute("SELECT station_id, aqi_hour FROM serving.aq.v_station_latest_aqi")
    assert res.query_id == "q_123"
    assert res.columns == ["station_id", "aqi_hour"]
    assert res.as_dicts() == [
        {"station_id": "ST01", "aqi_hour": 55},
        {"station_id": "ST02", "aqi_hour": 62},
    ]
    assert calls == [
        ("POST", "http://trino:8080/v1/statement"),
        ("GET", "http://trino:8080/v1/statement/executing/q_123/1"),
    ]

    def fake_error(self, req):
        return {
            "id": "q_err",
            "error": {"message": "Table does not exist", "errorName": "TABLE_NOT_FOUND"},
        }

    monkeypatch.setattr(TrinoClient, "_fetch_json", fake_error)
    try:
        client.execute("SELECT * FROM missing")
    except TrinoQueryError as exc:
        assert exc.error_name == "TABLE_NOT_FOUND"
        assert "Table does not exist" in str(exc)
    else:
        raise AssertionError("Phải ném TrinoQueryError khi Trino trả về error")


def test_trino_config_files_present_and_memory_capped() -> None:
    trino_etc = ROOT_DIR / "docker" / "trino" / "etc"
    jvm_cfg = (trino_etc / "jvm.config").read_text(encoding="utf-8")
    assert "-Xmx512m" in jvm_cfg

    node_cfg = (trino_etc / "node.properties").read_text(encoding="utf-8")
    assert "node.environment=lakehouse" in node_cfg

    core_cfg = (trino_etc / "config.properties").read_text(encoding="utf-8")
    assert "query.max-memory=192MB" in core_cfg

    delta_cfg = (trino_etc / "catalog" / "delta.properties").read_text(encoding="utf-8")
    assert "connector.name=delta_lake" in delta_cfg
    assert "delta.register-table-procedure.enabled=true" in delta_cfg
    assert "s3.path-style-access=true" in delta_cfg

    serving_cfg = (trino_etc / "catalog" / "serving.properties").read_text(encoding="utf-8")
    assert "connector.name=hive" in serving_cfg
    assert "hive.metastore=file" in serving_cfg


def test_grafana_provisioning_files_valid() -> None:
    gf_dir = ROOT_DIR / "docker" / "grafana"
    ds = yaml.safe_load((gf_dir / "provisioning" / "datasources" / "trino.yaml").read_text(encoding="utf-8"))
    assert ds["datasources"][0]["uid"] == "trino-lakehouse"
    assert ds["datasources"][0]["type"] == "trino-datasource"

    dash = json.loads((gf_dir / "dashboards" / "air_quality_lakehouse.json").read_text(encoding="utf-8"))
    assert dash["uid"] == "lakehouse-aq-overview"
    # Kiểm tra cấu trúc dashboard nâng cấp (4 bộ lọc, 5 KPI cards, 4 nhóm panel, 6 màu VN_AQI)
    var_names = {v["name"] for v in dash.get("templating", {}).get("list", [])}
    assert {"station", "district", "completeness", "aqi_category"}.issubset(var_names)

    panel_types = {p.get("type") for p in dash.get("panels", [])}
    assert {"geomap", "stat", "timeseries", "table", "bargauge", "alertlist"}.issubset(panel_types)
    panel_ids = {p.get("id") for p in dash.get("panels", [])}
    assert {101, 102, 103, 104, 105, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}.issubset(panel_ids)

    weather_panel = next(p for p in dash["panels"] if p.get("id") == 7)
    assert "VN_AQI" in weather_panel["targets"][0]["rawSQL"]

    dash_text = json.dumps(dash)
    for color_hex in ("#00E400", "#FFFF00", "#FF7E00", "#FF0000", "#8F3F97", "#7E0023"):
        assert color_hex in dash_text

    alerts = yaml.safe_load((gf_dir / "provisioning" / "alerting" / "alert_rules.yaml").read_text(encoding="utf-8"))
    if alerts.get("groups"):
        rules = alerts["groups"][0]["rules"]
        assert len(rules) == 5
        uids = {r["uid"] for r in rules}
        assert uids == {
            "aq-high-hourly-aqi",
            "aq-station-offline-5m",
            "aq-hourly-latency-high",
            "aq-dq-critical-failure",
            "aq-small-files-high",
        }
