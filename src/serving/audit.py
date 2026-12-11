"""Kiểm chứng lớp Serving: Trino (bảng, view, độ trễ truy vấn) và Grafana (datasource, dashboard, alerts)."""
from __future__ import annotations

import base64
import json
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

from .config import ServingConfig
from .sql_catalog import SERVING_VIEW_NAMES
from .trino_client import TrinoClient


def _grafana_request(cfg: ServingConfig, path: str, method: str = "GET", body: Optional[dict] = None) -> Any:
    token = base64.b64encode(f"{cfg.grafana_user}:{cfg.grafana_password}".encode("utf-8")).decode("ascii")
    headers = {
        "Authorization": f"Basic {token}",
        "Accept": "application/json",
    }
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")

    req = urllib.request.Request(f"{cfg.grafana_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20.0) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        err_text = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Grafana API {method} {path} lỗi HTTP {exc.code}: {err_text}") from exc


def audit_serving(cfg: ServingConfig, skip_grafana: bool = False) -> dict:
    """Kiểm tra toàn diện Trino và Grafana cho lớp Serving."""
    client = TrinoClient(cfg.trino_url, user=cfg.trino_user)
    trino_info = client.get_info()

    # 1. Đếm số bảng Delta đã đăng ký theo danh sách cấu hình
    tables_status: Dict[str, dict] = {}
    schemas_seen: Dict[str, set] = {}
    missing_required: List[str] = []

    for spec in cfg.tables:
        if spec.schema not in schemas_seen:
            res = client.execute(f"SHOW TABLES FROM {cfg.delta_catalog}.{spec.schema}")
            schemas_seen[spec.schema] = {str(r[0]) for r in res.rows if r}
        is_reg = spec.table in schemas_seen[spec.schema]
        row_count: Optional[int] = None
        elapsed_ms: Optional[float] = None
        if is_reg:
            cnt_res = client.execute(f"SELECT COUNT(*) FROM {cfg.delta_catalog}.{spec.full_name}")
            row_count = int(cnt_res.rows[0][0])
            elapsed_ms = cnt_res.elapsed_ms
        elif spec.required:
            missing_required.append(spec.full_name)
        tables_status[spec.full_name] = {
            "registered": is_reg,
            "required": spec.required,
            "rows": row_count,
            "query_ms": elapsed_ms,
        }

    # 2. Kiểm tra tất cả 8 view trong serving.aq
    views_status: Dict[str, dict] = {}
    empty_views: List[str] = []
    for view_name in SERVING_VIEW_NAMES:
        fq_view = f"{cfg.serving_catalog}.{cfg.serving_schema}.{view_name}"
        res = client.execute(f"SELECT COUNT(*) FROM {fq_view}")
        cnt = int(res.rows[0][0])
        views_status[view_name] = {"rows": cnt, "query_ms": res.elapsed_ms}
        if cnt == 0:
            empty_views.append(view_name)

    # 3. Kiểm tra dữ liệu đầu ra trên v_station_latest_aqi (tọa độ 5 trạm, VN_AQI)
    sample_res = client.execute(
        f"SELECT station_id, district_name, lat, lon, aqi_hour, aqi_category, aqi_color, dominant_pollutant "
        f"FROM {cfg.serving_catalog}.{cfg.serving_schema}.v_station_latest_aqi ORDER BY station_id"
    )
    latest_stations = sample_res.as_dicts()
    stations_with_coords = sum(1 for r in latest_stations if r.get("lat") is not None and r.get("lon") is not None)
    stations_with_aqi = sum(1 for r in latest_stations if r.get("aqi_hour") is not None)

    trino_ok = (
        trino_info.get("starting") is False
        and len(missing_required) == 0
        and len(empty_views) == 0
        and stations_with_coords >= 5
        and stations_with_aqi >= 1
    )

    report: Dict[str, Any] = {
        "ok": trino_ok,
        "trino": {
            "ok": trino_ok,
            "version": trino_info.get("nodeVersion", {}).get("version"),
            "starting": trino_info.get("starting"),
            "missing_required_tables": missing_required,
            "tables": tables_status,
            "empty_views": empty_views,
            "views": views_status,
            "latest_stations_count": len(latest_stations),
            "stations_with_coords": stations_with_coords,
            "stations_with_aqi": stations_with_aqi,
            "latest_stations": latest_stations,
            "sample_query_ms": sample_res.elapsed_ms,
        },
    }

    if skip_grafana:
        report["grafana"] = {"skipped": True}
        return report

    # 4. Kiểm tra Grafana health, datasource, dashboard, ds/query và 3 alert rules
    gf_health = _grafana_request(cfg, "/api/health")
    ds_info = _grafana_request(cfg, f"/api/datasources/uid/{cfg.grafana_datasource_uid}")
    ds_health = _grafana_request(cfg, f"/api/datasources/uid/{cfg.grafana_datasource_uid}/health")
    dash_resp = _grafana_request(cfg, f"/api/dashboards/uid/{cfg.grafana_dashboard_uid}")
    dash_panels = dash_resp.get("dashboard", {}).get("panels", [])

    ds_query_resp = _grafana_request(
        cfg,
        "/api/ds/query",
        method="POST",
        body={
            "from": "now-14d",
            "to": "now",
            "queries": [
                {
                    "refId": "A",
                    "datasource": {
                        "type": "trino-datasource",
                        "uid": cfg.grafana_datasource_uid,
                    },
                    "rawSQL": (
                        f"SELECT station_id, aqi_hour, lat, lon "
                        f"FROM {cfg.serving_catalog}.{cfg.serving_schema}.v_station_latest_aqi "
                        f"ORDER BY station_id"
                    ),
                }
            ],
        },
    )
    frame_a = ds_query_resp.get("results", {}).get("A", {})
    frame_error = frame_a.get("error")
    frame_rows = 0
    if frame_a.get("frames"):
        cols = frame_a["frames"][0].get("data", {}).get("values", [])
        frame_rows = len(cols[0]) if cols else 0

    prov_alerts = _grafana_request(cfg, "/api/v1/provisioning/alert-rules")
    alert_uids = [r.get("uid") for r in prov_alerts]
    rule_eval = _grafana_request(cfg, "/api/prometheus/grafana/api/v1/rules")
    eval_rules = [
        {
            "name": rule.get("name"),
            "state": rule.get("state"),
            "health": rule.get("health"),
            "lastError": rule.get("lastError"),
        }
        for grp in rule_eval.get("data", {}).get("groups", [])
        for rule in grp.get("rules", [])
    ]

    grafana_ok = (
        gf_health.get("database") == "ok"
        and ds_info.get("uid") == cfg.grafana_datasource_uid
        and str(ds_health.get("status", "")).upper() == "OK"
        and len(dash_panels) >= 8
        and frame_error is None
        and frame_rows >= 5
        and len(prov_alerts) >= 3
        and all(r.get("health") != "error" for r in eval_rules)
    )

    report["grafana"] = {
        "ok": grafana_ok,
        "database": gf_health.get("database"),
        "version": gf_health.get("version"),
        "datasource_uid": ds_info.get("uid"),
        "datasource_health": ds_health,
        "dashboard_uid": dash_resp.get("dashboard", {}).get("uid"),
        "dashboard_panels_count": len(dash_panels),
        "ds_query_rows": frame_rows,
        "ds_query_error": frame_error,
        "alert_rules_count": len(prov_alerts),
        "alert_rule_uids": alert_uids,
        "alert_eval_states": eval_rules,
    }
    report["ok"] = bool(trino_ok and grafana_ok)
    return report


def format_serving_report(report: dict) -> str:
    """Định dạng tóm tắt kết quả kiểm chứng Serving dễ đọc trên terminal."""
    lines: List[str] = []
    status_str = "KIEM CHUNG SERVING THANH CONG" if report.get("ok") else "KIEM CHUNG SERVING THAT BAI"
    lines.append(f"=== {status_str} ===")

    trino = report.get("trino", {})
    lines.append(
        f"Trino {trino.get('version')}: starting={trino.get('starting')}, "
        f"stations_with_coords={trino.get('stations_with_coords')}, "
        f"stations_with_aqi={trino.get('stations_with_aqi')}, "
        f"sample_query_ms={trino.get('sample_query_ms')}"
    )
    if trino.get("missing_required_tables"):
        lines.append(f"  Thieu bang bat buoc: {trino['missing_required_tables']}")
    if trino.get("empty_views"):
        lines.append(f"  View rong: {trino['empty_views']}")
    for vname, info in trino.get("views", {}).items():
        lines.append(f"  - view {vname}: {info['rows']} dong ({info['query_ms']} ms)")

    gf = report.get("grafana", {})
    if not gf.get("skipped"):
        lines.append(
            f"Grafana {gf.get('version')}: db={gf.get('database')}, "
            f"ds_health={gf.get('datasource_health', {}).get('status')}, "
            f"panels={gf.get('dashboard_panels_count')}, "
            f"ds_query_rows={gf.get('ds_query_rows')}, "
            f"alerts={gf.get('alert_rules_count')}"
        )
        for st in gf.get("alert_eval_states", []):
            lines.append(
                f"  - alert '{st.get('name')}': state={st.get('state')}, health={st.get('health')}"
            )
    return "\n".join(lines)
