"""Gói phục vụ truy vấn SQL (Trino) và kiểm chứng Dashboard/Alerting (Grafana)."""

from .audit import audit_serving, format_serving_report
from .bootstrap import bootstrap_serving
from .config import ServingConfig, TableSpec, load_serving_config
from .sql_catalog import SERVING_VIEW_NAMES, build_register_table_sql, build_schema_ddls, build_view_ddls
from .trino_client import TrinoClient, TrinoQueryError, TrinoResult

__all__ = [
    "SERVING_VIEW_NAMES",
    "ServingConfig",
    "TableSpec",
    "TrinoClient",
    "TrinoQueryError",
    "TrinoResult",
    "audit_serving",
    "bootstrap_serving",
    "build_register_table_sql",
    "build_schema_ddls",
    "build_view_ddls",
    "format_serving_report",
    "load_serving_config",
]
