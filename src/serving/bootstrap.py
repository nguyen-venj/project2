"""Khởi tạo schema, đăng ký bảng Delta Lake và tạo các view phục vụ trên Trino."""
from __future__ import annotations

from typing import Dict, List, Set

from .config import ServingConfig
from .sql_catalog import build_register_table_sql, build_schema_ddls, build_view_ddls
from .trino_client import TrinoClient, TrinoQueryError


def _list_existing_tables(client: TrinoClient, catalog: str, schema: str) -> Set[str]:
    res = client.execute(f"SHOW TABLES FROM {catalog}.{schema}")
    return {str(row[0]) for row in res.rows if row}


def bootstrap_serving(cfg: ServingConfig, wait_timeout_s: float = 120.0) -> dict:
    """Chờ Trino sẵn sàng, đăng ký 14 bảng Delta và tạo 8 view phục vụ."""
    client = TrinoClient(cfg.trino_url, user=cfg.trino_user)
    info = client.wait_until_ready(timeout_s=wait_timeout_s)

    for ddl in build_schema_ddls(cfg):
        client.execute(ddl)

    existing_by_schema: Dict[str, Set[str]] = {}
    registered: List[str] = []
    skipped_existing: List[str] = []
    missing_optional: List[str] = []

    for spec in cfg.tables:
        if spec.schema not in existing_by_schema:
            existing_by_schema[spec.schema] = _list_existing_tables(client, cfg.delta_catalog, spec.schema)
        if spec.table in existing_by_schema[spec.schema]:
            skipped_existing.append(spec.full_name)
            continue

        sql = build_register_table_sql(cfg, spec)
        try:
            client.execute(sql)
            registered.append(spec.full_name)
            existing_by_schema[spec.schema].add(spec.table)
        except TrinoQueryError as exc:
            if not spec.required:
                missing_optional.append(f"{spec.full_name} ({exc})")
                continue
            raise

    active_tables = sorted(
        f"{sch}.{tbl}"
        for sch, tbls in existing_by_schema.items()
        for tbl in tbls
    )
    view_ddls = build_view_ddls(cfg, registered_tables=active_tables)
    created_views: List[str] = []
    for name, view_sql in view_ddls.items():
        client.execute(view_sql)
        created_views.append(f"{cfg.serving_catalog}.{cfg.serving_schema}.{name}")

    return {
        "trino_version": info.get("nodeVersion", {}).get("version"),
        "registered_new": registered,
        "already_registered": skipped_existing,
        "missing_optional": missing_optional,
        "total_active_tables": len(active_tables),
        "views_created": created_views,
    }
