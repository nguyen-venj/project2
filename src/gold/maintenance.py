"""Pipeline P6 (table_maintenance): compaction và dọn file cũ (VACUUM) cho các bảng Delta."""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from typing import Dict, Optional, Sequence

from .config import GoldConfig, load_gold_config, resolve_storage_path
from .ops_log import log_pipeline_run


def _table_file_stats(spark, table_uri: str) -> Dict[str, int]:
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{table_uri}`").select("numFiles", "sizeInBytes").collect()[0]
    return {
        "num_files": int(detail["numFiles"] or 0),
        "size_bytes": int(detail["sizeInBytes"] or 0),
    }


def run_table_maintenance(
    spark,
    cfg: GoldConfig,
    tables: Optional[Sequence[str]] = None,
    run_vacuum: Optional[bool] = None,
    retention_hours: Optional[int] = None,
    skip_ops_log: bool = False,
) -> dict:
    """Chạy Delta OPTIMIZE (compaction) và tùy chọn VACUUM trên danh sách bảng mục tiêu."""
    from delta.tables import DeltaTable

    started_at = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    target_tables = tuple(tables) if tables is not None else cfg.maintenance_tables
    do_vacuum = cfg.run_vacuum if run_vacuum is None else bool(run_vacuum)
    ret_h = cfg.vacuum_retention_hours if retention_hours is None else int(retention_hours)

    report: Dict[str, dict] = {}
    compacted_count = 0

    for rel_path in target_tables:
        uri = resolve_storage_path(rel_path)
        if not DeltaTable.isDeltaTable(spark, uri):
            report[rel_path] = {"uri": uri, "status": "MISSING"}
            continue

        before = _table_file_stats(spark, uri)
        dt = DeltaTable.forPath(spark, uri)
        dt.optimize().executeCompaction()
        if do_vacuum:
            dt.vacuum(retentionHours=float(ret_h))
        after = _table_file_stats(spark, uri)
        compacted_count += 1

        report[rel_path] = {
            "uri": uri,
            "status": "OPTIMIZED",
            "before_files": before["num_files"],
            "before_bytes": before["size_bytes"],
            "after_files": after["num_files"],
            "after_bytes": after["size_bytes"],
            "vacuum_executed": do_vacuum,
        }

    if not skip_ops_log:
        log_pipeline_run(
            spark,
            cfg.ops_run_log_path,
            pipeline_name="table_maintenance",
            status="SUCCESS",
            started_at=started_at,
            rows_in=len(target_tables),
            rows_out=compacted_count,
            code_version=cfg.code_version,
            message=f"optimized_tables={compacted_count}/{len(target_tables)}, vacuum={do_vacuum}",
            run_id=run_id,
        )

    return {
        "run_id": run_id,
        "status": "SUCCESS",
        "optimized_tables": compacted_count,
        "tables": report,
    }


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Pipeline P6: compaction và dọn file cũ cho các bảng Delta")
    ap.add_argument("--config", default="config/gold.yaml", help="Đường dẫn file YAML cấu hình Gold")
    ap.add_argument("--tables", help="Danh sách bảng cần bảo trì, cách nhau dấu phẩy")
    ap.add_argument("--vacuum", action="store_true", help="Chạy thêm VACUUM sau OPTIMIZE")
    ap.add_argument("--retention-hours", type=int, help="Thời gian giữ file lịch sử khi VACUUM (giờ)")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    from lakehouse.spark_session import get_spark

    args = parse_args(argv)
    cfg = load_gold_config(args.config)
    tables = [t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else None

    spark = get_spark("p6-table-maintenance", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        res = run_table_maintenance(
            spark,
            cfg,
            tables=tables,
            run_vacuum=True if args.vacuum else None,
            retention_hours=args.retention_hours,
            skip_ops_log=args.skip_ops_log,
        )
    finally:
        spark.stop()

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
