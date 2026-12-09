"""Khởi tạo đầy đủ 5 bảng vùng Reference (dim_station, dim_district, dim_time, dim_date, dim_aqi_breakpoint).

Chạy trong container spark:
  docker compose exec spark python scripts/ops/init_reference.py
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

SRC_DIR = str(Path(__file__).resolve().parents[2] / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from gold.config import load_gold_config  # noqa: E402
from gold.ops_log import log_pipeline_run  # noqa: E402
from gold.reference import init_all_reference_tables  # noqa: E402
from lakehouse.spark_session import get_spark  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Khởi tạo 5 bảng chiều vùng Reference trong Delta Lake")
    ap.add_argument("--config", default="config/gold.yaml", help="Đường dẫn file YAML cấu hình Gold")
    ap.add_argument("--extra-stations", type=int, default=0, help="Tổng số trạm cần sinh nếu mở rộng (>5)")
    ap.add_argument("--no-overwrite", action="store_true", help="Chỉ tạo bảng còn thiếu, không ghi đè bảng đã có")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    args = ap.parse_args()

    cfg = load_gold_config(args.config)
    started = datetime.now(timezone.utc)
    spark = get_spark("init-reference", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        res = init_all_reference_tables(
            spark,
            cfg,
            overwrite=not args.no_overwrite,
            extra_stations=args.extra_stations,
        )
        if not args.skip_ops_log:
            total_rows = sum(v["rows"] for v in res.values())
            log_pipeline_run(
                spark,
                cfg.ops_run_log_path,
                pipeline_name="init_reference",
                status="SUCCESS",
                started_at=started,
                rows_in=total_rows,
                rows_out=total_rows,
                code_version=cfg.code_version,
                message=f"overwrite={not args.no_overwrite}, extra_stations={args.extra_stations}",
            )
    finally:
        spark.stop()

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
