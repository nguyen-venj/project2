"""Kiểm chứng chất lượng và tính toàn vẹn dữ liệu tầng Silver (Cleansed & Quarantine).

Chạy (trong container spark):
  docker compose exec spark python scripts/ops/verify_silver.py

Mã thoát 0 nếu không trùng khóa (station_id, event_time), không thiếu khóa, không có trạm lạ và không lọt giá trị Q5.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

SRC_DIR = str(Path(__file__).resolve().parents[2] / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from lakehouse.spark_session import get_spark  # noqa: E402
from silver.audit import audit_silver_tables, format_silver_report  # noqa: E402
from silver.config import load_silver_config  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Kiểm chứng chất lượng các bảng tầng Silver và Quarantine")
    ap.add_argument("--config", default="config/silver.yaml", help="Đường dẫn file YAML cấu hình Silver")
    ap.add_argument("--cleansed-path", help="Đường dẫn bảng Delta cleansed.telemetry")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo JSON chi tiết")
    args = ap.parse_args()

    cfg = load_silver_config(args.config)
    if args.cleansed_path:
        cfg.cleansed_path = args.cleansed_path

    spark = get_spark("verify-silver", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = audit_silver_tables(spark, cfg)
    finally:
        spark.stop()

    print(format_silver_report(report))

    if args.output_json:
        out_dir = os.path.dirname(args.output_json)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, ensure_ascii=False)
        print(f"Da luu bao cao chi tiet tai: {args.output_json}")

    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
