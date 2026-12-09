"""Kiểm chứng chất lượng và tính nhất quán tầng Gold (Reference, Curated, Ops).

Chạy trong container spark:
  docker compose exec spark python scripts/ops/verify_gold.py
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

from gold.audit import audit_gold_tables, format_gold_report  # noqa: E402
from gold.config import load_gold_config  # noqa: E402
from lakehouse.spark_session import get_spark  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Kiểm chứng chất lượng các bảng tầng Gold")
    ap.add_argument("--config", default="config/gold.yaml", help="Đường dẫn file YAML cấu hình Gold")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo JSON chi tiết")
    args = ap.parse_args()

    cfg = load_gold_config(args.config)
    spark = get_spark("verify-gold", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = audit_gold_tables(spark, cfg)
    finally:
        spark.stop()

    print(format_gold_report(report))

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
