"""Đối soát: các gói bộ giả lập đã gửi (nhật ký JSONL) với các gói đã lưu ở bảng Delta Bronze.

Chạy (trong container spark):
  docker compose exec spark python scripts/ops/reconcile_bronze.py --sent-log data/sent_log/sent_<run>.jsonl

Mã thoát 0 nếu không thiếu gói nào, không trùng khóa tự nhiên (stream, partition, offset) và đủ metadata; ngược lại trả về 1.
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

from ingestion.reconcile import format_report, reconcile_bronze_table  # noqa: E402
from lakehouse.spark_session import get_spark  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Đối soát nhật ký gửi với bảng Delta tầng Bronze")
    ap.add_argument("--sent-log", required=True, help="Đường dẫn file sent_<run>.jsonl")
    ap.add_argument("--table-path", default="raw/telemetry", help="Đường dẫn bảng Delta Bronze")
    ap.add_argument("--start-date", help="Lọc ingest_date >= YYYY-MM-DD")
    ap.add_argument("--end-date", help="Lọc ingest_date <= YYYY-MM-DD")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo JSON chi tiết")
    args = ap.parse_args()

    spark = get_spark("reconcile-bronze", with_kafka=False, driver_memory="1g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = reconcile_bronze_table(
            spark,
            sent_log_path=args.sent_log,
            table_path=args.table_path,
            start_date=args.start_date,
            end_date=args.end_date,
        )
    finally:
        spark.stop()

    print(format_report(report))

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
