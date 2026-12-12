"""CLI chạy 4 bộ quy tắc kiểm tra chất lượng dữ liệu (DQ) và ghi ops.dq_results."""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Sequence

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.spark_session import get_spark  # noqa: E402
from quality.config import load_dq_config  # noqa: E402
from quality.runner import SUITE_ORDER, format_dq_report, run_dq_suites  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Chạy các bộ quy tắc kiểm tra chất lượng dữ liệu (tuần 11)")
    ap.add_argument("--config", default="config/dq.yaml", help="Đường dẫn file YAML cấu hình DQ")
    ap.add_argument(
        "--suites",
        default=",".join(SUITE_ORDER),
        help="Danh sách suite cần chạy, cách nhau dấu phẩy (raw,reference,cleansed,curated)",
    )
    ap.add_argument("--sent-log", help="Đường dẫn file sent_*.jsonl dùng đối soát RAW_06")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo JSON")
    ap.add_argument("--skip-write", action="store_true", help="Không ghi kết quả vào ops.dq_results")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    ap.add_argument("--fail-on-warning", action="store_true", help="Trả mã lỗi 1 ngay cả khi chỉ có WARNING fail")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_dq_config(args.config)
    suites = [s.strip() for s in args.suites.split(",") if s.strip()]

    spark = get_spark("dq-checks", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = run_dq_suites(
            spark,
            cfg,
            suites=suites,
            sent_log_path=args.sent_log,
            write_results=not args.skip_write,
            log_ops=not args.skip_ops_log,
        )
    finally:
        spark.stop()

    print(format_dq_report(report))

    if args.output_json:
        out_dir = os.path.dirname(args.output_json)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, ensure_ascii=False)
        print(f"Da luu bao cao DQ JSON tai: {args.output_json}")

    if not report["ok"]:
        return 1
    if args.fail_on_warning and report["failed_warning"] > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
