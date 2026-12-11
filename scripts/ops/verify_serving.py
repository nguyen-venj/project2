"""Kiểm chứng lớp Serving (Trino SQL & Grafana Dashboard/Alerting).

Chạy trong container spark:
  docker compose exec spark python scripts/ops/verify_serving.py --config config/serving.yaml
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

from serving.audit import audit_serving, format_serving_report  # noqa: E402
from serving.config import load_serving_config  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Kiểm chứng lớp Serving (Trino & Grafana)")
    ap.add_argument("--config", default="config/serving.yaml", help="Đường dẫn file YAML cấu hình Serving")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo JSON chi tiết")
    ap.add_argument("--skip-grafana", action="store_true", help="Chỉ kiểm chứng Trino, bỏ qua Grafana")
    args = ap.parse_args()

    cfg = load_serving_config(args.config)
    report = audit_serving(cfg, skip_grafana=args.skip_grafana)
    print(format_serving_report(report))

    if args.output_json:
        out_dir = os.path.dirname(args.output_json)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, ensure_ascii=False, default=str)
        print(f"Da luu bao cao chi tiet tai: {args.output_json}")

    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
