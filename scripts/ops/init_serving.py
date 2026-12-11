"""Khởi tạo schema, đăng ký bảng Delta Lake và tạo các view phục vụ trên Trino.

Chạy trong container spark:
  docker compose exec spark python scripts/ops/init_serving.py --config config/serving.yaml
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SRC_DIR = str(Path(__file__).resolve().parents[2] / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from serving.bootstrap import bootstrap_serving  # noqa: E402
from serving.config import load_serving_config  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Đăng ký bảng Delta và tạo view phục vụ trên Trino")
    ap.add_argument("--config", default="config/serving.yaml", help="Đường dẫn file YAML cấu hình Serving")
    ap.add_argument("--trino-host", help="Ghi đè hostname Trino")
    ap.add_argument("--trino-port", type=int, help="Ghi đè cổng Trino")
    ap.add_argument("--wait-timeout", type=float, default=120.0, help="Thời gian tối đa chờ Trino sẵn sàng (giây)")
    args = ap.parse_args()

    cfg = load_serving_config(args.config)
    if args.trino_host or args.trino_port:
        from dataclasses import replace

        cfg = replace(
            cfg,
            trino_host=args.trino_host or cfg.trino_host,
            trino_port=args.trino_port or cfg.trino_port,
        )

    res = bootstrap_serving(cfg, wait_timeout_s=args.wait_timeout)
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
