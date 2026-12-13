"""CLI sinh 6 biểu đồ PNG 300 DPI và bảng tổng hợp Markdown từ kết quả Tuần 12 - 13."""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Sequence

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))

from benchmark.charts import generate_all_charts_and_tables  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Sinh biểu đồ và bảng tổng hợp Tuần 12 - 13")
    ap.add_argument("--result-dir", default="docs/result/tuan12_13")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    res = generate_all_charts_and_tables(args.result_dir)
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
