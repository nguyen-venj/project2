"""CLI chạy thực nghiệm 2: đánh giá Compaction (OPTIMIZE, ZORDER, VACUUM) và phân vùng."""
from __future__ import annotations

import argparse
import os
import sys
from typing import Sequence

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))

from benchmark.common import write_json_report  # noqa: E402
from benchmark.compaction import run_compaction_partition_experiment  # noqa: E402
from benchmark.config import load_benchmark_config  # noqa: E402
from lakehouse.spark_session import get_spark  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Chạy benchmark Compaction & Partitioning")
    ap.add_argument("--config", default="config/benchmark.yaml")
    ap.add_argument("--output-json", default="data/reconcile/compaction_partition_results.json")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_benchmark_config(args.config)
    spark = get_spark("bench-compaction-partition", with_kafka=False, master="local[2]", driver_memory="1g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = run_compaction_partition_experiment(spark, cfg)
    finally:
        spark.stop()

    write_json_report(args.output_json, report)
    print(f"Da ghi bao cao compaction & partitioning tai {args.output_json}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
