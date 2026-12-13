"""CLI chạy thực nghiệm 1: đánh giá khả năng mở rộng (Streaming & Volume 1h)."""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Sequence

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))

from benchmark.common import write_json_report  # noqa: E402
from benchmark.config import load_benchmark_config  # noqa: E402
from benchmark.scalability import run_streaming_scenario, run_volume_scenario  # noqa: E402
from lakehouse.spark_session import get_spark  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Chạy benchmark khả năng mở rộng S0/S1/S2")
    ap.add_argument("--config", default="config/benchmark.yaml")
    ap.add_argument("--mode", choices=["streaming", "volume", "all"], default="all")
    ap.add_argument("--scenarios", default="S0,S1,S2", help="Danh sách kịch bản cách nhau dấu phẩy")
    ap.add_argument("--kafka-topic", default=None, help="Ghi đè topic Kafka khi chạy streaming một kịch bản")
    ap.add_argument("--skip-topic-recreate", action="store_true", help="Không xóa/tạo lại topic Kafka trước khi chạy streaming")
    ap.add_argument("--merge-from", default=None, help="Nạp kết quả JSON trước đó để ghép nối")
    ap.add_argument("--output-json", default="data/reconcile/scalability_results.json")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_benchmark_config(args.config)
    selected = [s.strip().upper() for s in args.scenarios.split(",") if s.strip()]

    report = {"experiment": "scalability", "streaming": {}, "volume": {}}
    load_path = args.merge_from or (args.output_json if os.path.exists(args.output_json) else None)
    if load_path and os.path.exists(load_path):
        with open(load_path, encoding="utf-8") as fh:
            loaded = json.load(fh)
        report["streaming"] = loaded.get("streaming") or {}
        report["volume"] = loaded.get("volume") or {}
        if "trino_queries" in loaded:
            report["trino_queries"] = loaded["trino_queries"]

    spark = get_spark("bench-scalability", with_kafka=True, master="local[2]", driver_memory="1g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode in ("streaming", "all"):
            for code in selected:
                sc = cfg.scenarios[code]
                report["streaming"][code] = run_streaming_scenario(
                    spark,
                    cfg,
                    sc,
                    kafka_topic=args.kafka_topic,
                    recreate_topic=not args.skip_topic_recreate,
                )
        if args.mode in ("volume", "all"):
            for code in selected:
                sc = cfg.scenarios[code]
                report["volume"][code] = run_volume_scenario(spark, cfg, sc)
    finally:
        spark.stop()

    write_json_report(args.output_json, report)
    print(f"Da ghi bao cao scalability tai {args.output_json}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
