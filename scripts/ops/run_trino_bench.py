"""CLI chạy benchmark truy vấn SQL trên Trino 476 (không khởi tạo Spark JVM)."""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Sequence

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))

from benchmark.common import write_json_report  # noqa: E402
from benchmark.config import load_benchmark_config  # noqa: E402
from benchmark.trino_bench import benchmark_trino_all  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Chạy benchmark truy vấn SQL trên Trino")
    ap.add_argument("--config", default="config/benchmark.yaml")
    ap.add_argument("--scalability-json", default="data/reconcile/scalability_results.json")
    ap.add_argument("--compaction-json", default="data/reconcile/compaction_partition_results.json")
    ap.add_argument("--schema-json", default="data/reconcile/schema_evolution_results.json")
    return ap.parse_args(argv)


def _load_opt(path: str | None) -> dict | None:
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    return None


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_benchmark_config(args.config)

    scal = _load_opt(args.scalability_json)
    comp = _load_opt(args.compaction_json)
    sch = _load_opt(args.schema_json)

    res = benchmark_trino_all(cfg, scalability_report=scal, compaction_report=comp, schema_report=sch)

    if scal is not None and "scalability_queries" in res:
        scal["trino_queries"] = res["scalability_queries"]
        write_json_report(args.scalability_json, scal)
    if comp is not None and "compaction_queries" in res:
        comp["trino_queries"] = res["compaction_queries"]
        write_json_report(args.compaction_json, comp)
    if sch is not None and "schema_evolution_queries" in res:
        sch["trino_queries"] = res["schema_evolution_queries"]
        write_json_report(args.schema_json, sch)

    print(json.dumps({"trino_version": res["trino_version"], "status": "OK"}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
