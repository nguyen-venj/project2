"""CLI thu thập 7 nhóm chỉ số giám sát pipeline & lưu trữ bảng Delta vào ops.pipeline_metrics."""
from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from gold.ops_log import log_pipeline_run  # noqa: E402
from lakehouse.spark_session import get_spark  # noqa: E402
from quality.config import load_dq_config  # noqa: E402
from quality.monitoring import (  # noqa: E402
    collect_pipeline_metrics,
    format_monitoring_report,
    write_pipeline_metrics,
)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Thu thập chỉ số giám sát pipeline & lưu trữ Delta (tuần 11)")
    ap.add_argument("--config", default="config/dq.yaml", help="Đường dẫn file YAML cấu hình DQ & Monitoring")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo JSON")
    ap.add_argument("--skip-kafka", action="store_true", help="Bỏ qua bước đo Kafka consumer lag")
    ap.add_argument("--skip-write", action="store_true", help="Không ghi vào ops.pipeline_metrics")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_dq_config(args.config)
    started_at = datetime.now(timezone.utc)

    spark = get_spark("pipeline-monitoring", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = collect_pipeline_metrics(spark, cfg, skip_kafka=args.skip_kafka, now_utc=started_at)
        written = 0
        if not args.skip_write:
            written = write_pipeline_metrics(spark, cfg.ops_pipeline_metrics_path, report["metrics"])
        if not args.skip_ops_log:
            log_pipeline_run(
                spark,
                cfg.ops_run_log_path,
                pipeline_name="pipeline_monitoring",
                status="SUCCESS",
                started_at=started_at,
                rows_in=len(report["storage_summary"]),
                rows_out=written if not args.skip_write else report["metrics_count"],
                code_version="week11-monitoring",
                message=f"groups={','.join(report['groups_present'])}, metrics={report['metrics_count']}",
                run_id=report["snapshot_id"],
            )
    finally:
        spark.stop()

    print(format_monitoring_report(report))

    serialized = dict(report)
    serialized["metrics"] = [
        {**asdict(m), "collected_at": m.collected_at.isoformat()} for m in report["metrics"]
    ]
    if args.output_json:
        out_dir = os.path.dirname(args.output_json)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(serialized, fh, indent=2, ensure_ascii=False)
        print(f"Da luu bao cao giam sat JSON tai: {args.output_json}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
