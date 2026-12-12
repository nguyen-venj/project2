"""CLI kiểm chứng đầu-cuối Tuần 11: 4 bộ quy tắc DQ, 7 nhóm giám sát, Trino 16 bảng/10 view & Grafana 5 cảnh báo."""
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
from quality.runner import SUITE_ORDER, format_dq_report, run_dq_suites  # noqa: E402
from serving.audit import audit_serving, format_serving_report  # noqa: E402
from serving.config import load_serving_config  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Kiểm chứng đầu-cuối Tuần 11 (DQ, Monitoring, Trino & Grafana)")
    ap.add_argument("--config", default="config/dq.yaml", help="Đường dẫn YAML cấu hình DQ")
    ap.add_argument("--serving-config", default="config/serving.yaml", help="Đường dẫn YAML cấu hình Serving")
    ap.add_argument("--sent-log", help="Đường dẫn sent_*.jsonl cho RAW_06")
    ap.add_argument("--output-json", help="Đường dẫn lưu báo cáo kiểm chứng JSON")
    ap.add_argument("--skip-kafka", action="store_true", help="Bỏ qua đo Kafka lag")
    ap.add_argument("--skip-serving", action="store_true", help="Bỏ qua kiểm chứng Trino & Grafana")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    dq_cfg = load_dq_config(args.config)
    now_utc = datetime.now(timezone.utc)

    spark = get_spark("verify-week11-dq", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        dq_report = run_dq_suites(
            spark,
            dq_cfg,
            suites=SUITE_ORDER,
            sent_log_path=args.sent_log,
            write_results=True,
            log_ops=True,
        )
    finally:
        spark.stop()

    spark_mon = get_spark("verify-week11-monitoring", with_kafka=False, driver_memory=None)
    spark_mon.sparkContext.setLogLevel("WARN")
    try:
        mon_report = collect_pipeline_metrics(
            spark_mon,
            dq_cfg,
            skip_kafka=args.skip_kafka,
            now_utc=now_utc,
        )
        written_metrics = write_pipeline_metrics(spark_mon, dq_cfg.ops_pipeline_metrics_path, mon_report["metrics"])
        log_pipeline_run(
            spark_mon,
            dq_cfg.ops_run_log_path,
            pipeline_name="pipeline_monitoring",
            status="SUCCESS",
            started_at=now_utc,
            rows_in=len(mon_report["storage_summary"]),
            rows_out=written_metrics,
            code_version="week11-monitoring",
            message=f"groups={','.join(mon_report['groups_present'])}, metrics={mon_report['metrics_count']}",
            run_id=mon_report["snapshot_id"],
        )
    finally:
        spark_mon.stop()

    print(format_dq_report(dq_report))
    print()
    print(format_monitoring_report(mon_report))

    serving_report = None
    serving_ok = True
    if not args.skip_serving:
        srv_cfg = load_serving_config(args.serving_config)
        serving_report = audit_serving(srv_cfg, skip_grafana=False)
        serving_ok = bool(serving_report.get("ok"))
        print()
        print(format_serving_report(serving_report))

    mon_json = dict(mon_report)
    mon_json["metrics"] = [
        {**asdict(m), "collected_at": m.collected_at.isoformat()} for m in mon_report["metrics"]
    ]

    overall_ok = bool(dq_report["ok"] and mon_report["metrics_count"] > 0 and serving_ok)
    combined = {
        "ok": overall_ok,
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "dq": dq_report,
        "monitoring": mon_json,
        "serving": serving_report if serving_report is not None else {"skipped": True},
    }

    if args.output_json:
        out_dir = os.path.dirname(args.output_json)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(combined, fh, indent=2, ensure_ascii=False)
        print(f"\nDa luu bao cao kiem chung tuan 11 tai: {args.output_json}")

    return 0 if overall_ok else 1


if __name__ == "__main__":
    sys.exit(main())
