"""Điều phối thực thi 4 bộ quy tắc chất lượng dữ liệu, lưu ops.dq_results và ops.pipeline_run_log."""
from __future__ import annotations

import uuid
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Dict, List, Optional, Sequence

from gold.ops_log import log_pipeline_run

from .config import DQConfig
from .dq_store import write_dq_results
from .expectations import (
    ExpectationResult,
    evaluate_cleansed_suite,
    evaluate_curated_suite,
    evaluate_raw_suite,
    evaluate_reference_suite,
)

SUITE_ORDER = ("raw", "reference", "cleansed", "curated")


def run_dq_suites(
    spark,
    cfg: DQConfig,
    suites: Sequence[str] = SUITE_ORDER,
    sent_log_path: Optional[str] = None,
    write_results: bool = True,
    log_ops: bool = True,
) -> dict:
    """Chạy các bộ quy tắc DQ được chọn, ghi ops.dq_results và trả về báo cáo tổng hợp."""
    started_at = datetime.now(timezone.utc)
    dq_run_id = str(uuid.uuid4())

    normalized = [s.strip().lower() for s in suites if s.strip()]
    unknown = [s for s in normalized if s not in SUITE_ORDER]
    if unknown:
        raise ValueError(f"Tên suite không hợp lệ: {unknown}. Chỉ hỗ trợ {SUITE_ORDER}.")

    all_results: List[ExpectationResult] = []
    for name in normalized:
        if name == "raw":
            all_results.extend(evaluate_raw_suite(spark, cfg, dq_run_id, sent_log_path=sent_log_path, now_utc=started_at))
        elif name == "reference":
            all_results.extend(evaluate_reference_suite(spark, cfg, dq_run_id, now_utc=started_at))
        elif name == "cleansed":
            all_results.extend(evaluate_cleansed_suite(spark, cfg, dq_run_id, now_utc=started_at))
        elif name == "curated":
            all_results.extend(evaluate_curated_suite(spark, cfg, dq_run_id, now_utc=started_at))

    if write_results and all_results:
        write_dq_results(spark, cfg.ops_dq_results_path, all_results)

    passed_rules = sum(1 for r in all_results if r.passed)
    failed_critical = sum(1 for r in all_results if (not r.passed) and r.severity == "CRITICAL")
    failed_warning = sum(1 for r in all_results if (not r.passed) and r.severity != "CRITICAL")
    ok = failed_critical == 0 and len(all_results) > 0

    by_suite: Dict[str, dict] = {}
    for r in all_results:
        entry = by_suite.setdefault(
            r.suite_name,
            {"zone": r.zone, "total": 0, "passed": 0, "failed_critical": 0, "failed_warning": 0},
        )
        entry["total"] += 1
        if r.passed:
            entry["passed"] += 1
        elif r.severity == "CRITICAL":
            entry["failed_critical"] += 1
        else:
            entry["failed_warning"] += 1

    finished_at = datetime.now(timezone.utc)
    if log_ops:
        log_pipeline_run(
            spark,
            cfg.ops_run_log_path,
            pipeline_name="dq_check",
            status="SUCCESS" if ok else "FAILED",
            started_at=started_at,
            finished_at=finished_at,
            rows_in=len(all_results),
            rows_out=passed_rules,
            rows_rejected=failed_critical + failed_warning,
            code_version="week11-dq",
            message=f"suites={','.join(normalized)}, passed={passed_rules}/{len(all_results)}, crit_fail={failed_critical}, warn_fail={failed_warning}",
            run_id=dq_run_id,
        )

    serialized_results = []
    for r in all_results:
        d = asdict(r)
        d["evaluated_at"] = r.evaluated_at.isoformat()
        serialized_results.append(d)

    return {
        "dq_run_id": dq_run_id,
        "ok": ok,
        "suites": list(normalized),
        "total_rules": len(all_results),
        "passed_rules": passed_rules,
        "failed_critical": failed_critical,
        "failed_warning": failed_warning,
        "by_suite": by_suite,
        "results": serialized_results,
    }


def format_dq_report(report: dict) -> str:
    """Định dạng báo cáo kiểm tra chất lượng dữ liệu rõ từng bộ quy tắc."""
    status = "KIEM TRA DQ THANH CONG" if report.get("ok") else "KIEM TRA DQ THAT BAI"
    lines = [
        f"=== {status} (run_id={report.get('dq_run_id')}) ===",
        f"Tong quy tac: {report.get('passed_rules')}/{report.get('total_rules')} dat "
        f"(CRITICAL fail={report.get('failed_critical')}, WARNING fail={report.get('failed_warning')})",
    ]
    for sname, stats in report.get("by_suite", {}).items():
        lines.append(
            f"  * {sname} ({stats['zone']}): {stats['passed']}/{stats['total']} dat "
            f"(crit_fail={stats['failed_critical']}, warn_fail={stats['failed_warning']})"
        )
    for r in report.get("results", []):
        mark = "PASS" if r["passed"] else "FAIL"
        lines.append(
            f"    [{mark}] [{r['severity']}] {r['rule_id']} ({r['table_name']}): "
            f"{r['rule_name']} | observed={r['observed_value']} | expected={r['threshold_desc']}"
        )
    return "\n".join(lines)


__all__ = [
    "SUITE_ORDER",
    "format_dq_report",
    "run_dq_suites",
]
