"""DAG 5/6: late_reprocess — Chạy P5 nạp dữ liệu đến muộn từ Quarantine và tính lại Curated."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _run_late_reprocess(**context):
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    mode = str(conf.get("mode", "late"))
    cmd = [
        "python",
        "-u",
        "-m",
        "gold.reprocess",
        "--mode",
        mode,
        "--config",
        "config/gold.yaml",
        "--silver-config",
        "config/silver.yaml",
    ]
    if conf.get("start_date"):
        cmd.extend(["--start-date", str(conf["start_date"])])
    if conf.get("end_date"):
        cmd.extend(["--end-date", str(conf["end_date"])])
    if conf.get("expected_count") is not None:
        cmd.extend(["--expected-count", str(conf["expected_count"])])
    if conf.get("force"):
        cmd.append("--force")

    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


with DAG(
    dag_id="late_reprocess",
    description="Nạp gói trễ từ quarantine.telemetry_late vào Silver và tính lại Gold",
    start_date=datetime(2026, 1, 1),
    schedule="0 19 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "gold", "reprocess"],
) as dag:
    PythonOperator(task_id="reprocess_late", python_callable=_run_late_reprocess)
