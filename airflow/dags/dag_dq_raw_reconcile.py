"""DAG 1/6: dq_raw_reconcile — Đối soát số gói gửi và nhận ở tầng Raw (Bronze) mỗi giờ."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _run_reconcile(**context):
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    sent_log = conf.get("sent_log")
    if sent_log:
        cmd = ["python", "-u", "scripts/ops/reconcile_bronze.py", "--sent-log", str(sent_log)]
        return run_in_spark(cmd, pause_containers=("bronze", "silver"))

    # Tìm file sent_*.jsonl mới nhất trong data/sent_log; nếu chưa có thì bỏ qua an toàn
    py_script = (
        "import glob, os, subprocess, sys; "
        "files = sorted(glob.glob('data/sent_log/sent_*.jsonl'), key=os.path.getmtime); "
        "print('Chua co file sent_log nao, bo qua.') or sys.exit(0) if not files else None; "
        "latest = files[-1]; print('Doi soat voi:', latest); "
        "sys.exit(subprocess.call([sys.executable, 'scripts/ops/reconcile_bronze.py', '--sent-log', latest]))"
    )
    return run_in_spark(["python", "-u", "-c", py_script], pause_containers=("bronze", "silver"))


def _run_dq_raw(**context):
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    cmd = ["python", "-u", "scripts/ops/run_dq_checks.py", "--config", "config/dq.yaml", "--suites", "raw"]
    if conf.get("sent_log"):
        cmd.extend(["--sent-log", str(conf["sent_log"])])
    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


with DAG(
    dag_id="dq_raw_reconcile",
    description="Đối soát số gói gửi từ simulator với bảng raw.telemetry mỗi giờ",
    start_date=datetime(2026, 1, 1),
    schedule="5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "bronze", "dq"],
) as dag:
    t_reconcile = PythonOperator(task_id="reconcile_bronze", python_callable=_run_reconcile)
    t_dq_raw = PythonOperator(task_id="run_dq_raw", python_callable=_run_dq_raw)
    t_reconcile >> t_dq_raw
