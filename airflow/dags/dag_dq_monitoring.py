"""DAG 7/7: dq_monitoring — Chạy 4 bộ quy tắc DQ và thu thập 7 nhóm chỉ số giám sát mỗi giờ."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _run_all_dq(**context):
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    cmd = ["python", "-u", "scripts/ops/run_dq_checks.py", "--config", "config/dq.yaml"]
    if conf.get("sent_log"):
        cmd.extend(["--sent-log", str(conf["sent_log"])])
    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


def _collect_metrics(**context):
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    cmd = ["python", "-u", "scripts/ops/run_monitoring.py", "--config", "config/dq.yaml"]
    if conf.get("skip_kafka"):
        cmd.append("--skip-kafka")
    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


with DAG(
    dag_id="dq_monitoring",
    description="Kiểm tra 4 bộ quy tắc DQ (28 quy tắc) và thu thập 7 nhóm chỉ số giám sát",
    start_date=datetime(2026, 1, 1),
    schedule="25 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "dq", "monitoring"],
) as dag:
    t_dq = PythonOperator(task_id="run_all_dq_suites", python_callable=_run_all_dq)
    t_mon = PythonOperator(task_id="collect_pipeline_metrics", python_callable=_collect_metrics)
    t_dq >> t_mon
