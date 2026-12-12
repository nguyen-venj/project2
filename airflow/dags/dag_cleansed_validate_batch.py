"""DAG 2/6: cleansed_validate_batch — Kiểm tra Q7 (spike) và Q8 (stuck) theo giờ."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _run_validate(**context):
    dag_run = context.get("dag_run")
    conf = (dag_run and dag_run.conf) or {}
    cmd = ["python", "-u", "-m", "silver.validate_batch", "--config", "config/silver.yaml"]

    if conf.get("start_time"):
        cmd.extend(["--start-time", str(conf["start_time"])])
    elif dag_run and str(dag_run.run_type) == "scheduled" and context.get("data_interval_start"):
        cmd.extend(["--start-time", context["data_interval_start"].isoformat()])

    if conf.get("end_time"):
        cmd.extend(["--end-time", str(conf["end_time"])])
    elif dag_run and str(dag_run.run_type) == "scheduled" and context.get("data_interval_end"):
        cmd.extend(["--end-time", context["data_interval_end"].isoformat()])

    # Giữ quy tắc 1 writer S3 và chỉ chạy 1 JVM Spark trên WSL2 3,7 GiB
    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


def _run_dq_cleansed(**_context):
    return run_in_spark(
        ["python", "-u", "scripts/ops/run_dq_checks.py", "--config", "config/dq.yaml", "--suites", "cleansed"],
        pause_containers=("bronze", "silver"),
    )


with DAG(
    dag_id="cleansed_validate_batch",
    description="Chạy quy tắc Q7 (spike) và Q8 (stuck) cho tầng Silver",
    start_date=datetime(2026, 1, 1),
    schedule="10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "silver", "dq"],
) as dag:
    t_validate = PythonOperator(task_id="validate_q7_q8", python_callable=_run_validate)
    t_dq_cleansed = PythonOperator(task_id="run_dq_cleansed", python_callable=_run_dq_cleansed)
    t_validate >> t_dq_cleansed
