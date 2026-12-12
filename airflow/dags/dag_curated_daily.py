"""DAG 4/6: curated_daily — Chạy P4 tổng hợp ngày và VN_AQI ngày (00:30 UTC+7 / 17:30 UTC)."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _run_curated_daily(**context):
    dag_run = context.get("dag_run")
    conf = (dag_run and dag_run.conf) or {}
    cmd = ["python", "-u", "-m", "gold.daily", "--config", "config/gold.yaml"]

    if conf.get("target_date"):
        cmd.extend(["--target-date", str(conf["target_date"])])
    elif conf.get("start_date") or conf.get("end_date"):
        if conf.get("start_date"):
            cmd.extend(["--start-date", str(conf["start_date"])])
        if conf.get("end_date"):
            cmd.extend(["--end-date", str(conf["end_date"])])
    elif dag_run and str(dag_run.run_type) == "scheduled" and context.get("data_interval_start"):
        local_date = (context["data_interval_start"] + timedelta(hours=7)).date().isoformat()
        cmd.extend(["--target-date", local_date])

    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


def _run_dq_curated_daily(**_context):
    return run_in_spark(
        ["python", "-u", "scripts/ops/run_dq_checks.py", "--config", "config/dq.yaml", "--suites", "curated"],
        pause_containers=("bronze", "silver"),
    )


with DAG(
    dag_id="curated_daily",
    description="Tính fact_aq_daily và agg_district_daily (VN_AQI ngày) lúc 00:30 UTC+7",
    start_date=datetime(2026, 1, 1),
    schedule="30 17 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "gold", "daily"],
) as dag:
    t_daily = PythonOperator(task_id="compute_daily", python_callable=_run_curated_daily)
    t_dq_daily = PythonOperator(task_id="run_dq_curated_daily", python_callable=_run_dq_curated_daily)
    t_daily >> t_dq_daily
