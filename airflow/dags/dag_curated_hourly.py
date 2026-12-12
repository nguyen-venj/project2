"""DAG 3/6: curated_hourly — Khởi tạo Reference (nếu thiếu) và chạy P3 tổng hợp giờ (trễ 15 phút)."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _ensure_reference(**_context):
    return run_in_spark(
        ["python", "-u", "scripts/ops/init_reference.py", "--config", "config/gold.yaml", "--no-overwrite"],
        pause_containers=("bronze", "silver"),
    )


def _run_curated_hourly(**context):
    dag_run = context.get("dag_run")
    conf = (dag_run and dag_run.conf) or {}
    cmd = ["python", "-u", "-m", "gold.hourly", "--config", "config/gold.yaml"]

    if conf.get("target_hour"):
        cmd.extend(["--target-hour", str(conf["target_hour"])])
    else:
        if conf.get("start_time"):
            cmd.extend(["--start-time", str(conf["start_time"])])
        elif dag_run and str(dag_run.run_type) == "scheduled" and context.get("data_interval_start"):
            cmd.extend(["--start-time", context["data_interval_start"].isoformat()])

        if conf.get("end_time"):
            cmd.extend(["--end-time", str(conf["end_time"])])
        elif dag_run and str(dag_run.run_type) == "scheduled" and context.get("data_interval_end"):
            cmd.extend(["--end-time", context["data_interval_end"].isoformat()])

    if conf.get("expected_count") is not None:
        cmd.extend(["--expected-count", str(conf["expected_count"])])
    if conf.get("respect_watermark"):
        cmd.append("--respect-watermark")

    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


def _run_dq_curated_hourly(**_context):
    return run_in_spark(
        [
            "python",
            "-u",
            "scripts/ops/run_dq_checks.py",
            "--config",
            "config/dq.yaml",
            "--suites",
            "reference,curated",
        ],
        pause_containers=("bronze", "silver"),
    )


with DAG(
    dag_id="curated_hourly",
    description="Tính fact_aq_hourly và agg_district_hourly (Nowcast + VN_AQI giờ) mỗi giờ trễ 15 phút",
    start_date=datetime(2026, 1, 1),
    schedule="15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "gold", "hourly"],
) as dag:
    t_ref = PythonOperator(task_id="ensure_reference", python_callable=_ensure_reference)
    t_hourly = PythonOperator(task_id="compute_hourly", python_callable=_run_curated_hourly)
    t_dq_curated = PythonOperator(task_id="run_dq_curated_hourly", python_callable=_run_dq_curated_hourly)
    t_ref >> t_hourly >> t_dq_curated
