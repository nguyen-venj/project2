"""DAG 6/6: table_maintenance — Chạy P6 compaction và dọn file cũ các bảng Delta."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from docker_runner import run_in_spark


def _run_maintenance(**context):
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    cmd = ["python", "-u", "-m", "gold.maintenance", "--config", "config/gold.yaml"]
    if conf.get("tables"):
        cmd.extend(["--tables", str(conf["tables"])])
    if conf.get("vacuum"):
        cmd.append("--vacuum")
    if conf.get("retention_hours") is not None:
        cmd.extend(["--retention-hours", str(conf["retention_hours"])])

    # Tuân thủ quy tắc 1 writer trên S3: tạm dừng cả bronze và silver khi compaction toàn bộ bảng
    return run_in_spark(cmd, pause_containers=("bronze", "silver"))


def _collect_metrics(**_context):
    return run_in_spark(
        ["python", "-u", "scripts/ops/run_monitoring.py", "--config", "config/dq.yaml"],
        pause_containers=("bronze", "silver"),
    )


with DAG(
    dag_id="table_maintenance",
    description="Compaction các bảng Delta và dọn file cũ theo lịch ngày",
    start_date=datetime(2026, 1, 1),
    schedule="0 20 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "maintenance"],
) as dag:
    t_maint = PythonOperator(task_id="compact_delta_tables", python_callable=_run_maintenance)
    t_metrics = PythonOperator(task_id="collect_pipeline_metrics", python_callable=_collect_metrics)
    t_maint >> t_metrics
