"""Helper chạy các tác vụ PySpark trong container `spark` và giữ quy tắc 1 writer trên S3."""
from __future__ import annotations

import shlex
from typing import Sequence


def run_in_spark(
    cmd: Sequence[str],
    pause_containers: Sequence[str] = (),
    spark_container: str = "spark",
    docker_client=None,
) -> int:
    """Tạm dừng các container tranh chấp S3/RAM (nếu đang chạy), chạy lệnh trong `spark`, rồi bật lại."""
    if docker_client is None:
        import docker

        client = docker.from_env()
    else:
        client = docker_client

    paused: list[object] = []
    try:
        for name in pause_containers:
            try:
                container = client.containers.get(name)
                container.reload()
                if container.status == "running":
                    print(f"[airflow-runner] Tam dung container '{name}' de tuan thu 1 writer S3...", flush=True)
                    container.stop(timeout=30)
                    paused.append(container)
            except Exception as exc:
                # Nếu container không tồn tại ở cấu hình hiện tại thì bỏ qua, lỗi khác báo rõ
                if "NotFound" in type(exc).__name__ or "404" in str(exc):
                    print(f"[airflow-runner] Container '{name}' chua ton tai, bo qua.", flush=True)
                else:
                    raise

        spark = client.containers.get(spark_container)
        cmd_list = list(cmd)
        print(f"[airflow-runner] Thuc thi trong '{spark_container}': {shlex.join(cmd_list)}", flush=True)
        exec_id = client.api.exec_create(
            spark.id,
            cmd=cmd_list,
            workdir="/workspace",
            stdout=True,
            stderr=True,
        )["Id"]
        for chunk in client.api.exec_start(exec_id, stream=True):
            text = chunk.decode("utf-8", errors="replace") if isinstance(chunk, (bytes, bytearray)) else str(chunk)
            print(text, end="", flush=True)
        exit_code = int(client.api.exec_inspect(exec_id).get("ExitCode", 1))
        if exit_code != 0:
            raise RuntimeError(f"Lenh trong container '{spark_container}' that bai (exit_code={exit_code}): {cmd_list}")
        return exit_code
    finally:
        for container in reversed(paused):
            try:
                print(f"[airflow-runner] Khoi dong lai container '{container.name}'...", flush=True)
                container.start()
            except Exception as exc:
                print(f"[airflow-runner] CANH BAO: khong the bat lai '{container.name}': {exc}", flush=True)
