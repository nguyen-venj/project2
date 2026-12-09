#!/usr/bin/env bash
set -euo pipefail

# Gắn quyền truy cập Docker socket cho user airflow (hỗ trợ Linux và Docker Desktop trên Windows)
if [ -S /var/run/docker.sock ]; then
  SOCK_GID="$(stat -c '%g' /var/run/docker.sock)"
  if [ "${SOCK_GID}" = "0" ]; then
    usermod -aG root airflow
  else
    if ! getent group "${SOCK_GID}" >/dev/null 2>&1; then
      groupadd -g "${SOCK_GID}" dockersock
    fi
    GRP_NAME="$(getent group "${SOCK_GID}" | cut -d: -f1)"
    usermod -aG "${GRP_NAME}" airflow
  fi
fi

mkdir -p /opt/airflow/db /opt/airflow/logs
chown -R airflow:root /opt/airflow/db /opt/airflow/logs

gosu airflow airflow db migrate
gosu airflow airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname Admin \
  --lastname Lakehouse \
  --role Admin \
  --email admin@lakehouse.local || true

gosu airflow airflow scheduler &
exec gosu airflow airflow webserver --port 8080 --workers 1
