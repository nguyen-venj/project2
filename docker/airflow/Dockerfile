# Container Apache Airflow nhẹ (SequentialExecutor + SQLite + Docker SDK gọi container spark).
FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends gosu \
    && rm -rf /var/lib/apt/lists/*

COPY entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh

USER airflow

RUN pip install --no-cache-dir "docker>=7.0,<8"

USER root

ENTRYPOINT ["/entrypoint.sh"]
