# Container Spark chế độ local, dùng PySpark từ pip.
# Cặp phiên bản đã chọn: PySpark 4.0.1 + Delta Lake 4.0.1 (Delta 4.0.x tương thích Spark 4.0.x),
# Spark 4.0.x đi kèm Hadoop 3.4.1 nên dùng hadoop-aws 3.4.1. Cần Java 17.
# Đổi phiên bản phải đổi theo cặp, nếu không sẽ gặp lỗi khi chạy.
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    pyspark==4.0.1 \
    delta-spark==4.0.1 \
    "confluent-kafka>=2.5" \
    "paho-mqtt>=2.1,<3"

RUN pip install --no-cache-dir \
    pyyaml \
    pytest

ENV PYTHONPATH=/workspace/src \
    PYTHONUNBUFFERED=1

WORKDIR /workspace
