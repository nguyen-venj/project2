# Image nhẹ cho bộ giả lập IoT và bridge MQTT -> Kafka (không cần Java/Spark).
FROM python:3.11-slim-bookworm

RUN pip install --no-cache-dir \
    "paho-mqtt>=2.1,<3" \
    "confluent-kafka>=2.5" \
    pyyaml \
    pytest

ENV PYTHONPATH=/workspace/src \
    PYTHONUNBUFFERED=1
WORKDIR /workspace
