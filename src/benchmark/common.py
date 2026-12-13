"""Tiện ích chung cho benchmark: KafkaPublisher, quản trị topic, thống kê Delta/S3 và tính phân vị."""
from __future__ import annotations

import json
import math
import time
from typing import Dict, List, Sequence

from ingestion.config import resolve_storage_path


class KafkaPublisher:
    """Publisher gửi trực tiếp từ simulator vào topic Kafka benchmark với bộ nhớ O(1)."""

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        from confluent_kafka import Producer

        self.topic = topic
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,
                "batch.size": 65536,
                "compression.type": "none",
            }
        )
        self.messages_sent = 0
        self.delivered = 0
        self.failed = 0
        self.total_payload_bytes = 0
        self._t0 = time.perf_counter()
        self.wall_seconds = 0.0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
        else:
            self.delivered += 1

    def publish(self, topic: str, payload: str, qos: int = 1) -> None:
        parts = topic.split("/")
        key = parts[2] if len(parts) >= 3 else None
        raw_bytes = payload.encode("utf-8")
        while True:
            try:
                self.producer.produce(
                    self.topic,
                    value=raw_bytes,
                    key=key,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self.producer.poll(0.05)

        self.messages_sent += 1
        self.total_payload_bytes += len(raw_bytes)
        if self.messages_sent % 2000 == 0:
            self.producer.poll(0)

    @property
    def avg_packet_bytes(self) -> float:
        return round(self.total_payload_bytes / self.messages_sent, 2) if self.messages_sent else 0.0

    def close(self, timeout_s: float = 60.0) -> None:
        remaining = self.producer.flush(timeout_s)
        self.producer.poll(0)
        self.wall_seconds = round(time.perf_counter() - self._t0, 4)
        if remaining:
            raise RuntimeError(f"Còn {remaining} thông điệp chưa ghi xong vào Kafka topic {self.topic}")
        if self.failed:
            raise RuntimeError(f"Có {self.failed} thông điệp lỗi khi ghi vào Kafka topic {self.topic}")


def recreate_kafka_topic(bootstrap: str, topic: str, num_partitions: int, timeout_s: float = 30.0) -> None:
    """Xóa topic cũ (nếu có) và tạo mới topic benchmark với số phân đoạn chỉ định."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    md = admin.list_topics(timeout=10.0)
    if topic in md.topics:
        fut = admin.delete_topics([topic], operation_timeout=15.0)
        try:
            fut[topic].result(timeout=15.0)
        except Exception:
            pass
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if topic not in admin.list_topics(timeout=5.0).topics:
                break
            time.sleep(0.5)

    create_fut = admin.create_topics(
        [
            NewTopic(
                topic=topic,
                num_partitions=int(num_partitions),
                replication_factor=1,
                config={"retention.ms": "86400000"},
            )
        ]
    )
    create_fut[topic].result(timeout=15.0)

    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        t_md = admin.list_topics(topic=topic, timeout=5.0).topics.get(topic)
        if t_md is not None and len(t_md.partitions) == int(num_partitions):
            return
        time.sleep(0.3)


def get_topic_high_watermarks(bootstrap: str, topic: str) -> Dict[int, int]:
    """Đọc high watermark từng phân đoạn của topic Kafka."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"bench-probe-{int(time.time() * 1000)}",
            "enable.auto.commit": False,
        }
    )
    try:
        md = consumer.list_topics(topic=topic, timeout=10.0)
        t_md = md.topics.get(topic)
        if t_md is None:
            return {}
        out: Dict[int, int] = {}
        for pid in sorted(t_md.partitions):
            _, hi = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=5.0)
            out[int(pid)] = int(hi)
        return out
    finally:
        consumer.close()


def clear_s3_prefix(spark, rel_prefix: str) -> None:
    """Xóa sạch thư mục thử nghiệm (S3A hoặc local) để kết quả benchmark tái lập hoàn toàn."""
    uri_str = resolve_storage_path(rel_prefix)
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(uri_str)
    fs = jpath.getFileSystem(hconf)
    if fs.exists(jpath):
        fs.delete(jpath, True)


def delta_table_stats(spark, table_uri: str) -> dict:
    """Trả về số file, tổng byte, kích thước file TB, số dòng và cột phân vùng của bảng Delta."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, table_uri):
        return {
            "exists": False,
            "num_files": 0,
            "size_bytes": 0,
            "avg_file_size_kb": 0.0,
            "row_count": 0,
            "partition_columns": [],
            "version": None,
        }

    detail = (
        spark.sql(f"DESCRIBE DETAIL delta.`{table_uri}`")
        .select("numFiles", "sizeInBytes", "partitionColumns")
        .collect()[0]
    )
    num_files = int(detail["numFiles"] or 0)
    size_bytes = int(detail["sizeInBytes"] or 0)
    row_count = int(spark.read.format("delta").load(table_uri).count())
    hist = DeltaTable.forPath(spark, table_uri).history(1).select("version").collect()
    version = int(hist[0]["version"]) if hist else 0
    avg_kb = round((size_bytes / 1024.0) / num_files, 2) if num_files > 0 else 0.0
    return {
        "exists": True,
        "num_files": num_files,
        "size_bytes": size_bytes,
        "avg_file_size_kb": avg_kb,
        "row_count": row_count,
        "partition_columns": list(detail["partitionColumns"] or []),
        "version": version,
    }


def s3_physical_stats(spark, table_uri: str) -> dict:
    """Đếm trực tiếp số file Parquet vật lý và dung lượng (loại trừ _delta_log) để đo VACUUM."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(table_uri)
    fs = jpath.getFileSystem(hconf)
    if not fs.exists(jpath):
        return {"physical_parquet_files": 0, "physical_parquet_bytes": 0}

    files = 0
    total_bytes = 0
    it = fs.listFiles(jpath, True)
    while it.hasNext():
        st = it.next()
        p_str = st.getPath().toString()
        if "/_delta_log/" in p_str or "\\_delta_log\\" in p_str:
            continue
        if p_str.endswith(".parquet"):
            files += 1
            total_bytes += int(st.getLen())
    return {
        "physical_parquet_files": files,
        "physical_parquet_bytes": total_bytes,
    }


def _quantile_sorted(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    n = len(sorted_vals)
    if n == 1:
        return float(sorted_vals[0])
    pos = (n - 1) * q
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    frac = pos - lo
    return float(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac)


def compute_percentiles(values: Sequence[float]) -> dict:
    """Tính count, min, mean, p50, p95, p99, max cho chuỗi số đo độ trễ."""
    clean = sorted(float(v) for v in values if v is not None)
    if not clean:
        return {"count": 0, "min": None, "mean": None, "p50": None, "p95": None, "p99": None, "max": None}
    return {
        "count": len(clean),
        "min": round(clean[0], 3),
        "mean": round(sum(clean) / len(clean), 3),
        "p50": round(_quantile_sorted(clean, 0.50), 3),
        "p95": round(_quantile_sorted(clean, 0.95), 3),
        "p99": round(_quantile_sorted(clean, 0.99), 3),
        "max": round(clean[-1], 3),
    }


def extrapolate_storage_from_1h(bytes_1h: int) -> dict:
    """Ngoại suy dung lượng lưu trữ từ kết quả đo thực tế 1 giờ sang 1 ngày, 30 ngày, 1 năm."""
    b = float(bytes_1h)
    return {
        "bytes_1h": int(bytes_1h),
        "mb_1h": round(b / (1024.0 ** 2), 3),
        "mb_1d": round((b * 24.0) / (1024.0 ** 2), 2),
        "gb_30d": round((b * 24.0 * 30.0) / (1024.0 ** 3), 3),
        "gb_1y": round((b * 24.0 * 365.0) / (1024.0 ** 3), 2),
    }


def write_json_report(path: str, data: dict) -> None:
    import os

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False, default=str)
