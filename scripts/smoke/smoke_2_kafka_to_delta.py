"""Kiểm tra 2: Kafka -> Delta (mô phỏng pipeline P1 thu nhận vào Bronze).

Các bước:
  1. Tạo topic thử nghiệm và gửi 20 gói JSON vào Kafka.
  2. Spark Structured Streaming đọc Kafka, ghi vào bảng Delta (trigger availableNow, có checkpoint).
  3. Chạy lại bước 2 để kiểm tra khởi động lại từ checkpoint không sinh bản ghi trùng.

Chạy:  docker compose exec spark python scripts/smoke/smoke_2_kafka_to_delta.py
Kết quả mong đợi: số dòng = 20 sau lần chạy thứ nhất và vẫn = 20 sau lần chạy thứ hai.
Lưu ý: dùng thư mục dữ liệu và checkpoint riêng cho lần thử (smoke/...), xóa trước khi chạy để đếm đúng.
"""
import json
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import functions as F

from common import KAFKA_BOOTSTRAP, get_spark, s3a

TOPIC = "smoke.test"
N_MESSAGES = 20

# 1. Tạo topic thử nghiệm (tự tạo topic đang tắt) và gửi dữ liệu
admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
futures = admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])
for _, fut in futures.items():
    try:
        fut.result()
    except Exception as exc:  # topic đã tồn tại thì bỏ qua
        print("Tao topic:", exc)

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
for i in range(N_MESSAGES):
    station = f"ST0{i % 5 + 1}"
    msg = {
        "packet_id": str(uuid.uuid4()),
        "station_id": station,
        "seq_no": i,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "pm25": round(20 + i * 0.5, 1),
    }
    producer.produce(TOPIC, key=station, value=json.dumps(msg))
producer.flush()
print(f"Da gui {N_MESSAGES} goi vao topic {TOPIC}")

# 2. Kafka -> Delta
spark = get_spark("smoke-2-kafka-delta", with_kafka=True)
spark.sparkContext.setLogLevel("WARN")

run_id = int(time.time())
data_path = s3a(f"smoke/bronze_{run_id}")
ckpt_path = s3a(f"smoke/_checkpoints/bronze_{run_id}")


def run_stream():
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    bronze = (
        raw.select(
            F.col("value").cast("string").alias("payload_raw"),
            F.col("topic").alias("source_stream"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            F.col("key").cast("string").alias("source_key"),
            F.col("timestamp").alias("source_timestamp"),
            F.current_timestamp().alias("ingest_time"),
        )
        .withColumn("ingest_date", F.to_date("ingest_time"))
    )
    query = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", ckpt_path)
        .partitionBy("ingest_date")
        .trigger(availableNow=True)
        .start(data_path)
    )
    query.awaitTermination()


run_stream()
n1 = spark.read.format("delta").load(data_path).count()
print("Sau lan chay 1: so dong =", n1)
assert n1 == N_MESSAGES, f"Ky vong {N_MESSAGES}, nhan duoc {n1}"

# 3. Chạy lại từ checkpoint: không được sinh thêm bản ghi
run_stream()
df = spark.read.format("delta").load(data_path)
n2 = df.count()
print("Sau lan chay 2 (khoi dong lai tu checkpoint): so dong =", n2)
assert n2 == N_MESSAGES, f"Phat hien trung lap: {n2} dong"

# Khóa tự nhiên (luồng, phân đoạn, vị trí) phải duy nhất
distinct_keys = df.select("source_stream", "source_partition", "source_offset").distinct().count()
assert distinct_keys == N_MESSAGES, "Khoa (stream, partition, offset) khong duy nhat"

df.select("source_partition", "source_offset", "source_key", "payload_raw").show(5, truncate=60)
print("KIEM TRA 2 THANH CONG: Kafka -> Delta chay duoc va khoi dong lai khong sinh ban ghi trung.")
spark.stop()
