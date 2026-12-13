"""Bridge MQTT -> Kafka.

Thiết kế (xem Chương 3, bộ chuyển tiếp):
  - nhận gói tin từ kênh thiết bị aq/<quận>/<trạm>/telemetry (QoS 1, phiên bền vững);
  - ghi vào topic Kafka, lấy mã trạm làm khóa thông điệp để giữ thứ tự theo trạm;
  - CHỈ xác nhận (PUBACK) gói MQTT sau khi Kafka đã ghi nhận (manual_ack), nhờ đó nếu bridge
    dừng giữa chừng thì broker gửi lại các gói chưa được xác nhận (at-least-once);
  - có thể sinh trùng khi chạy lại; việc khử trùng lặp được xử lý ở lớp Silver.

Cấu hình bằng biến môi trường: MQTT_HOST, MQTT_PORT, KAFKA_BOOTSTRAP, KAFKA_TOPIC.
Lỗi ghi Kafka không phục hồi được thì bridge thoát với mã lỗi để Docker khởi động lại;
broker sẽ gửi lại các gói chưa xác nhận khi bridge kết nối lại.
"""
from __future__ import annotations

import os
import signal
import sys
import threading
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.environ.get("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
TOPIC_FILTER = os.environ.get("MQTT_TOPIC_FILTER", "aq/+/+/telemetry")
TOPIC_PREFIX = os.environ.get("MQTT_TOPIC_PREFIX", "aq")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "aq.telemetry.raw")
CLIENT_ID = os.environ.get("MQTT_CLIENT_ID", "aq-bridge")  # cố định để broker giữ phiên bền vững

stats_lock = threading.Lock()
stats = {"received": 0, "delivered": 0, "bad_topic": 0}
fatal = threading.Event()
stop = threading.Event()


def log(msg: str) -> None:
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "enable.idempotence": True,   # tránh trùng do thử lại trong cùng phiên của producer
        "acks": "all",
        "linger.ms": 5,
        "compression.type": "none",
    })


def station_from_topic(topic: str, prefix: str | None = None):
    parts = topic.split("/")
    expected = TOPIC_PREFIX if prefix is None else prefix
    if len(parts) == 4 and parts[0] == expected and parts[3] == "telemetry":
        return parts[2]
    return None


def main() -> int:
    producer = make_producer()

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        clean_session=False,   # phiên bền vững: broker giữ các gói chưa xác nhận
        manual_ack=True,       # chỉ xác nhận sau khi Kafka đã ghi nhận
    )

    def on_delivery(mid: int, qos: int, err, kmsg) -> None:
        # Chạy trong luồng gọi producer.poll() (luồng chính)
        if err is not None:
            log(f"LOI ghi Kafka: {err}; thoat de khoi dong lai, broker se gui lai goi chua xac nhan")
            fatal.set()
            return
        client.ack(mid, qos)
        with stats_lock:
            stats["delivered"] += 1

    def on_connect(c, userdata, flags, reason_code, properties):
        log(f"Da noi MQTT ({reason_code}); dang ky {TOPIC_FILTER} (QoS 1)")
        c.subscribe(TOPIC_FILTER, qos=1)

    def on_message(c, userdata, msg):
        with stats_lock:
            stats["received"] += 1
        station = station_from_topic(msg.topic)
        if station is None:
            # Topic không đúng quy ước: vẫn chuyển tiếp (khóa rỗng) để không mất dữ liệu, ghi nhận để theo dõi
            with stats_lock:
                stats["bad_topic"] += 1
        while not stop.is_set():
            try:
                producer.produce(
                    KAFKA_TOPIC,
                    value=msg.payload,
                    key=station,
                    headers=[("mqtt_topic", msg.topic.encode("utf-8"))],
                    on_delivery=lambda err, kmsg, mid=msg.mid, qos=msg.qos: on_delivery(mid, qos, err, kmsg),
                )
                return
            except BufferError:
                time.sleep(0.05)  # hàng đợi nội bộ của producer đầy: chờ rồi thử lại

    client.on_connect = on_connect
    client.on_message = on_message

    def handle_signal(signum, frame):
        stop.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    while not stop.is_set():
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            break
        except OSError as exc:
            log(f"Chua noi duoc MQTT ({exc}); thu lai sau 2 giay")
            time.sleep(2)
    client.loop_start()

    last = time.monotonic()
    while not stop.is_set() and not fatal.is_set():
        producer.poll(0.1)
        if time.monotonic() - last >= 10:
            last = time.monotonic()
            with stats_lock:
                log(f"nhan {stats['received']}, da ghi Kafka va xac nhan {stats['delivered']}, "
                    f"topic sai quy uoc {stats['bad_topic']}")

    log("Dang dung bridge...")
    client.loop_stop()
    remaining = producer.flush(10)
    producer.poll(0)
    client.disconnect()
    if remaining:
        log(f"CANH BAO: con {remaining} goi chua duoc Kafka xac nhan; broker se gui lai")
    return 1 if fatal.is_set() else 0


if __name__ == "__main__":
    sys.exit(main())
