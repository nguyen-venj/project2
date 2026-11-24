"""Kiểm tra 3: gửi và nhận một gói tin qua broker MQTT (Mosquitto) với QoS 1.

Chạy:  docker compose exec spark python scripts/smoke/smoke_3_mqtt.py
Kết quả mong đợi: in ra gói tin nhận được trên topic aq/<quận>/<trạm>/telemetry.
"""
import json
import os
import threading
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

HOST = os.environ.get("MQTT_HOST", "mosquitto")
PORT = int(os.environ.get("MQTT_PORT", "1883"))
TOPIC = "aq/ba-dinh/ST01/telemetry"

received = threading.Event()
payload_seen = {}


def on_connect(client, userdata, flags, reason_code, properties):
    client.subscribe("aq/+/+/telemetry", qos=1)


def on_message(client, userdata, msg):
    payload_seen["topic"] = msg.topic
    payload_seen["payload"] = json.loads(msg.payload.decode("utf-8"))
    received.set()


sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
sub.on_connect = on_connect
sub.on_message = on_message
sub.connect(HOST, PORT)
sub.loop_start()

pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
pub.connect(HOST, PORT)
pub.loop_start()

message = {
    "packet_id": str(uuid.uuid4()),
    "station_id": "ST01",
    "seq_no": 1,
    "event_time": datetime.now(timezone.utc).isoformat(),
    "pm25": 25.3,
}
# Đợi subscriber đăng ký xong trước khi gửi
threading.Event().wait(1.0)
info = pub.publish(TOPIC, json.dumps(message), qos=1)
info.wait_for_publish(timeout=5)

ok = received.wait(timeout=10)
pub.loop_stop()
sub.loop_stop()

assert ok, "Khong nhan duoc goi tin qua MQTT trong 10 giay"
print("Topic:", payload_seen["topic"])
print("Goi tin:", payload_seen["payload"])
assert payload_seen["payload"]["packet_id"] == message["packet_id"]
print("KIEM TRA 3 THANH CONG: MQTT (QoS 1) gui va nhan duoc goi tin.")
