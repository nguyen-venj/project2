"""Các cách gửi gói tin của bộ giả lập."""
from __future__ import annotations

import sys
import threading
import time


class ListPublisher:
    """Gom gói tin vào danh sách (dùng cho kiểm thử)."""

    def __init__(self):
        self.messages = []

    def publish(self, topic: str, payload: str, qos: int = 1) -> None:
        self.messages.append((topic, payload))

    def close(self) -> None:
        pass


class StdoutPublisher:
    """In mỗi gói ra màn hình theo dạng 'topic<TAB>payload' (chế độ --dry-run)."""

    def __init__(self, stream=None):
        self.stream = stream or sys.stdout

    def publish(self, topic: str, payload: str, qos: int = 1) -> None:
        self.stream.write(f"{topic}\t{payload}\n")

    def close(self) -> None:
        self.stream.flush()


class MqttPublisher:
    """Gửi qua MQTT bằng paho-mqtt 2.x; đếm số gói đã được broker xác nhận."""

    def __init__(self, host: str, port: int, client_id: str, connect_timeout_s: float = 60.0):
        import paho.mqtt.client as mqtt

        self._mqtt = mqtt
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
        self.client.max_inflight_messages_set(1000)
        self.client.max_queued_messages_set(0)  # 0 = không giới hạn hàng đợi phía client
        self._lock = threading.Lock()
        self.published = 0
        self.acked = 0
        self.client.on_publish = self._on_publish

        deadline = time.monotonic() + connect_timeout_s
        while True:
            try:
                self.client.connect(host, port, keepalive=30)
                break
            except OSError as exc:
                if time.monotonic() > deadline:
                    raise
                print(f"Chua noi duoc broker MQTT ({exc}); thu lai...", flush=True)
                time.sleep(2)
        self.client.loop_start()

    def _on_publish(self, client, userdata, mid, reason_code=None, properties=None):
        with self._lock:
            self.acked += 1

    def publish(self, topic: str, payload: str, qos: int = 1) -> None:
        info = self.client.publish(topic, payload, qos=qos)
        if info.rc != self._mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"Gui MQTT that bai, ma loi {info.rc}")
        with self._lock:
            self.published += 1

    def close(self, wait_s: float = 30.0) -> None:
        """Đợi các gói còn chờ xác nhận rồi ngắt kết nối."""
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            with self._lock:
                if self.acked >= self.published:
                    break
            time.sleep(0.05)
        with self._lock:
            pending = self.published - self.acked
        if pending:
            print(f"CANH BAO: con {pending} goi chua duoc broker xac nhan.", flush=True)
        self.client.loop_stop()
        self.client.disconnect()
