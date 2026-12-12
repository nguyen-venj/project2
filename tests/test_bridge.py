"""Kiểm thử tự động cho Bridge MQTT -> Kafka (mức giao at-least-once và phân tích topic)."""
from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "src"))

from bridge.bridge import station_from_topic  # noqa: E402


def test_station_from_topic_valid_and_invalid() -> None:
    assert station_from_topic("aq/CG/ST01/telemetry") == "ST01"
    assert station_from_topic("aq/HK/ST03/telemetry") == "ST03"
    assert station_from_topic("aq/CG/ST01/status") is None
    assert station_from_topic("other/CG/ST01/telemetry") is None
    assert station_from_topic("aq/ST01/telemetry") is None


def test_bridge_manual_ack_at_least_once_semantics(monkeypatch) -> None:
    """Chỉ xác nhận PUBACK MQTT sau khi Kafka xác nhận ghi thành công; không ack khi Kafka lỗi."""
    import bridge.bridge as br

    acked = []
    produced = []

    class FakeKafkaProducer:
        def __init__(self):
            self.callbacks = []

        def produce(self, topic, value, key, headers, on_delivery):
            produced.append((topic, value, key, headers))
            self.callbacks.append(on_delivery)

        def poll(self, timeout):
            # Giao 2 thông điệp: gói 1 thành công, gói 2 lỗi Kafka
            if len(self.callbacks) >= 2:
                cb1 = self.callbacks.pop(0)
                cb2 = self.callbacks.pop(0)
                cb1(None, None)
                cb2("BROKER_TIMEOUT", None)
                br.stop.set()

        def flush(self, timeout):
            return 0

    class FakeMqttClient:
        def __init__(self, *args, **kwargs):
            self.clean_session = kwargs.get("clean_session")
            self.manual_ack = kwargs.get("manual_ack")
            self.on_connect = None
            self.on_message = None

        def connect(self, host, port, keepalive=30):
            pass

        def subscribe(self, topic, qos=1):
            pass

        def loop_start(self):
            assert self.clean_session is False
            assert self.manual_ack is True
            self.on_connect(self, None, None, 0, None)
            self.on_message(self, None, SimpleNamespace(topic="aq/CG/ST01/telemetry", payload=b'{"packet_id":"1"}', mid=101, qos=1))
            self.on_message(self, None, SimpleNamespace(topic="aq/HK/ST03/telemetry", payload=b'{"packet_id":"2"}', mid=102, qos=1))

        def ack(self, mid, qos):
            acked.append((mid, qos))

        def loop_stop(self):
            pass

        def disconnect(self):
            pass

    br.fatal.clear()
    br.stop.clear()
    monkeypatch.setattr(br, "make_producer", lambda: FakeKafkaProducer())
    monkeypatch.setattr(br.mqtt, "Client", FakeMqttClient)

    rc = br.main()
    assert rc == 1
    assert br.fatal.is_set()
    assert acked == [(101, 1)]
    assert len(produced) == 2
    assert produced[0][2] == "ST01"
    assert produced[1][2] == "ST03"
