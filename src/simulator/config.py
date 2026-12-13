"""Đọc cấu hình bộ giả lập IoT từ file YAML, kết hợp tham số dòng lệnh."""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

import yaml


@dataclass(frozen=True)
class Station:
    station_id: str
    district_code: str
    district_name: str
    lat: float
    lon: float
    scale: float = 1.0


@dataclass
class FaultConfig:
    enabled: bool = True
    p_miss: float = 0.01
    p_spike: float = 0.005
    stuck_per_day: float = 2.0
    p_dup: float = 0.02
    p_late: float = 0.03
    p_invalid: float = 0.002
    p_clock_skew: float = 0.001
    stuck_duration_s: tuple = (150.0, 600.0)
    spike_factor: tuple = (3.0, 10.0)
    late_delay_s: tuple = (5.0, 300.0)
    late_beyond_fraction: float = 0.10
    late_beyond_delay_s: tuple = (720.0, 1800.0)
    dup_delay_s: tuple = (0.0, 5.0)
    clock_skew_s: tuple = (600.0, 3600.0)
    offline_per_day: float = 0.3
    offline_duration_s: tuple = (120.0, 600.0)


@dataclass
class SimConfig:
    interval_s: float = 5.0
    seed: int = 42
    speedup: float = 1.0
    utc_offset_hours: float = 7.0
    start_time: Optional[datetime] = None
    duration_s: Optional[float] = None
    schema_ver: str = "1.0"
    extra_sensors: tuple[str, ...] = ()


@dataclass
class MqttConfig:
    host: str = "mosquitto"
    port: int = 1883
    qos: int = 1
    topic_template: str = "aq/{district_code}/{station_id}/telemetry"


@dataclass
class AppConfig:
    sim: SimConfig = field(default_factory=SimConfig)
    mqtt: MqttConfig = field(default_factory=MqttConfig)
    faults: FaultConfig = field(default_factory=FaultConfig)
    stations: list = field(default_factory=list)
    sent_log_dir: str = "data/sent_log"


def parse_time(value) -> Optional[datetime]:
    """Chuyển chuỗi ISO 8601 (hoặc datetime) thành datetime UTC có múi giờ."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _tuple2(value, default):
    if value is None:
        return default
    return (float(value[0]), float(value[1]))


def load_config(path: str) -> AppConfig:
    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    s = raw.get("simulation", {})
    sim = SimConfig(
        interval_s=float(s.get("interval_s", 5.0)),
        seed=int(s.get("seed", 42)),
        speedup=float(s.get("speedup", 1.0)),
        utc_offset_hours=float(s.get("utc_offset_hours", 7)),
        start_time=parse_time(s.get("start_time")),
        duration_s=(float(s["duration_s"]) if s.get("duration_s") is not None else None),
        schema_ver=str(s.get("schema_ver", "1.0")),
        extra_sensors=tuple(str(x).strip() for x in (s.get("extra_sensors") or ()) if str(x).strip()),
    )

    m = raw.get("mqtt", {})
    mqtt_cfg = MqttConfig(
        host=str(m.get("host", "mosquitto")),
        port=int(m.get("port", 1883)),
        qos=int(m.get("qos", 1)),
        topic_template=str(m.get("topic_template", MqttConfig.topic_template)),
    )

    f = raw.get("faults", {})
    d = FaultConfig()
    faults = FaultConfig(
        enabled=bool(f.get("enabled", True)),
        p_miss=float(f.get("p_miss", d.p_miss)),
        p_spike=float(f.get("p_spike", d.p_spike)),
        stuck_per_day=float(f.get("stuck_per_day", d.stuck_per_day)),
        p_dup=float(f.get("p_dup", d.p_dup)),
        p_late=float(f.get("p_late", d.p_late)),
        p_invalid=float(f.get("p_invalid", d.p_invalid)),
        p_clock_skew=float(f.get("p_clock_skew", d.p_clock_skew)),
        stuck_duration_s=_tuple2(f.get("stuck_duration_s"), d.stuck_duration_s),
        spike_factor=_tuple2(f.get("spike_factor"), d.spike_factor),
        late_delay_s=_tuple2(f.get("late_delay_s"), d.late_delay_s),
        late_beyond_fraction=float(f.get("late_beyond_fraction", d.late_beyond_fraction)),
        late_beyond_delay_s=_tuple2(f.get("late_beyond_delay_s"), d.late_beyond_delay_s),
        dup_delay_s=_tuple2(f.get("dup_delay_s"), d.dup_delay_s),
        clock_skew_s=_tuple2(f.get("clock_skew_s"), d.clock_skew_s),
        offline_per_day=float(f.get("offline_per_day", d.offline_per_day)),
        offline_duration_s=_tuple2(f.get("offline_duration_s"), d.offline_duration_s),
    )

    stations = [
        Station(
            station_id=str(st["station_id"]),
            district_code=str(st["district_code"]),
            district_name=str(st.get("district_name", st["district_code"])),
            lat=float(st["lat"]),
            lon=float(st["lon"]),
            scale=float(st.get("scale", 1.0)),
        )
        for st in raw.get("stations", [])
    ]

    out = raw.get("output", {})
    return AppConfig(
        sim=sim,
        mqtt=mqtt_cfg,
        faults=faults,
        stations=stations,
        sent_log_dir=str(out.get("sent_log_dir", "data/sent_log")),
    )


def build_stations(base: list, n: int, seed: int) -> list:
    """Lấy n trạm: dùng các trạm đã khai báo, nếu thiếu thì sinh thêm trạm giả để thử mở rộng.

    Trạm sinh thêm lần lượt mượn quận của các trạm đã khai báo, lệch tọa độ nhẹ và có hệ số
    mức nền ngẫu nhiên (cố định theo hạt giống).
    """
    if not base:
        raise ValueError("Cấu hình chưa có trạm nào")
    if n <= len(base):
        return list(base[:n])
    stations = list(base)
    for i in range(len(base), n):
        ref = base[i % len(base)]
        rng = random.Random(f"{seed}-extra-station-{i}")
        stations.append(
            Station(
                station_id=f"ST{i + 1:02d}",
                district_code=ref.district_code,
                district_name=ref.district_name,
                lat=round(ref.lat + rng.uniform(-0.01, 0.01), 5),
                lon=round(ref.lon + rng.uniform(-0.01, 0.01), 5),
                scale=round(rng.uniform(0.7, 1.4), 2),
            )
        )
    return stations
