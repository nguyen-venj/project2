"""Mô hình sinh dữ liệu quan trắc của một trạm.

Giá trị mỗi chất ô nhiễm: x(t) = max(0, mu * scale * f_ngay(t) * (1 + a * s(t)) + eps(t)),
trong đó f_ngay là hệ số theo giờ trong ngày (đỉnh vào giờ cao điểm), s(t) là phase theo mùa
(cos, bằng 1 vào giữa tháng 1 và -1 vào giữa tháng 7) và eps(t) là nhiễu tự tương quan bậc một.

Nhiễu được cập nhật với phi = exp(-dt/tau) và độ lệch chuẩn theo bước sqrt(1 - phi^2) * sigma
(dạng rời rạc của quá trình mean-reverting). Nhờ vậy độ lệch chuẩn dừng của nhiễu không phụ thuộc
vào chu kỳ gửi dt, và đổi tần suất gửi không làm đổi tính chất thống kê của dữ liệu.

Mọi hệ số là giả định để tạo dữ liệu có quy luật, không phải số liệu đo thật.
"""
from __future__ import annotations

import math
import random
import uuid
from datetime import datetime, timedelta, timezone

POLLUTANTS = ("pm25", "pm10", "co", "no2", "so2", "o3")
WEATHER = ("temperature", "humidity", "pressure", "wind_speed", "wind_dir", "rainfall")
MEASUREMENTS = POLLUTANTS + WEATHER
EXTRA_SENSOR_DEFS = ("pm1", "voc", "co2")
PACKET_FIELDS = ("packet_id", "station_id", "seq_no", "schema_ver", "event_time") + MEASUREMENTS


def format_ts(t: datetime) -> str:
    """Định dạng ISO 8601 UTC có mili giây, ví dụ 2026-01-15T08:00:05.500Z."""
    t = t.astimezone(timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def _circ_gauss(h: float, mu: float, s: float) -> float:
    d = abs(h - mu)
    d = min(d, 24.0 - d)
    return math.exp(-(d * d) / (2.0 * s * s))


def f_traffic(h: float) -> float:
    return (1.0 + 0.40 * _circ_gauss(h, 8.0, 1.5) + 0.50 * _circ_gauss(h, 19.0, 2.0)
            - 0.15 * _circ_gauss(h, 14.0, 3.0))


def f_flat(h: float) -> float:
    return 1.0


def f_afternoon(h: float) -> float:
    return 0.45 + 0.95 * _circ_gauss(h, 14.0, 3.0)


# mu: mức nền (ug/m3); profile: hệ số theo giờ; season: biên độ theo mùa (dương: cao vào mùa đông)
POLLUTANT_PARAMS = {
    "pm25": dict(mu=35.0, profile=f_traffic, season=0.35),
    "co": dict(mu=700.0, profile=f_traffic, season=0.20),
    "no2": dict(mu=45.0, profile=f_traffic, season=0.15),
    "so2": dict(mu=18.0, profile=f_flat, season=0.10),
    "o3": dict(mu=55.0, profile=f_afternoon, season=-0.25),
}

# (độ lệch chuẩn dừng, hằng số thời gian tau tính bằng giây)
NOISE = {
    "pm25": (0.12, 1800.0), "co": (0.10, 1200.0), "no2": (0.10, 1200.0),
    "so2": (0.10, 1200.0), "o3": (0.08, 1800.0),
    "temperature": (0.4, 1800.0), "humidity": (2.5, 1800.0), "pressure": (0.6, 7200.0),
    "wind_speed": (0.8, 900.0), "wind_dir": (25.0, 1800.0),
}


class StationSignal:
    """Trạng thái và bộ sinh dữ liệu của một trạm (xác định theo hạt giống và mã trạm)."""

    def __init__(self, station_id: str, scale: float, seed: int, utc_offset_hours: float = 7.0):
        self.station_id = station_id
        self.scale = scale
        self.offset = timedelta(hours=utc_offset_hours)
        self.rng = random.Random(f"{seed}-signal-{station_id}")
        self._extra_rng = random.Random(f"{seed}-extra-{station_id}")
        self.eps = {}
        self.wet = False
        self.intensity = 0.0
        self._started = False

    def _ar(self, key: str, sigma_abs: float, tau: float, dt: float) -> float:
        if not self._started:
            self.eps[key] = sigma_abs * self.rng.gauss(0.0, 1.0)
        else:
            phi = math.exp(-dt / tau)
            self.eps[key] = phi * self.eps[key] + sigma_abs * math.sqrt(1.0 - phi * phi) * self.rng.gauss(0.0, 1.0)
        return self.eps[key]

    def step(self, sim_t: datetime, dt: float, extra_sensors: tuple[str, ...] = ()) -> dict:
        """Sinh một bộ giá trị đo tại thời điểm sim_t (UTC)."""
        local = sim_t + self.offset
        hour = local.hour + local.minute / 60.0 + (local.second + local.microsecond / 1e6) / 3600.0
        doy = local.timetuple().tm_yday
        s = math.cos(2.0 * math.pi * (doy - 15) / 365.0)

        # Mưa: chuỗi Markov hai trạng thái (khô/ướt), mùa hè mưa nhiều hơn
        if self._started:
            p_start_h = 0.03 - 0.015 * s
            p_end_h = 0.5
            p_start = 1.0 - (1.0 - p_start_h) ** (dt / 3600.0)
            p_end = 1.0 - (1.0 - p_end_h) ** (dt / 3600.0)
            if self.wet:
                if self.rng.random() < p_end:
                    self.wet = False
                    self.intensity = 0.0
            else:
                if self.rng.random() < p_start:
                    self.wet = True
                    self.intensity = max(0.2, self.rng.expovariate(1.0 / 4.0))
        rainfall = self.intensity * dt / 3600.0 if self.wet else 0.0
        washout = 0.6 if self.wet else 1.0

        out = {}
        for key, p in POLLUTANT_PARAMS.items():
            base = p["mu"] * self.scale
            sig, tau = NOISE[key]
            eps = self._ar(key, sig * base, tau, dt)
            mean = base * p["profile"](hour) * (1.0 + p["season"] * s)
            if key == "pm25":
                mean *= washout
            out[key] = max(0.0, mean + eps)
        ratio = max(1.05, 1.45 + 0.10 * self.rng.gauss(0.0, 1.0))
        out["pm10"] = out["pm25"] * ratio

        t_mean = 23.0 - 6.5 * s
        temp = t_mean + 4.0 * math.cos(2.0 * math.pi * (hour - 14.0) / 24.0) + self._ar("temperature", NOISE["temperature"][0], NOISE["temperature"][1], dt)
        hum = 78.0 - 1.8 * (temp - 23.0) + (8.0 if self.wet else 0.0) + self._ar("humidity", NOISE["humidity"][0], NOISE["humidity"][1], dt)
        pres = 1013.0 - 4.0 * s + self._ar("pressure", NOISE["pressure"][0], NOISE["pressure"][1], dt)
        ws = max(0.0, 2.0 + self._ar("wind_speed", NOISE["wind_speed"][0], NOISE["wind_speed"][1], dt))
        wd = (90.0 - 45.0 * s + self._ar("wind_dir", NOISE["wind_dir"][0], NOISE["wind_dir"][1], dt)) % 360.0

        out["temperature"] = temp
        out["humidity"] = min(100.0, max(20.0, hum))
        out["pressure"] = pres
        out["wind_speed"] = ws
        out["wind_dir"] = wd
        out["rainfall"] = rainfall
        self._started = True

        digits = {"pm25": 1, "pm10": 1, "co": 0, "no2": 1, "so2": 1, "o3": 1, "temperature": 1,
                  "humidity": 1, "pressure": 1, "wind_speed": 2, "wind_dir": 0, "rainfall": 2}
        res = {k: round(out[k], digits[k]) for k in MEASUREMENTS}
        res["wind_dir"] = res["wind_dir"] % 360.0  # làm tròn 359,6 thành 360 thì đưa về 0
        for sensor in extra_sensors:
            if sensor == "pm1":
                res["pm1"] = round(
                    max(0.0, res["pm25"] * max(0.50, min(0.85, 0.65 + 0.05 * self._extra_rng.gauss(0.0, 1.0)))),
                    1,
                )
            elif sensor == "voc":
                res["voc"] = round(
                    max(10.0, 120.0 * self.scale * f_traffic(hour) + 25.0 * self._extra_rng.gauss(0.0, 1.0)),
                    1,
                )
            elif sensor == "co2":
                res["co2"] = round(
                    max(380.0, 420.0 + 35.0 * self.scale * f_traffic(hour) + 12.0 * self._extra_rng.gauss(0.0, 1.0)),
                    1,
                )
        return res


class PacketFactory:
    """Tạo gói tin đúng schema (packet_id, seq_no tăng dần theo trạm, event_time UTC)."""

    def __init__(
        self,
        station_id: str,
        scale: float,
        seed: int,
        utc_offset_hours: float,
        schema_ver: str,
        extra_sensors: tuple[str, ...] = (),
    ):
        self.station_id = station_id
        self.schema_ver = schema_ver
        self.extra_sensors = tuple(extra_sensors)
        self.signal = StationSignal(station_id, scale, seed, utc_offset_hours)
        self._id_rng = random.Random(f"{seed}-id-{station_id}")
        self.seq_no = 0

    def next_packet(self, sim_t: datetime, dt: float) -> dict:
        values = self.signal.step(sim_t, dt, extra_sensors=self.extra_sensors)
        self.seq_no += 1
        packet = {
            "packet_id": str(uuid.UUID(int=self._id_rng.getrandbits(128), version=4)),
            "station_id": self.station_id,
            "seq_no": self.seq_no,
            "schema_ver": self.schema_ver,
            "event_time": format_ts(sim_t),
        }
        packet.update(values)
        return packet
