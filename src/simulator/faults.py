"""Chèn lỗi có chủ đích vào dòng gói tin của một trạm.

Các loại lỗi và mục đích kiểm tra (xem mục "Chèn lỗi có chủ đích" ở Chương 3):
  - missing        : một số trường đặt null (đếm mẫu hợp lệ, cờ đầy đủ)
  - spike          : một chất ô nhiễm nhân với hệ số lớn (quy tắc ngoại lệ Q7)
  - stuck          : một trường giữ nguyên giá trị trong một khoảng thời gian (quy tắc Q8)
  - invalid        : giá trị ngoài miền vật lý (quy tắc Q5)
  - clock_skew     : event_time lệch khỏi thời gian thực (quy tắc Q4)
  - late           : gửi trễ, giữ nguyên event_time (watermark, sai thứ tự)
  - dup_copy       : gửi lại cùng packet_id (khử trùng lặp)
  - offline_backfill: trạm mất kết nối, sau đó gửi bù theo thứ tự

Bộ sinh ngẫu nhiên của lỗi tách riêng khỏi bộ sinh tín hiệu, nên bật hoặc tắt lỗi không làm đổi
dữ liệu gốc (cùng hạt giống thì cùng tín hiệu).
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .config import FaultConfig
from .model import MEASUREMENTS, POLLUTANTS, format_ts


@dataclass
class Transmission:
    send_at: datetime
    packet: dict
    tags: list = field(default_factory=list)
    copy_no: int = 0


STUCK_CANDIDATES = POLLUTANTS + ("temperature", "humidity", "pressure")


class FaultInjector:
    def __init__(self, station_id: str, cfg: FaultConfig, seed: int):
        self.cfg = cfg
        self.rng = random.Random(f"{seed}-fault-{station_id}")
        self.offline_until = None
        self._backfill_idx = 0
        self.stuck = None  # dict(field, value, until)

    def _u(self, pair):
        return self.rng.uniform(pair[0], pair[1])

    def apply(self, packet: dict, sim_t: datetime, dt: float) -> list:
        cfg, r = self.cfg, self.rng
        pkt = dict(packet)
        tags = []
        if not cfg.enabled:
            return [Transmission(sim_t, pkt, tags)]

        # ---- Lỗi giá trị ----
        if r.random() < cfg.p_invalid:
            if r.random() < 0.5:
                f = r.choice([x for x in POLLUTANTS if pkt.get(x) is not None])
                pkt[f] = -round(abs(pkt[f]) + 0.1, 1)
            else:
                pkt["humidity"] = round(100.0 + r.uniform(5.0, 30.0), 1)
            tags.append("invalid")

        if r.random() < cfg.p_spike:
            f = r.choice(POLLUTANTS)
            if pkt.get(f) is not None:
                pkt[f] = round(pkt[f] * self._u(cfg.spike_factor), 1)
                tags.append("spike")

        if self.stuck and sim_t < self.stuck["until"]:
            pkt[self.stuck["field"]] = self.stuck["value"]
            tags.append("stuck")
        else:
            self.stuck = None
            p_stuck = 1.0 - math.exp(-cfg.stuck_per_day * dt / 86400.0)  # tốc độ theo thời gian, không phụ thuộc chu kỳ gửi
            if r.random() < p_stuck:
                f = r.choice(STUCK_CANDIDATES)
                self.stuck = {
                    "field": f,
                    "value": pkt.get(f),
                    "until": sim_t + timedelta(seconds=self._u(cfg.stuck_duration_s)),
                }
                tags.append("stuck")

        if r.random() < cfg.p_miss:
            k = r.randint(1, 3)
            for f in r.sample(MEASUREMENTS, k):
                pkt[f] = None
            tags.append("missing")

        if r.random() < cfg.p_clock_skew:
            sign = 1.0 if r.random() < 0.5 else -1.0
            skewed = sim_t + timedelta(seconds=sign * self._u(cfg.clock_skew_s))
            pkt["event_time"] = format_ts(skewed)
            tags.append("clock_skew")

        # ---- Lỗi giao nhận ----
        send_at = sim_t
        offline = False
        if self.offline_until is not None and sim_t >= self.offline_until:
            self.offline_until = None
            self._backfill_idx = 0
        if self.offline_until is None:
            p_off = 1.0 - math.exp(-cfg.offline_per_day * dt / 86400.0)
            if r.random() < p_off:
                self.offline_until = sim_t + timedelta(seconds=self._u(cfg.offline_duration_s))
                self._backfill_idx = 0
        if self.offline_until is not None:
            offline = True
            send_at = self.offline_until + timedelta(milliseconds=10 * self._backfill_idx)
            self._backfill_idx += 1
            tags.append("offline_backfill")
        elif r.random() < cfg.p_late:
            if r.random() < cfg.late_beyond_fraction:
                delay = self._u(cfg.late_beyond_delay_s)
                tags.append("late_beyond_watermark")
            else:
                delay = self._u(cfg.late_delay_s)
            send_at = sim_t + timedelta(seconds=delay)
            tags.append("late")

        out = [Transmission(send_at, pkt, list(tags), 0)]
        if r.random() < cfg.p_dup:
            dup_at = send_at + timedelta(seconds=self._u(cfg.dup_delay_s))
            out.append(Transmission(dup_at, dict(pkt), list(tags) + ["dup_copy"], 1))
        return out
