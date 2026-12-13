"""Vòng lặp mô phỏng: sinh gói tin, chèn lỗi, gửi theo thời gian mô phỏng, ghi nhật ký đối chứng."""
from __future__ import annotations

import heapq
import itertools
import json
import os
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

from .config import AppConfig
from .faults import FaultInjector
from .model import PacketFactory, format_ts


class SentLog:
    """Ghi mỗi lần truyền một dòng JSON (JSONL) để đối soát với Bronze ở tuần 7."""

    def __init__(self, path: str | None):
        self.path = path
        self._fh = None
        if path:
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            self._fh = open(path, "w", encoding="utf-8")

    def write(self, rec: dict) -> None:
        if self._fh:
            self._fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def close(self) -> None:
        if self._fh:
            self._fh.close()


def run(cfg: AppConfig, stations: list, publisher, sent_log: SentLog,
        stop_flag=None, flush_on_exit: bool = True, log_every_s: float = 10.0) -> dict:
    """Chạy mô phỏng và trả về bản tóm tắt.

    Thời gian mô phỏng tiến theo chu kỳ interval_s. Gói được gửi khi thời gian mô phỏng đạt
    thời điểm gửi dự kiến (send_at); gói gửi trễ và gói trùng nằm trong hàng đợi ưu tiên.
    Độ phân giải thời điểm gửi là một chu kỳ.
    """
    sim = cfg.sim
    dt = sim.interval_s
    sim_start = sim.start_time or datetime.now(timezone.utc)
    topic_of = {st.station_id: cfg.mqtt.topic_template.format(
        district_code=st.district_code, station_id=st.station_id) for st in stations}

    factories = {
        st.station_id: PacketFactory(
            st.station_id,
            st.scale,
            sim.seed,
            sim.utc_offset_hours,
            sim.schema_ver,
            extra_sensors=sim.extra_sensors,
        )
        for st in stations
    }
    injectors = {st.station_id: FaultInjector(st.station_id, cfg.faults, sim.seed) for st in stations}

    heap, counter = [], itertools.count()
    stats = Counter()
    per_station = defaultdict(Counter)
    unique_ids = {}
    wall0 = time.monotonic()
    max_lag, last_report = 0.0, wall0

    def send(item_send_at, packet, tags, copy_no, station_id, wall_now):
        payload = json.dumps(packet, ensure_ascii=False, separators=(",", ":"))
        publisher.publish(topic_of[station_id], payload, cfg.mqtt.qos)
        stats["transmissions"] += 1
        per_station[station_id]["transmissions"] += 1
        for tag in tags:
            stats[f"tag_{tag}"] += 1
        sent_log.write({
            "send_sim_time": format_ts(item_send_at),
            "wall_time": datetime.fromtimestamp(wall_now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "packet_id": packet["packet_id"],
            "station_id": station_id,
            "seq_no": packet["seq_no"],
            "event_time": packet["event_time"],
            "copy_no": copy_no,
            "tags": tags,
        })

    k = 0
    while True:
        if stop_flag is not None and stop_flag():
            stats["stopped_early"] = 1
            break
        elapsed_sim = k * dt
        if sim.duration_s is not None and elapsed_sim >= sim.duration_s:
            break
        sim_t = sim_start + timedelta(seconds=elapsed_sim)

        for st in stations:
            sid = st.station_id
            packet = factories[sid].next_packet(sim_t, dt)
            unique_ids[packet["packet_id"]] = sid
            per_station[sid]["generated"] += 1
            for tr in injectors[sid].apply(packet, sim_t, dt):
                heapq.heappush(heap, (tr.send_at, next(counter), sid, tr))

        wall_now = time.time()
        while heap and heap[0][0] <= sim_t:
            send_at, _, sid, tr = heapq.heappop(heap)
            send(send_at, tr.packet, tr.tags, tr.copy_no, sid, wall_now)

        k += 1
        if sim.speedup and sim.speedup > 0:
            target = wall0 + (k * dt) / sim.speedup
            now = time.monotonic()
            if target > now:
                time.sleep(target - now)
            else:
                max_lag = max(max_lag, now - target)

        if log_every_s and time.monotonic() - last_report >= log_every_s:
            last_report = time.monotonic()
            print(f"[{format_ts(sim_t)}] da tao {len(unique_ids)} goi, da gui {stats['transmissions']} lan, "
                  f"cho gui {len(heap)}, tre toi da {max_lag:.2f}s", flush=True)

    # Các gói còn chờ trong hàng đợi (gửi trễ, gửi bù) được gửi nốt khi kết thúc
    leftover = len(heap)
    if flush_on_exit:
        wall_now = time.time()
        while heap:
            send_at, _, sid, tr = heapq.heappop(heap)
            send(send_at, tr.packet, tr.tags + ["flushed_on_exit"], tr.copy_no, sid, wall_now)
    publisher.close()

    summary = {
        "config": {
            "stations": len(stations), "interval_s": dt, "seed": sim.seed, "speedup": sim.speedup,
            "duration_s": sim.duration_s, "faults_enabled": cfg.faults.enabled,
            "sim_start": format_ts(sim_start),
            "schema_ver": sim.schema_ver,
            "extra_sensors": list(sim.extra_sensors),
        },
        "unique_packets_generated": len(unique_ids),
        "transmissions": stats["transmissions"],
        "pending_at_end": leftover,
        "flushed_on_exit": bool(flush_on_exit),
        "max_lag_s": round(max_lag, 3),
        "wall_seconds": round(time.monotonic() - wall0, 3),
        "tag_counts": {k.removeprefix("tag_"): v for k, v in sorted(stats.items()) if k.startswith("tag_")},
        "per_station": {sid: dict(c) for sid, c in per_station.items()},
    }
    return summary
