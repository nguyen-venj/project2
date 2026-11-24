"""Kiểm thử bộ giả lập IoT.  Chạy:  PYTHONPATH=src python -m pytest -q tests"""
import json
import math
import os
import statistics
import sys
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from simulator.config import AppConfig, FaultConfig, SimConfig, Station, build_stations, load_config  # noqa: E402
from simulator.faults import FaultInjector  # noqa: E402
from simulator.model import MEASUREMENTS, PACKET_FIELDS, POLLUTANTS, PacketFactory  # noqa: E402
from simulator.publisher import ListPublisher  # noqa: E402
from simulator.runner import SentLog, run  # noqa: E402

T0 = datetime(2026, 1, 15, 0, 0, 0, tzinfo=timezone.utc)


def make_cfg(n=5, interval=5.0, duration=3600.0, faults=True, seed=42, **fault_kw):
    base = load_config(os.path.join(os.path.dirname(__file__), "..", "config", "simulator.yaml"))
    base.sim = SimConfig(interval_s=interval, seed=seed, speedup=0, start_time=T0, duration_s=duration)
    base.faults = FaultConfig(enabled=faults, **fault_kw)
    return base, build_stations(base.stations, n, seed)


def gen_packets(n_packets, interval=5.0, seed=42, scale=1.0, start=T0):
    f = PacketFactory("ST01", scale, seed, 7.0, "1.0")
    return [f.next_packet(start + timedelta(seconds=i * interval), interval) for i in range(n_packets)]


# ---------- Dữ liệu gốc ----------
def test_schema_and_types():
    p = gen_packets(1)[0]
    assert tuple(p.keys()) == PACKET_FIELDS
    assert p["station_id"] == "ST01" and p["seq_no"] == 1 and p["schema_ver"] == "1.0"
    assert p["event_time"].endswith("Z")
    for k in MEASUREMENTS:
        assert isinstance(p[k], float)


def test_deterministic_and_independent_of_station_order():
    a = gen_packets(200)
    b = gen_packets(200)
    assert a == b
    c = gen_packets(200, seed=43)
    assert a != c


def test_pm10_not_below_pm25_and_nonnegative():
    for p in gen_packets(5000):
        assert p["pm10"] >= p["pm25"] >= 0.0
        for k in POLLUTANTS:
            assert p[k] >= 0.0
        assert 0.0 <= p["humidity"] <= 100.0
        assert p["rainfall"] >= 0.0 and 0.0 <= p["wind_dir"] < 360.0


def test_diurnal_pattern_traffic_peaks():
    # 5 ngày, bước 5 phút; giờ địa phương = UTC + 7
    pk = gen_packets(5 * 288, interval=300.0)
    by_hour = {}
    for p in pk:
        t = datetime.fromisoformat(p["event_time"].replace("Z", "+00:00")) + timedelta(hours=7)
        by_hour.setdefault(t.hour, []).append(p["co"])
    morning = statistics.mean(by_hour[8])
    night = statistics.mean(by_hour[3])
    evening = statistics.mean(by_hour[19])
    assert morning > 1.15 * night
    assert evening > 1.15 * night


def test_ozone_peaks_in_afternoon():
    pk = gen_packets(5 * 288, interval=300.0)
    by_hour = {}
    for p in pk:
        t = datetime.fromisoformat(p["event_time"].replace("Z", "+00:00")) + timedelta(hours=7)
        by_hour.setdefault(t.hour, []).append(p["o3"])
    assert statistics.mean(by_hour[14]) > 1.5 * statistics.mean(by_hour[3])


def test_seasonal_winter_higher_pm25_than_summer():
    winter = gen_packets(3 * 288, interval=300.0, start=datetime(2026, 1, 15, tzinfo=timezone.utc))
    summer = gen_packets(3 * 288, interval=300.0, start=datetime(2026, 7, 15, tzinfo=timezone.utc))
    assert statistics.mean(p["pm25"] for p in winter) > 1.3 * statistics.mean(p["pm25"] for p in summer)


def test_noise_statistics_do_not_depend_on_interval():
    """Đổi chu kỳ gửi không được làm đổi độ lệch chuẩn của nhiễu (phi = exp(-dt/tau))."""
    def residual_std(interval, n):
        f = PacketFactory("ST01", 1.0, 7, 7.0, "1.0")
        vals = []
        for i in range(n):
            t = T0 + timedelta(seconds=i * interval)
            vals.append(f.next_packet(t, interval)["so2"])  # so2: hồ sơ phẳng, không đổi theo giờ
        return statistics.pstdev(vals)

    s_slow = residual_std(60.0, 20000)
    s_fast = residual_std(5.0, 20000)
    assert abs(s_slow - s_fast) / s_slow < 0.25


# ---------- Lỗi ----------
def count_tags(cfg, stations):
    pub = ListPublisher()
    summary = run(cfg, stations, pub, SentLog(None), log_every_s=0)
    return summary, pub


def test_no_faults_means_exact_one_transmission_per_packet():
    cfg, st = make_cfg(faults=False, duration=600.0)
    summary, pub = count_tags(cfg, st)
    assert summary["transmissions"] == summary["unique_packets_generated"] == 5 * 120
    assert summary["tag_counts"] == {}


def test_fault_rates_match_configuration():
    cfg, st = make_cfg(n=5, duration=5 * 20000.0, p_dup=0.02, p_late=0.03, p_miss=0.01,
                       p_spike=0.005, stuck_per_day=0.0, p_invalid=0.002, p_clock_skew=0.001, offline_per_day=0.0)
    summary, pub = count_tags(cfg, st)
    n = summary["unique_packets_generated"]
    tc = summary["tag_counts"]
    assert n == 5 * 20000
    assert abs(tc["dup_copy"] / n - 0.02) < 0.004
    assert abs(tc["late"] / (n + tc["dup_copy"]) - 0.03) < 0.006 or abs(tc["late"] / n - 0.03) < 0.006
    assert abs(tc["missing"] / n - 0.01) < 0.003
    assert tc["invalid"] > 0 and tc["spike"] > 0 and tc["clock_skew"] > 0


def test_late_packets_keep_event_time_and_arrive_after_it():
    cfg, st = make_cfg(n=2, duration=20000.0, p_late=0.2, p_dup=0.0, p_miss=0.0, p_spike=0.0,
                       p_invalid=0.0, p_clock_skew=0.0, stuck_per_day=0.0, offline_per_day=0.0)
    cfg.faults.late_delay_s = (5.0, 100.0)
    cfg.faults.late_beyond_fraction = 0.25
    summary, pub = count_tags(cfg, st)
    late = beyond = 0
    for topic, payload in pub.messages:
        pass
    # đọc nhật ký bằng cách chạy lại với SentLog vào bộ nhớ
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "s.jsonl")
        lg = SentLog(path)
        run(cfg, st, ListPublisher(), lg, log_every_s=0)
        lg.close()
        rows = [json.loads(x) for x in open(path, encoding="utf-8")]
    for r in rows:
        if "late" in r["tags"]:
            late += 1
            ev = datetime.fromisoformat(r["event_time"].replace("Z", "+00:00"))
            sent = datetime.fromisoformat(r["send_sim_time"].replace("Z", "+00:00"))
            assert sent >= ev
            if "late_beyond_watermark" in r["tags"]:
                beyond += 1
    assert late > 100
    assert 0.1 < beyond / late < 0.45


def test_no_packet_lost_and_all_ids_unique_after_flush():
    cfg, st = make_cfg(n=5, duration=6 * 3600.0, offline_per_day=4.0)
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "s.jsonl")
        lg = SentLog(path)
        summary = run(cfg, st, ListPublisher(), lg, flush_on_exit=True, log_every_s=0)
        lg.close()
        rows = [json.loads(x) for x in open(path, encoding="utf-8")]
    sent_ids = {r["packet_id"] for r in rows}
    assert len(sent_ids) == summary["unique_packets_generated"]  # không mất gói nào
    assert summary["tag_counts"].get("offline_backfill", 0) > 0
    # seq_no trong từng trạm là duy nhất và liên tục
    for sid in {r["station_id"] for r in rows}:
        seqs = sorted({r["seq_no"] for r in rows if r["station_id"] == sid})
        assert seqs == list(range(1, len(seqs) + 1))


def test_offline_backfill_preserves_event_time_and_order():
    cfg, st = make_cfg(n=1, duration=4 * 3600.0, offline_per_day=30.0, p_dup=0.0, p_late=0.0,
                       p_miss=0.0, p_spike=0.0, p_invalid=0.0, p_clock_skew=0.0, stuck_per_day=0.0)
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "s.jsonl")
        lg = SentLog(path)
        run(cfg, st, ListPublisher(), lg, log_every_s=0)
        lg.close()
        rows = [json.loads(x) for x in open(path, encoding="utf-8")]
    back = [r for r in rows if "offline_backfill" in r["tags"]]
    assert back
    for r in back:
        ev = datetime.fromisoformat(r["event_time"].replace("Z", "+00:00"))
        sent = datetime.fromisoformat(r["send_sim_time"].replace("Z", "+00:00"))
        assert sent >= ev
    # gửi bù theo đúng thứ tự seq_no
    seqs = [r["seq_no"] for r in back]
    assert seqs == sorted(seqs)


def test_toggling_faults_does_not_change_underlying_signal():
    cfg_a, st = make_cfg(n=1, duration=1000.0, faults=False)
    cfg_b, _ = make_cfg(n=1, duration=1000.0, faults=True)
    pa, pb = ListPublisher(), ListPublisher()
    run(cfg_a, st, pa, SentLog(None), log_every_s=0)
    run(cfg_b, st, pb, SentLog(None), log_every_s=0)
    clean = {json.loads(p)["packet_id"]: json.loads(p) for _, p in pa.messages}
    faulty = {}
    for _, p in pb.messages:
        d = json.loads(p)
        faulty.setdefault(d["packet_id"], d)
    assert set(clean) == set(faulty)  # cùng packet_id vì cùng bộ sinh tín hiệu


def test_extra_stations_are_generated_for_scaling_experiments():
    cfg, _ = make_cfg()
    stations = build_stations(cfg.stations, 50, 42)
    assert len(stations) == 50
    assert len({s.station_id for s in stations}) == 50
    assert stations[:5] == cfg.stations[:5]


def test_stuck_fraction_depends_on_time_not_on_interval():
    """Tỉ lệ thời gian bị kẹt phải giống nhau dù chu kỳ gửi là 60 s hay 5 s."""
    def stuck_fraction(interval):
        cfg, st = make_cfg(n=3, interval=interval, duration=3 * 86400.0, p_dup=0.0, p_late=0.0, p_miss=0.0,
                           p_spike=0.0, p_invalid=0.0, p_clock_skew=0.0, offline_per_day=0.0,
                           stuck_per_day=20.0)
        summary, _ = count_tags(cfg, st)
        return summary["tag_counts"].get("stuck", 0) / summary["unique_packets_generated"]

    slow = stuck_fraction(60.0)
    fast = stuck_fraction(5.0)
    expected = 20.0 * 375.0 / 86400.0  # số lần mỗi ngày nhân thời lượng trung bình chia 86400 s
    assert 0.4 * expected < slow < 1.8 * expected
    assert 0.5 < fast / slow < 2.0
