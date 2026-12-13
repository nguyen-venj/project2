"""Chạy bộ giả lập IoT:  python -m simulator.main [tùy chọn]

Ví dụ:
  python -m simulator.main --stations 5 --interval 5 --duration 600 --speedup 10
  python -m simulator.main --dry-run --duration 60 --speedup 0 | head
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
from dataclasses import replace
from datetime import datetime, timezone

from .config import build_stations, load_config, parse_time
from .publisher import MqttPublisher, StdoutPublisher
from .runner import SentLog, run


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Bộ giả lập trạm quan trắc IoT")
    p.add_argument("--config", default="config/simulator.yaml")
    p.add_argument("--stations", type=int, default=None, help="số trạm (lớn hơn số trạm khai báo thì sinh thêm)")
    p.add_argument("--interval", type=float, default=None, help="chu kỳ gửi gói (giây, mô phỏng)")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--speedup", type=float, default=None, help="1 = thời gian thực, 0 = nhanh nhất có thể")
    p.add_argument("--duration", type=float, default=None, help="thời lượng mô phỏng (giây)")
    p.add_argument("--start-time", default=None, help="thời điểm mô phỏng bắt đầu (ISO 8601, UTC)")
    p.add_argument("--schema-ver", default=None, help="phiên bản schema của gói tin")
    p.add_argument("--extra-sensors", default=None, help="danh sách cảm biến mở rộng cách nhau bởi dấu phẩy (vd: pm1,voc)")
    p.add_argument("--topic-template", default=None, help="mẫu MQTT topic (vd: bench/{district_code}/{station_id}/telemetry)")
    p.add_argument("--no-faults", action="store_true", help="tắt chèn lỗi")
    p.add_argument("--dry-run", action="store_true", help="in gói ra màn hình, không gửi MQTT")
    p.add_argument("--mqtt-host", default=None)
    p.add_argument("--mqtt-port", type=int, default=None)
    p.add_argument("--qos", type=int, default=None, choices=[0, 1, 2])
    p.add_argument("--out-dir", default=None, help="thư mục ghi nhật ký đối chứng")
    p.add_argument("--no-flush", action="store_true", help="không gửi nốt các gói còn chờ khi kết thúc")
    p.add_argument("--log-every", type=float, default=10.0)
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    cfg = load_config(args.config)

    sim = cfg.sim
    if args.interval is not None:
        sim.interval_s = args.interval
    if args.seed is not None:
        sim.seed = args.seed
    if args.speedup is not None:
        sim.speedup = args.speedup
    if args.duration is not None:
        sim.duration_s = args.duration
    if args.start_time is not None:
        sim.start_time = parse_time(args.start_time)
    if args.schema_ver is not None:
        sim.schema_ver = str(args.schema_ver)
    if args.extra_sensors is not None:
        sim.extra_sensors = tuple(x.strip() for x in args.extra_sensors.split(",") if x.strip())
    if args.topic_template is not None:
        cfg.mqtt.topic_template = str(args.topic_template)
    if args.no_faults:
        cfg.faults.enabled = False

    cfg.mqtt.host = args.mqtt_host or os.environ.get("MQTT_HOST") or cfg.mqtt.host
    cfg.mqtt.port = args.mqtt_port or int(os.environ.get("MQTT_PORT", cfg.mqtt.port))
    if args.qos is not None:
        cfg.mqtt.qos = args.qos
    if args.out_dir:
        cfg.sent_log_dir = args.out_dir

    n = args.stations if args.stations is not None else len(cfg.stations)
    stations = build_stations(cfg.stations, n, sim.seed)

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_path = os.path.join(cfg.sent_log_dir, f"sent_{run_id}.jsonl")
    summary_path = os.path.join(cfg.sent_log_dir, f"summary_{run_id}.json")

    if args.dry_run:
        publisher = StdoutPublisher()
    else:
        publisher = MqttPublisher(cfg.mqtt.host, cfg.mqtt.port, client_id=f"aq-simulator-{run_id}")

    stop = {"flag": False}

    def handler(signum, frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)

    sent_log = SentLog(log_path)
    summary = run(cfg, stations, publisher, sent_log, stop_flag=lambda: stop["flag"],
                  flush_on_exit=not args.no_flush, log_every_s=0 if args.dry_run else args.log_every)
    sent_log.close()

    summary["sent_log"] = log_path
    os.makedirs(cfg.sent_log_dir, exist_ok=True)
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, ensure_ascii=False, indent=2)

    out = sys.stderr if args.dry_run else sys.stdout
    print("TOM TAT:", json.dumps(summary, ensure_ascii=False, indent=2), file=out)
    print(f"Nhat ky doi chung: {log_path}", file=out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
