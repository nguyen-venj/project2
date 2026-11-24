"""Đối soát: các gói bộ giả lập đã gửi (nhật ký JSONL) với các gói có trong topic Kafka.

Chạy (trong container spark hoặc app, có thư viện confluent-kafka):
  docker compose exec spark python scripts/ops/reconcile_kafka.py --sent-log data/sent_log/sent_<run>.jsonl

Kết quả mong đợi khi toàn chuỗi chạy đúng:
  - số mã gói bị thiếu trong Kafka = 0 (không mất gói nào);
  - số bản ghi trong Kafka cho lần chạy này >= số lần gửi (bằng nhau nếu bridge không bị khởi động lại;
    lớn hơn nếu bridge chạy lại và broker gửi lại các gói chưa xác nhận: đây là at-least-once).
Mã thoát 0 nếu không thiếu gói nào, 1 nếu thiếu.
"""
import argparse
import json
import os
import time
import uuid

from confluent_kafka import Consumer


def load_sent(path):
    ids, transmissions = set(), 0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            rec = json.loads(line)
            ids.add(rec["packet_id"])
            transmissions += 1
    return ids, transmissions


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sent-log", required=True)
    ap.add_argument("--topic", default="aq.telemetry.raw")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--idle-seconds", type=float, default=20.0,
                    help="dừng khi không có thông điệp mới trong khoảng này")
    args = ap.parse_args()

    sent_ids, sent_transmissions = load_sent(args.sent_log)
    print(f"Nhat ky: {len(sent_ids)} ma goi khac nhau, {sent_transmissions} lan gui")

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": f"reconcile-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([args.topic])

    seen_ids = set()
    kafka_for_run = unrelated = parse_errors = 0
    last_msg = time.monotonic()
    started = time.monotonic()
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            if time.monotonic() - last_msg > args.idle_seconds and time.monotonic() - started > args.idle_seconds:
                break
            continue
        if msg.error():
            print("Loi Kafka:", msg.error())
            continue
        last_msg = time.monotonic()
        try:
            pid = json.loads(msg.value().decode("utf-8"))["packet_id"]
        except Exception:
            parse_errors += 1
            continue
        if pid in sent_ids:
            kafka_for_run += 1
            seen_ids.add(pid)
        else:
            unrelated += 1
    consumer.close()

    missing = sent_ids - seen_ids
    print(f"Kafka: {kafka_for_run} ban ghi thuoc lan chay nay, {len(seen_ids)} ma goi khac nhau")
    print(f"Ban ghi khong thuoc lan chay nay (lan chay khac): {unrelated}; khong phan tich duoc: {parse_errors}")
    print(f"So lan gui theo nhat ky: {sent_transmissions}; trong Kafka: {kafka_for_run}; "
          f"chenh lech (>= 0 nghia la co gui lai): {kafka_for_run - sent_transmissions}")
    if missing:
        print(f"THIEU {len(missing)} ma goi trong Kafka (vi du: {sorted(missing)[:3]})")
        return 1
    print("DOI SOAT THANH CONG: khong mat goi nao tu bo gia lap den Kafka.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
