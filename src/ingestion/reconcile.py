"""Đối soát tính toàn vẹn dữ liệu giữa nhật ký gửi của simulator và bảng Delta tầng Bronze."""
from __future__ import annotations

import json
from collections import defaultdict
from typing import Iterable

from .bronze import BRONZE_COLUMNS
from .config import resolve_storage_path

REQUIRED_METADATA_COLUMNS = (
    "payload_raw",
    "source_stream",
    "source_partition",
    "source_offset",
    "ingest_time",
    "ingest_date",
)


def load_sent_log(path: str) -> dict:
    """Đọc nhật ký đối chứng JSONL của simulator và gom nhóm theo trạm."""
    sent_ids: set[str] = set()
    sent_transmissions = 0
    per_station_ids: dict[str, set[str]] = defaultdict(set)
    per_station_transmissions: dict[str, int] = defaultdict(int)

    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            pid = rec["packet_id"]
            sid = rec["station_id"]
            sent_ids.add(pid)
            sent_transmissions += 1
            per_station_ids[sid].add(pid)
            per_station_transmissions[sid] += 1

    return {
        "sent_ids": sent_ids,
        "sent_transmissions": sent_transmissions,
        "per_station_ids": dict(per_station_ids),
        "per_station_transmissions": dict(per_station_transmissions),
    }


def evaluate_reconciliation(
    sent_info: dict,
    bronze_rows: Iterable[dict],
    total_bronze_rows: int,
    distinct_natural_keys: int,
    null_metadata_counts: dict[str, int],
    partition_columns: list[str],
    table_stats: dict | None = None,
) -> dict:
    """Tính kết quả đối soát tổng thể và theo từng trạm từ số liệu tổng hợp của bảng Bronze."""
    sent_ids: set[str] = sent_info["sent_ids"]
    sent_transmissions: int = sent_info["sent_transmissions"]
    per_station_sent_ids: dict[str, set[str]] = sent_info["per_station_ids"]
    per_station_sent_tx: dict[str, int] = sent_info["per_station_transmissions"]

    seen_ids: set[str] = set()
    bronze_rows_for_run = 0
    unrelated_rows = 0
    parse_errors = 0
    station_seen_ids: dict[str, set[str]] = defaultdict(set)
    station_bronze_rows: dict[str, int] = defaultdict(int)

    for row in bronze_rows:
        pid = row.get("packet_id")
        sid = row.get("station_id")
        cnt = int(row.get("row_count", 1))
        if not pid:
            parse_errors += cnt
            continue
        if pid in sent_ids:
            seen_ids.add(pid)
            bronze_rows_for_run += cnt
            if sid:
                station_seen_ids[sid].add(pid)
                station_bronze_rows[sid] += cnt
        else:
            unrelated_rows += cnt

    missing_ids = sorted(sent_ids - seen_ids)
    duplicate_natural_keys = total_bronze_rows - distinct_natural_keys
    null_meta_total = sum(int(v) for v in null_metadata_counts.values())

    per_station = {}
    for sid in sorted(per_station_sent_ids):
        s_sent_ids = per_station_sent_ids[sid]
        s_seen_ids = station_seen_ids.get(sid, set())
        s_missing = len(s_sent_ids - s_seen_ids)
        s_sent_tx = per_station_sent_tx.get(sid, 0)
        s_bronze_tx = station_bronze_rows.get(sid, 0)
        per_station[sid] = {
            "sent_unique": len(s_sent_ids),
            "bronze_unique": len(s_seen_ids),
            "missing_unique": s_missing,
            "sent_transmissions": s_sent_tx,
            "bronze_rows": s_bronze_tx,
            "diff": s_bronze_tx - s_sent_tx,
        }

    ok = (
        len(missing_ids) == 0
        and duplicate_natural_keys == 0
        and bronze_rows_for_run >= sent_transmissions
        and null_meta_total == 0
    )

    return {
        "ok": ok,
        "sent_unique_packets": len(sent_ids),
        "sent_transmissions": sent_transmissions,
        "bronze_unique_packets_for_run": len(seen_ids),
        "bronze_rows_for_run": bronze_rows_for_run,
        "diff_transmissions": bronze_rows_for_run - sent_transmissions,
        "missing_count": len(missing_ids),
        "missing_sample": missing_ids[:5],
        "unrelated_rows": unrelated_rows,
        "parse_errors": parse_errors,
        "total_bronze_rows": total_bronze_rows,
        "distinct_natural_keys": distinct_natural_keys,
        "duplicate_natural_keys": duplicate_natural_keys,
        "null_metadata_counts": dict(null_metadata_counts),
        "partition_columns": list(partition_columns),
        "table_stats": table_stats or {},
        "per_station": per_station,
    }


def reconcile_bronze_table(
    spark,
    sent_log_path: str,
    table_path: str = "raw/telemetry",
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict:
    """Đọc bảng Delta Bronze bằng Spark và đối soát với nhật ký gửi JSONL."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    table_uri = resolve_storage_path(table_path)
    sent_info = load_sent_log(sent_log_path)

    df = spark.read.format("delta").load(table_uri)
    missing_cols = [c for c in BRONZE_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Bảng Bronze thiếu cột theo thiết kế: {missing_cols}")

    detail_row = DeltaTable.forPath(spark, table_uri).detail().select("partitionColumns", "numFiles", "sizeInBytes").collect()[0]
    partition_columns = list(detail_row["partitionColumns"] or [])
    table_stats = {
        "table_uri": table_uri,
        "num_files": int(detail_row["numFiles"] or 0),
        "size_in_bytes": int(detail_row["sizeInBytes"] or 0),
    }

    if start_date:
        df = df.filter(F.col("ingest_date") >= F.lit(start_date).cast("date"))
    if end_date:
        df = df.filter(F.col("ingest_date") <= F.lit(end_date).cast("date"))

    total_bronze_rows = df.count()
    distinct_natural_keys = (
        df.select("source_stream", "source_partition", "source_offset").distinct().count()
    )

    null_exprs = [
        F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in REQUIRED_METADATA_COLUMNS
    ]
    null_row = df.agg(*null_exprs).collect()[0]
    null_metadata_counts = {c: int(null_row[c] or 0) for c in REQUIRED_METADATA_COLUMNS}

    extracted = df.select(
        F.get_json_object(F.col("payload_raw"), "$.packet_id").alias("packet_id"),
        F.coalesce(
            F.get_json_object(F.col("payload_raw"), "$.station_id"),
            F.col("source_key"),
        ).alias("station_id"),
    )
    grouped = (
        extracted.groupBy("packet_id", "station_id")
        .count()
        .withColumnRenamed("count", "row_count")
        .collect()
    )
    bronze_rows = [
        {
            "packet_id": r["packet_id"],
            "station_id": r["station_id"],
            "row_count": int(r["row_count"]),
        }
        for r in grouped
    ]

    partition_dist_rows = (
        df.groupBy("ingest_date", "source_key")
        .count()
        .orderBy("ingest_date", "source_key")
        .collect()
    )
    partition_distribution = [
        {
            "ingest_date": str(r["ingest_date"]),
            "source_key": r["source_key"],
            "rows": int(r["count"]),
        }
        for r in partition_dist_rows
    ]

    report = evaluate_reconciliation(
        sent_info=sent_info,
        bronze_rows=bronze_rows,
        total_bronze_rows=total_bronze_rows,
        distinct_natural_keys=distinct_natural_keys,
        null_metadata_counts=null_metadata_counts,
        partition_columns=partition_columns,
        table_stats=table_stats,
    )
    report["partition_distribution"] = partition_distribution
    report["sent_log"] = sent_log_path
    return report


def format_report(report: dict) -> str:
    """Định dạng báo cáo đối soát dễ đọc trên terminal."""
    lines = [
        f"Nhat ky gui: {report['sent_unique_packets']} ma goi khac nhau, {report['sent_transmissions']} lan gui",
        f"Bronze (lan chay nay): {report['bronze_unique_packets_for_run']} ma goi khac nhau, {report['bronze_rows_for_run']} ban ghi",
        f"Chenh lech lan gui (>= 0 nghia la khong mat hoac co at-least-once): {report['diff_transmissions']}",
        f"Tong ban ghi trong bang Bronze: {report['total_bronze_rows']} "
        f"(khoa tu nhien duy nhat: {report['distinct_natural_keys']}, trung khoa tu nhien: {report['duplicate_natural_keys']})",
        f"Ban ghi thuoc lan chay khac: {report['unrelated_rows']}; khong doc duoc packet_id: {report['parse_errors']}",
        f"Cot phan vung Delta: {report['partition_columns']}",
        "Chi tiet theo tram:",
    ]
    for sid, st in report["per_station"].items():
        lines.append(
            f"  - {sid}: gui_duy_nhat={st['sent_unique']}, bronze_duy_nhat={st['bronze_unique']}, "
            f"thieu={st['missing_unique']}, gui={st['sent_transmissions']}, bronze={st['bronze_rows']}, chenh_lech={st['diff']}"
        )
    if report["ok"]:
        lines.append("DOI SOAT BRONZE THANH CONG: khong mat goi nao tu bo gia lap den tang Bronze.")
    else:
        lines.append(
            f"DOI SOAT BRONZE THAT BAI: thieu={report['missing_count']} "
            f"(vi du={report['missing_sample']}), trung_khoa_tu_nhien={report['duplicate_natural_keys']}, "
            f"null_metadata={report['null_metadata_counts']}"
        )
    return "\n".join(lines)
