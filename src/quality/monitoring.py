"""Thu thập 7 nhóm chỉ số giám sát pipeline & lưu trữ bảng Delta vào ops.pipeline_metrics."""
from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence

from .config import DQConfig, resolve_storage_path

OPS_PIPELINE_METRICS_COLUMNS = (
    "snapshot_id",
    "metric_group",
    "entity_name",
    "metric_name",
    "metric_value",
    "unit",
    "status",
    "details_json",
    "collected_at",
    "metric_date",
)


@dataclass
class PipelineMetric:
    """Một điểm đo giám sát pipeline hoặc bảng Delta."""

    snapshot_id: str
    metric_group: str
    entity_name: str
    metric_name: str
    metric_value: float
    unit: str
    status: str = "OK"
    details: Dict[str, object] = field(default_factory=dict)
    collected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _metric(
    snapshot_id: str,
    group: str,
    entity: str,
    name: str,
    value: float,
    unit: str,
    status: str = "OK",
    details: Optional[Dict[str, object]] = None,
    ts: Optional[datetime] = None,
) -> PipelineMetric:
    return PipelineMetric(
        snapshot_id=snapshot_id,
        metric_group=group,
        entity_name=entity,
        metric_name=name,
        metric_value=round(float(value), 4),
        unit=unit,
        status=status,
        details=dict(details or {}),
        collected_at=ts or datetime.now(timezone.utc),
    )


def _threshold_status(val: float, warn: float, crit: Optional[float] = None) -> str:
    if crit is not None and val > crit:
        return "CRITICAL"
    if val > warn:
        return "WARNING"
    return "OK"


def collect_kafka_lag(
    spark,
    cfg: DQConfig,
    snapshot_id: str,
    now_utc: datetime,
    consumer_factory=None,
) -> List[PipelineMetric]:
    """Đo Kafka consumer lag từng phân đoạn bằng đối chiếu high watermark với MAX(source_offset) ở Bronze."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    raw_uri = resolve_storage_path(cfg.bronze_path)
    bronze_offsets: Dict[int, int] = {}
    if DeltaTable.isDeltaTable(spark, raw_uri):
        rows = (
            spark.read.format("delta")
            .load(raw_uri)
            .filter(F.col("source_stream") == F.lit(cfg.kafka_topic))
            .groupBy("source_partition")
            .agg(F.max("source_offset").alias("max_off"))
            .collect()
        )
        for r in rows:
            if r["source_partition"] is not None and r["max_off"] is not None:
                bronze_offsets[int(r["source_partition"])] = int(r["max_off"])

    if consumer_factory is None:
        from confluent_kafka import Consumer, TopicPartition

        consumer = Consumer(
            {
                "bootstrap.servers": cfg.kafka_bootstrap,
                "group.id": "aq-lakehouse-lag-monitor",
                "enable.auto.commit": False,
            }
        )
    else:
        from confluent_kafka import TopicPartition

        consumer = consumer_factory()

    metrics: List[PipelineMetric] = []
    try:
        meta = consumer.list_topics(cfg.kafka_topic, timeout=5.0)
        topic_meta = meta.topics.get(cfg.kafka_topic)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Không đọc được metadata topic {cfg.kafka_topic}: {getattr(topic_meta, 'error', None)}")

        total_lag = 0
        part_details: Dict[str, dict] = {}
        for pid in sorted(topic_meta.partitions):
            low, high = consumer.get_watermark_offsets(TopicPartition(cfg.kafka_topic, pid), timeout=5.0)
            latest_offset = max(int(high) - 1, -1)
            consumed_offset = bronze_offsets.get(pid, int(low) - 1)
            lag = max(0, latest_offset - consumed_offset) if int(high) > int(low) else 0
            total_lag += lag
            part_details[f"p{pid}"] = {"low": int(low), "high": int(high), "bronze_max": consumed_offset, "lag": lag}
            metrics.append(
                _metric(
                    snapshot_id,
                    "kafka_lag",
                    f"partition_{pid}",
                    "partition_lag_messages",
                    lag,
                    "messages",
                    status=_threshold_status(lag, cfg.kafka_lag_warn_messages, cfg.kafka_lag_crit_messages),
                    details=part_details[f"p{pid}"],
                    ts=now_utc,
                )
            )

        metrics.append(
            _metric(
                snapshot_id,
                "kafka_lag",
                cfg.kafka_topic,
                "total_kafka_lag_messages",
                total_lag,
                "messages",
                status=_threshold_status(total_lag, cfg.kafka_lag_warn_messages, cfg.kafka_lag_crit_messages),
                details=part_details,
                ts=now_utc,
            )
        )
    except Exception as exc:
        metrics.append(
            _metric(
                snapshot_id,
                "kafka_lag",
                cfg.kafka_topic,
                "kafka_lag_probe_error",
                -1.0,
                "status",
                status="WARNING",
                details={"error": str(exc)},
                ts=now_utc,
            )
        )
    finally:
        try:
            consumer.close()
        except Exception:
            pass

    return metrics


def _collect_throughput_for_table(
    spark,
    rel_path: str,
    entity_name: str,
    time_col: str,
    cutoff_15m: datetime,
    snapshot_id: str,
    now_utc: datetime,
) -> List[PipelineMetric]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    uri = resolve_storage_path(rel_path)
    if not DeltaTable.isDeltaTable(spark, uri):
        return []
    df = spark.read.format("delta").load(uri)
    row = df.agg(
        F.count("*").alias("total"),
        F.sum(F.when(F.col(time_col) >= F.lit(cutoff_15m).cast("timestamp"), 1).otherwise(0)).alias("last_15m"),
    ).collect()[0]
    total = int(row["total"] or 0)
    last_15m = int(row["last_15m"] or 0)
    rate_per_min = last_15m / 15.0
    return [
        _metric(snapshot_id, "throughput", entity_name, "rows_total", total, "rows", ts=now_utc),
        _metric(snapshot_id, "throughput", entity_name, "rows_last_15m", last_15m, "rows", ts=now_utc),
        _metric(snapshot_id, "throughput", entity_name, "rows_per_min_15m", rate_per_min, "rows/min", ts=now_utc),
    ]


def collect_pipeline_metrics(
    spark,
    cfg: DQConfig,
    skip_kafka: bool = False,
    now_utc: Optional[datetime] = None,
    consumer_factory=None,
) -> dict:
    """Thu thập 7 nhóm chỉ số giám sát pipeline & bảng Delta."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    ts = _as_utc(now_utc) or datetime.now(timezone.utc)
    snapshot_id = str(uuid.uuid4())
    cutoff_15m = ts - timedelta(minutes=15)
    metrics: List[PipelineMetric] = []

    # 1. Kafka consumer lag
    if not skip_kafka:
        metrics.extend(collect_kafka_lag(spark, cfg, snapshot_id, ts, consumer_factory=consumer_factory))

    # 2. Throughput trên các vùng chính
    for rel_path, ent_name, tcol in (
        (cfg.bronze_path, "raw.telemetry", "ingest_time"),
        (cfg.cleansed_path, "cleansed.telemetry", "processed_time"),
        (cfg.rejected_path, "quarantine.telemetry_rejected", "detected_time"),
        (cfg.late_path, "quarantine.telemetry_late", "detected_time"),
        (cfg.fact_hourly_path, "curated.fact_aq_hourly", "computed_at"),
        (cfg.fact_daily_path, "curated.fact_aq_daily", "computed_at"),
    ):
        metrics.extend(_collect_throughput_for_table(spark, rel_path, ent_name, tcol, cutoff_15m, snapshot_id, ts))

    # 3. Latency, Error Rate & Station Health trên Silver + Quarantine
    cleansed_uri = resolve_storage_path(cfg.cleansed_path)
    rejected_uri = resolve_storage_path(cfg.rejected_path)
    late_uri = resolve_storage_path(cfg.late_path)
    dim_st_uri = resolve_storage_path(cfg.dim_station_path)

    error_summary: Dict[str, int] = {}
    if DeltaTable.isDeltaTable(spark, cleansed_uri):
        cdf = spark.read.format("delta").load(cleansed_uri)
        # Độ trễ thu nhận (lọc bỏ Q4 để không méo vì lỗi lệch đồng hồ) và độ trễ xử lý Silver
        lat_row = cdf.agg(
            F.percentile_approx(
                F.when(
                    ~F.array_contains(F.col("rules_failed"), "Q4"),
                    F.greatest(F.lit(0.0), (F.unix_millis(F.col("ingest_time")) - F.unix_millis(F.col("event_time"))) / F.lit(1000.0)),
                ),
                [0.5, 0.95, 0.99],
                1000,
            ).alias("ing_pct"),
            F.percentile_approx(
                F.greatest(F.lit(0.0), (F.unix_millis(F.col("processed_time")) - F.unix_millis(F.col("ingest_time"))) / F.lit(1000.0)),
                [0.5, 0.95, 0.99],
                1000,
            ).alias("proc_pct"),
            F.count("*").alias("tot"),
            F.sum(F.when(F.col("quality_flag") == "OK", 1).otherwise(0)).alias("ok_cnt"),
            F.sum(F.when(F.col("quality_flag") == "INVALID_PARTIAL", 1).otherwise(0)).alias("inv_cnt"),
            F.sum(F.when(F.col("quality_flag") == "SUSPECT", 1).otherwise(0)).alias("sus_cnt"),
            *[F.sum(F.when(F.array_contains(F.col("rules_failed"), code), 1).otherwise(0)).alias(f"cnt_{code}") for code in ("Q4", "Q5", "Q6", "Q7", "Q8")],
        ).collect()[0]

        ing_pct = lat_row["ing_pct"] or []
        proc_pct = lat_row["proc_pct"] or []
        for label, idx in (("p50", 0), ("p95", 1), ("p99", 2)):
            if len(ing_pct) > idx and ing_pct[idx] is not None:
                v = float(ing_pct[idx])
                st = _threshold_status(v, cfg.ingest_latency_p95_warn_s) if label == "p95" else "OK"
                metrics.append(_metric(snapshot_id, "latency", "cleansed.telemetry", f"ingest_latency_{label}_s", v, "seconds", status=st, ts=ts))
            if len(proc_pct) > idx and proc_pct[idx] is not None:
                v = float(proc_pct[idx])
                st = _threshold_status(v, cfg.silver_latency_p95_warn_s) if label == "p95" else "OK"
                metrics.append(_metric(snapshot_id, "latency", "cleansed.telemetry", f"silver_processing_latency_{label}_s", v, "seconds", status=st, ts=ts))

        tot = int(lat_row["tot"] or 0)
        ok_cnt = int(lat_row["ok_cnt"] or 0)
        inv_cnt = int(lat_row["inv_cnt"] or 0)
        sus_cnt = int(lat_row["sus_cnt"] or 0)
        if tot > 0:
            metrics.append(_metric(snapshot_id, "error_rate", "cleansed.telemetry", "ok_rate_pct", (ok_cnt / tot) * 100.0, "percent", ts=ts))
            metrics.append(_metric(snapshot_id, "error_rate", "cleansed.telemetry", "invalid_partial_rate_pct", (inv_cnt / tot) * 100.0, "percent", ts=ts))
            metrics.append(_metric(snapshot_id, "error_rate", "cleansed.telemetry", "suspect_rate_pct", (sus_cnt / tot) * 100.0, "percent", ts=ts))

        for code in ("Q4", "Q5", "Q6", "Q7", "Q8"):
            c_val = int(lat_row[f"cnt_{code}"] or 0)
            error_summary[code] = c_val
            metrics.append(_metric(snapshot_id, "error_rate", code, "violation_count", c_val, "rows", ts=ts))

        # Station health
        st_rows = cdf.groupBy("station_id").agg(
            F.max("event_time").alias("last_et"),
            F.max("ingest_time").alias("last_ing"),
        ).collect()
        st_map = {str(r["station_id"]): r for r in st_rows}

        if DeltaTable.isDeltaTable(spark, dim_st_uri):
            expected_stations = [
                str(r["station_id"])
                for r in spark.read.format("delta").load(dim_st_uri).filter(F.col("is_current") == F.lit(True)).select("station_id").collect()
            ]
        else:
            expected_stations = sorted(st_map.keys())

        online_cnt = 0
        offline_cnt = 0
        for sid in sorted(set(expected_stations) | set(st_map.keys())):
            rec = st_map.get(sid)
            if rec is None or rec["last_ing"] is None:
                min_ing = 9999.0
                min_et = 9999.0
            else:
                min_ing = max(0.0, (ts - _as_utc(rec["last_ing"])).total_seconds() / 60.0)
                min_et = max(0.0, (ts - _as_utc(rec["last_et"])).total_seconds() / 60.0) if rec["last_et"] else min_ing
            is_off = min_ing > cfg.station_offline_minutes
            if is_off:
                offline_cnt += 1
            else:
                online_cnt += 1
            st_state = "CRITICAL" if is_off else "OK"
            metrics.append(_metric(snapshot_id, "station_health", sid, "minutes_since_last_ingest", min_ing, "minutes", status=st_state, ts=ts))
            metrics.append(_metric(snapshot_id, "station_health", sid, "minutes_since_last_event", min_et, "minutes", status=st_state, ts=ts))
            metrics.append(_metric(snapshot_id, "station_health", sid, "is_offline", 1.0 if is_off else 0.0, "flag", status=st_state, ts=ts))

        metrics.append(_metric(snapshot_id, "station_health", "all_stations", "online_stations_count", online_cnt, "stations", ts=ts))
        metrics.append(
            _metric(
                snapshot_id,
                "station_health",
                "all_stations",
                "offline_stations_count",
                offline_cnt,
                "stations",
                status="CRITICAL" if offline_cnt > 0 else "OK",
                ts=ts,
            )
        )

    if DeltaTable.isDeltaTable(spark, rejected_uri):
        for r in spark.read.format("delta").load(rejected_uri).groupBy("rule_code").count().collect():
            code = str(r["rule_code"])
            cnt = int(r["count"])
            error_summary[code] = cnt
            metrics.append(_metric(snapshot_id, "error_rate", code, "violation_count", cnt, "rows", ts=ts))

    if DeltaTable.isDeltaTable(spark, late_uri):
        late_cnt = int(spark.read.format("delta").load(late_uri).count())
        error_summary["LATE_WATERMARK"] = late_cnt
        metrics.append(_metric(snapshot_id, "error_rate", "LATE_WATERMARK", "violation_count", late_cnt, "rows", ts=ts))

    # 4. Độ trễ đầu-cuối & Mức đầy đủ tầng Gold (hourly & daily)
    fh_uri = resolve_storage_path(cfg.fact_hourly_path)
    if DeltaTable.isDeltaTable(spark, fh_uri):
        fh = spark.read.format("delta").load(fh_uri)
        h_row = fh.agg(
            F.count("*").alias("tot"),
            F.sum(F.when(F.col("aqi_hour").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
            F.sum(F.when(F.col("completeness_flag") == "COMPLETE", 1).otherwise(0)).alias("comp_cnt"),
            F.sum(F.when(F.col("completeness_flag") == "PARTIAL", 1).otherwise(0)).alias("part_cnt"),
            F.sum(F.when(F.col("completeness_flag") == "INSUFFICIENT", 1).otherwise(0)).alias("insuff_cnt"),
            F.percentile_approx(
                F.greatest(F.lit(0.0), (F.unix_millis(F.col("computed_at")) - F.unix_millis(F.col("window_end"))) / F.lit(60000.0)),
                [0.5, 0.95, 0.99],
                1000,
            ).alias("e2e_pct"),
        ).collect()[0]

        e2e_pct = h_row["e2e_pct"] or []
        for label, idx in (("p50", 0), ("p95", 1), ("p99", 2)):
            if len(e2e_pct) > idx and e2e_pct[idx] is not None:
                v = float(e2e_pct[idx])
                st = _threshold_status(v, cfg.hourly_e2e_latency_p95_warn_min) if label == "p95" else "OK"
                metrics.append(_metric(snapshot_id, "latency", "curated.fact_aq_hourly", f"hourly_e2e_latency_{label}_min", v, "minutes", status=st, ts=ts))

        htot = int(h_row["tot"] or 0)
        if htot > 0:
            metrics.append(_metric(snapshot_id, "completeness", "curated.fact_aq_hourly", "valid_aqi_rate_pct", (int(h_row["valid_aqi"] or 0) / htot) * 100.0, "percent", ts=ts))
            metrics.append(_metric(snapshot_id, "completeness", "curated.fact_aq_hourly", "complete_rate_pct", (int(h_row["comp_cnt"] or 0) / htot) * 100.0, "percent", ts=ts))
            metrics.append(_metric(snapshot_id, "completeness", "curated.fact_aq_hourly", "partial_rate_pct", (int(h_row["part_cnt"] or 0) / htot) * 100.0, "percent", ts=ts))
            metrics.append(_metric(snapshot_id, "completeness", "curated.fact_aq_hourly", "insufficient_rate_pct", (int(h_row["insuff_cnt"] or 0) / htot) * 100.0, "percent", ts=ts))

        for sr in fh.groupBy("station_id").agg(
            F.count("*").alias("tot"),
            F.sum(F.when(F.col("aqi_hour").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
        ).collect():
            stot = int(sr["tot"] or 0)
            if stot > 0:
                metrics.append(
                    _metric(
                        snapshot_id,
                        "completeness",
                        str(sr["station_id"]),
                        "hourly_valid_aqi_rate_pct",
                        (int(sr["valid_aqi"] or 0) / stot) * 100.0,
                        "percent",
                        ts=ts,
                    )
                )

    fd_uri = resolve_storage_path(cfg.fact_daily_path)
    if DeltaTable.isDeltaTable(spark, fd_uri):
        fd = spark.read.format("delta").load(fd_uri)
        d_row = fd.agg(
            F.count("*").alias("tot"),
            F.sum(F.when(F.col("aqi_day").isNotNull(), 1).otherwise(0)).alias("valid_aqi"),
            F.sum(F.when(F.col("completeness_flag") == "COMPLETE", 1).otherwise(0)).alias("comp_cnt"),
        ).collect()[0]
        dtot = int(d_row["tot"] or 0)
        if dtot > 0:
            metrics.append(_metric(snapshot_id, "completeness", "curated.fact_aq_daily", "valid_aqi_rate_pct", (int(d_row["valid_aqi"] or 0) / dtot) * 100.0, "percent", ts=ts))
            metrics.append(_metric(snapshot_id, "completeness", "curated.fact_aq_daily", "complete_rate_pct", (int(d_row["comp_cnt"] or 0) / dtot) * 100.0, "percent", ts=ts))

    # 5. Table storage & freshness (số file, dung lượng, độ mới commit cuối)
    monitored_tables = (
        ("raw.telemetry", cfg.bronze_path),
        ("cleansed.telemetry", cfg.cleansed_path),
        ("quarantine.telemetry_rejected", cfg.rejected_path),
        ("quarantine.telemetry_late", cfg.late_path),
        ("ref.dim_station", cfg.dim_station_path),
        ("ref.dim_district", cfg.dim_district_path),
        ("ref.dim_time", cfg.dim_time_path),
        ("ref.dim_date", cfg.dim_date_path),
        ("ref.dim_aqi_breakpoint", cfg.dim_aqi_breakpoint_path),
        ("curated.fact_aq_hourly", cfg.fact_hourly_path),
        ("curated.agg_district_hourly", cfg.agg_district_hourly_path),
        ("curated.fact_aq_daily", cfg.fact_daily_path),
        ("curated.agg_district_daily", cfg.agg_district_daily_path),
        ("ops.pipeline_run_log", cfg.ops_run_log_path),
        ("ops.dq_results", cfg.ops_dq_results_path),
        ("ops.pipeline_metrics", cfg.ops_pipeline_metrics_path),
    )

    storage_summary: Dict[str, dict] = {}
    for tbl_name, rel_path in monitored_tables:
        uri = resolve_storage_path(rel_path)
        if not DeltaTable.isDeltaTable(spark, uri):
            continue
        detail = (
            DeltaTable.forPath(spark, uri)
            .detail()
            .select("numFiles", "sizeInBytes", "lastModified")
            .collect()[0]
        )
        num_files = int(detail["numFiles"] or 0)
        size_bytes = int(detail["sizeInBytes"] or 0)
        avg_kb = (size_bytes / 1024.0 / num_files) if num_files > 0 else 0.0

        last_commit = _as_utc(detail["lastModified"]) if detail["lastModified"] is not None else None
        fresh_min = max(0.0, (ts - last_commit).total_seconds() / 60.0) if last_commit else 0.0

        file_status = _threshold_status(num_files, cfg.small_files_warn_count, cfg.small_files_crit_count)
        fresh_status = _threshold_status(fresh_min, cfg.table_freshness_warn_minutes) if tbl_name in ("raw.telemetry", "cleansed.telemetry") else "OK"

        storage_summary[tbl_name] = {
            "num_files": num_files,
            "size_bytes": size_bytes,
            "avg_file_size_kb": round(avg_kb, 2),
            "freshness_minutes": round(fresh_min, 2),
        }
        metrics.append(_metric(snapshot_id, "table_storage", tbl_name, "num_files", num_files, "files", status=file_status, details=storage_summary[tbl_name], ts=ts))
        metrics.append(_metric(snapshot_id, "table_storage", tbl_name, "size_bytes", size_bytes, "bytes", status="OK", ts=ts))
        metrics.append(_metric(snapshot_id, "table_storage", tbl_name, "avg_file_size_kb", avg_kb, "KB", status="OK", ts=ts))
        metrics.append(_metric(snapshot_id, "table_storage", tbl_name, "freshness_minutes", fresh_min, "minutes", status=fresh_status, ts=ts))

    groups_present = sorted({m.metric_group for m in metrics})
    return {
        "snapshot_id": snapshot_id,
        "collected_at": ts.isoformat(),
        "metrics_count": len(metrics),
        "groups_present": groups_present,
        "error_summary": error_summary,
        "storage_summary": storage_summary,
        "metrics": metrics,
    }


def write_pipeline_metrics(spark, metrics_path: str, metrics: Sequence[PipelineMetric]) -> int:
    """Ghi danh sách PipelineMetric vào bảng Delta ops.pipeline_metrics (phân vùng theo metric_date)."""
    if not metrics:
        return 0

    from pyspark.sql.types import (
        DateType,
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("snapshot_id", StringType(), False),
            StructField("metric_group", StringType(), False),
            StructField("entity_name", StringType(), False),
            StructField("metric_name", StringType(), False),
            StructField("metric_value", DoubleType(), False),
            StructField("unit", StringType(), False),
            StructField("status", StringType(), False),
            StructField("details_json", StringType(), True),
            StructField("collected_at", TimestampType(), False),
            StructField("metric_date", DateType(), False),
        ]
    )

    rows = []
    for m in metrics:
        rec = asdict(m) if hasattr(m, "__dataclass_fields__") else dict(m)
        cdt = _as_utc(rec["collected_at"]) or datetime.now(timezone.utc)
        rows.append(
            {
                "snapshot_id": str(rec["snapshot_id"]),
                "metric_group": str(rec["metric_group"]),
                "entity_name": str(rec["entity_name"]),
                "metric_name": str(rec["metric_name"]),
                "metric_value": float(rec["metric_value"]),
                "unit": str(rec["unit"]),
                "status": str(rec["status"]),
                "details_json": json.dumps(rec.get("details") or {}, ensure_ascii=False, default=str),
                "collected_at": cdt,
                "metric_date": cdt.date(),
            }
        )

    uri = resolve_storage_path(metrics_path)
    df = spark.createDataFrame(rows, schema=schema).select(*OPS_PIPELINE_METRICS_COLUMNS)
    df.write.format("delta").mode("append").partitionBy("metric_date").save(uri)
    return len(rows)


def format_monitoring_report(report: dict) -> str:
    """Định dạng tóm tắt chỉ số giám sát dễ đọc trên terminal."""
    lines = [
        f"=== GIAM SAT PIPELINE (snapshot={report['snapshot_id']}) ===",
        f"Thoi diem thu thap : {report['collected_at']}",
        f"Tong chi so        : {report['metrics_count']} (nhom: {report['groups_present']})",
        f"Tong hop loi Q1-Q8 : {report['error_summary']}",
        "Luu tru bang Delta :",
    ]
    for tbl, st in sorted(report.get("storage_summary", {}).items()):
        lines.append(
            f"  - {tbl}: files={st['num_files']}, size_bytes={st['size_bytes']}, "
            f"avg_kb={st['avg_file_size_kb']}, freshness_min={st['freshness_minutes']}"
        )
    return "\n".join(lines)


__all__ = [
    "OPS_PIPELINE_METRICS_COLUMNS",
    "PipelineMetric",
    "collect_kafka_lag",
    "collect_pipeline_metrics",
    "format_monitoring_report",
    "write_pipeline_metrics",
]
