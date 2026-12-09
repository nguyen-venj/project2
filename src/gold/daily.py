"""Pipeline P4 (curated_daily): tổng hợp ngày, O3 8h xuyên đêm, VN_AQI ngày và tổng hợp theo quận."""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Tuple

from lakehouse.aqi import (
    AQI_STANDARD_KEY,
    AQI_STANDARD_VERSION,
    aqi_category,
    aqi_color,
    classify_aqi_trend,
    classify_completeness,
    compute_daily_aqi,
    round_sub_aqi,
)

from .config import GoldConfig, load_gold_config, resolve_storage_path
from .ops_log import log_pipeline_run

FACT_DAILY_COLUMNS = (
    "date_key",
    "event_date",
    "station_key",
    "station_id",
    "district_key",
    "aqi_standard_key",
    "valid_hours_total",
    "valid_hours_pm25",
    "valid_hours_pm10",
    "valid_hours_co",
    "valid_hours_no2",
    "valid_hours_so2",
    "valid_hours_o3",
    "valid_hours_o3_8h",
    "pm25_24h_avg",
    "pm10_24h_avg",
    "co_1h_max",
    "so2_1h_max",
    "no2_1h_max",
    "o3_1h_max",
    "o3_8h_max",
    "aqi_pm25",
    "aqi_pm10",
    "aqi_co",
    "aqi_so2",
    "aqi_no2",
    "aqi_o3_1h",
    "aqi_o3_8h",
    "aqi_o3",
    "aqi_day",
    "dominant_pollutant",
    "aqi_category",
    "aqi_color",
    "aqi_delta_1d",
    "aqi_ma_7d",
    "aqi_trend",
    "avg_temperature",
    "max_temperature",
    "min_temperature",
    "avg_humidity",
    "avg_pressure",
    "avg_wind_speed",
    "total_rainfall",
    "completeness_flag",
    "aqi_status",
    "aqi_version",
    "computed_at",
    "run_id",
)

AGG_DISTRICT_DAILY_COLUMNS = (
    "date_key",
    "event_date",
    "district_key",
    "district_code",
    "district_name",
    "aqi_standard_key",
    "station_count",
    "valid_station_count",
    "valid_hours_total",
    "valid_hours_pm25",
    "valid_hours_pm10",
    "valid_hours_co",
    "valid_hours_no2",
    "valid_hours_so2",
    "valid_hours_o3",
    "valid_hours_o3_8h",
    "pm25_24h_avg",
    "pm10_24h_avg",
    "co_1h_max",
    "so2_1h_max",
    "no2_1h_max",
    "o3_1h_max",
    "o3_8h_max",
    "aqi_pm25",
    "aqi_pm10",
    "aqi_co",
    "aqi_so2",
    "aqi_no2",
    "aqi_o3_1h",
    "aqi_o3_8h",
    "aqi_o3",
    "aqi_day",
    "dominant_pollutant",
    "aqi_category",
    "aqi_color",
    "aqi_delta_1d",
    "aqi_ma_7d",
    "aqi_trend",
    "avg_temperature",
    "avg_humidity",
    "avg_pressure",
    "avg_wind_speed",
    "total_rainfall",
    "completeness_flag",
    "aqi_status",
    "aqi_version",
    "computed_at",
    "run_id",
)


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _fact_daily_schema():
    from pyspark.sql.types import (
        DateType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("date_key", IntegerType(), False),
            StructField("event_date", DateType(), False),
            StructField("station_key", IntegerType(), False),
            StructField("station_id", StringType(), False),
            StructField("district_key", IntegerType(), False),
            StructField("aqi_standard_key", IntegerType(), False),
            StructField("valid_hours_total", IntegerType(), False),
            StructField("valid_hours_pm25", IntegerType(), False),
            StructField("valid_hours_pm10", IntegerType(), False),
            StructField("valid_hours_co", IntegerType(), False),
            StructField("valid_hours_no2", IntegerType(), False),
            StructField("valid_hours_so2", IntegerType(), False),
            StructField("valid_hours_o3", IntegerType(), False),
            StructField("valid_hours_o3_8h", IntegerType(), False),
            StructField("pm25_24h_avg", DoubleType(), True),
            StructField("pm10_24h_avg", DoubleType(), True),
            StructField("co_1h_max", DoubleType(), True),
            StructField("so2_1h_max", DoubleType(), True),
            StructField("no2_1h_max", DoubleType(), True),
            StructField("o3_1h_max", DoubleType(), True),
            StructField("o3_8h_max", DoubleType(), True),
            StructField("aqi_pm25", IntegerType(), True),
            StructField("aqi_pm10", IntegerType(), True),
            StructField("aqi_co", IntegerType(), True),
            StructField("aqi_so2", IntegerType(), True),
            StructField("aqi_no2", IntegerType(), True),
            StructField("aqi_o3_1h", IntegerType(), True),
            StructField("aqi_o3_8h", IntegerType(), True),
            StructField("aqi_o3", IntegerType(), True),
            StructField("aqi_day", IntegerType(), True),
            StructField("dominant_pollutant", StringType(), True),
            StructField("aqi_category", StringType(), True),
            StructField("aqi_color", StringType(), True),
            StructField("aqi_delta_1d", IntegerType(), True),
            StructField("aqi_ma_7d", DoubleType(), True),
            StructField("aqi_trend", StringType(), True),
            StructField("avg_temperature", DoubleType(), True),
            StructField("max_temperature", DoubleType(), True),
            StructField("min_temperature", DoubleType(), True),
            StructField("avg_humidity", DoubleType(), True),
            StructField("avg_pressure", DoubleType(), True),
            StructField("avg_wind_speed", DoubleType(), True),
            StructField("total_rainfall", DoubleType(), True),
            StructField("completeness_flag", StringType(), False),
            StructField("aqi_status", StringType(), False),
            StructField("aqi_version", StringType(), False),
            StructField("computed_at", TimestampType(), False),
            StructField("run_id", StringType(), False),
        ]
    )


def _agg_district_daily_schema():
    from pyspark.sql.types import (
        DateType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("date_key", IntegerType(), False),
            StructField("event_date", DateType(), False),
            StructField("district_key", IntegerType(), False),
            StructField("district_code", StringType(), False),
            StructField("district_name", StringType(), False),
            StructField("aqi_standard_key", IntegerType(), False),
            StructField("station_count", IntegerType(), False),
            StructField("valid_station_count", IntegerType(), False),
            StructField("valid_hours_total", IntegerType(), False),
            StructField("valid_hours_pm25", IntegerType(), False),
            StructField("valid_hours_pm10", IntegerType(), False),
            StructField("valid_hours_co", IntegerType(), False),
            StructField("valid_hours_no2", IntegerType(), False),
            StructField("valid_hours_so2", IntegerType(), False),
            StructField("valid_hours_o3", IntegerType(), False),
            StructField("valid_hours_o3_8h", IntegerType(), False),
            StructField("pm25_24h_avg", DoubleType(), True),
            StructField("pm10_24h_avg", DoubleType(), True),
            StructField("co_1h_max", DoubleType(), True),
            StructField("so2_1h_max", DoubleType(), True),
            StructField("no2_1h_max", DoubleType(), True),
            StructField("o3_1h_max", DoubleType(), True),
            StructField("o3_8h_max", DoubleType(), True),
            StructField("aqi_pm25", IntegerType(), True),
            StructField("aqi_pm10", IntegerType(), True),
            StructField("aqi_co", IntegerType(), True),
            StructField("aqi_so2", IntegerType(), True),
            StructField("aqi_no2", IntegerType(), True),
            StructField("aqi_o3_1h", IntegerType(), True),
            StructField("aqi_o3_8h", IntegerType(), True),
            StructField("aqi_o3", IntegerType(), True),
            StructField("aqi_day", IntegerType(), True),
            StructField("dominant_pollutant", StringType(), True),
            StructField("aqi_category", StringType(), True),
            StructField("aqi_color", StringType(), True),
            StructField("aqi_delta_1d", IntegerType(), True),
            StructField("aqi_ma_7d", DoubleType(), True),
            StructField("aqi_trend", StringType(), True),
            StructField("avg_temperature", DoubleType(), True),
            StructField("avg_humidity", DoubleType(), True),
            StructField("avg_pressure", DoubleType(), True),
            StructField("avg_wind_speed", DoubleType(), True),
            StructField("total_rainfall", DoubleType(), True),
            StructField("completeness_flag", StringType(), False),
            StructField("aqi_status", StringType(), False),
            StructField("aqi_version", StringType(), False),
            StructField("computed_at", TimestampType(), False),
            StructField("run_id", StringType(), False),
        ]
    )


def _merge_daily_delta(spark, rows: List[dict], schema, columns: Sequence[str], uri: str, entity_col: str) -> int:
    from delta.tables import DeltaTable

    if not rows:
        return 0
    df = spark.createDataFrame(rows, schema=schema).select(*columns)
    if not DeltaTable.isDeltaTable(spark, uri):
        df.write.format("delta").mode("append").partitionBy("event_date").save(uri)
        return len(rows)

    target = DeltaTable.forPath(spark, uri)
    cond = (
        f"t.date_key = s.date_key AND t.{entity_col} = s.{entity_col} "
        "AND t.aqi_standard_key = s.aqi_standard_key"
    )
    (
        target.alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    return len(rows)


def _load_daily_history(
    spark,
    table_uri: str,
    entity_col: str,
    min_date: date,
    max_date: date,
) -> Dict[object, Dict[date, Optional[int]]]:
    """Nạp aqi_day của tối đa 6 ngày liền trước để tính aqi_delta_1d và aqi_ma_7d."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    history: Dict[object, Dict[date, Optional[int]]] = {}
    if not DeltaTable.isDeltaTable(spark, table_uri):
        return history

    hist_start = min_date - timedelta(days=6)
    df = (
        spark.read.format("delta")
        .load(table_uri)
        .filter((F.col("event_date") >= F.lit(hist_start)) & (F.col("event_date") <= F.lit(max_date)))
        .select(entity_col, "event_date", "aqi_day")
    )
    for r in df.collect():
        history.setdefault(r[entity_col], {})[r["event_date"]] = r["aqi_day"]
    return history


def _compute_daily_metrics(
    entity_hourly_by_ws: Dict[datetime, dict],
    day_rows: List[dict],
    target_date: date,
    cfg: GoldConfig,
    entity_daily_hist: Dict[date, Optional[int]],
) -> dict:
    """Tính 24h bụi, 1h max khí, rolling 8h O3 xuyên đêm, VN_AQI ngày và xu hướng."""
    daily_min = int(cfg.daily_min_hours)
    rolling_min = int(cfg.rolling_8h_min_hours)
    offset_h = int(cfg.utc_offset_hours)

    def _vals(col: str) -> List[float]:
        return [float(r[col]) for r in day_rows if r[col] is not None]

    pm25_vals = _vals("avg_pm25")
    pm10_vals = _vals("avg_pm10")
    co_vals = _vals("avg_co")
    so2_vals = _vals("avg_so2")
    no2_vals = _vals("avg_no2")
    o3_vals = _vals("avg_o3")

    pm25_24h = round(sum(pm25_vals) / len(pm25_vals), 4) if len(pm25_vals) >= daily_min else None
    pm10_24h = round(sum(pm10_vals) / len(pm10_vals), 4) if len(pm10_vals) >= daily_min else None
    co_1h_max = round(max(co_vals), 4) if len(co_vals) >= daily_min else None
    so2_1h_max = round(max(so2_vals), 4) if len(so2_vals) >= daily_min else None
    no2_1h_max = round(max(no2_vals), 4) if len(no2_vals) >= daily_min else None
    o3_1h_max = round(max(o3_vals), 4) if len(o3_vals) >= daily_min else None

    # 24 khe giờ của ngày target_date: local_start từ 00:00..23:00 -> window_start UTC = local - 7h
    day_local_midnight = datetime(
        target_date.year, target_date.month, target_date.day, 0, 0, 0, tzinfo=timezone.utc
    )
    first_ws_utc = day_local_midnight - timedelta(hours=offset_h)

    o3_8h_avgs: List[float] = []
    for h_idx in range(24):
        end_ws = first_ws_utc + timedelta(hours=h_idx)
        win_vals: List[float] = []
        for k in range(8):
            hr = entity_hourly_by_ws.get(end_ws - timedelta(hours=k))
            if hr is not None and hr["avg_o3"] is not None:
                win_vals.append(float(hr["avg_o3"]))
        if len(win_vals) >= rolling_min:
            o3_8h_avgs.append(sum(win_vals) / len(win_vals))

    valid_hours_o3_8h = len(o3_8h_avgs)
    o3_8h_max = round(max(o3_8h_avgs), 4) if valid_hours_o3_8h >= daily_min else None

    aqi_day, dom, sub = compute_daily_aqi(
        pm25_24h,
        pm10_24h,
        co_1h_max,
        so2_1h_max,
        no2_1h_max,
        o3_1h_max,
        o3_8h_max,
    )

    has_dust = (pm25_24h is not None) or (pm10_24h is not None)
    valid_pollutants = sum(
        1
        for v in (
            pm25_24h,
            pm10_24h,
            co_1h_max,
            so2_1h_max,
            no2_1h_max,
            o3_1h_max if o3_1h_max is not None else o3_8h_max,
        )
        if v is not None
    )
    completeness = classify_completeness(valid_pollutants, 6, has_dust)
    aqi_status = "VALID" if aqi_day is not None else "INSUFFICIENT_HOURS"

    prev_1d = entity_daily_hist.get(target_date - timedelta(days=1))
    aqi_delta_1d = int(aqi_day - prev_1d) if (aqi_day is not None and prev_1d is not None) else None
    recent_7d = [
        v
        for v in [aqi_day] + [entity_daily_hist.get(target_date - timedelta(days=k)) for k in range(1, 7)]
        if v is not None
    ]
    aqi_ma_7d = round(sum(recent_7d) / len(recent_7d), 2) if recent_7d else None
    aqi_trend = classify_aqi_trend(aqi_delta_1d, threshold=cfg.trend_delta_threshold)

    return {
        "valid_hours_total": len(day_rows),
        "valid_hours_pm25": len(pm25_vals),
        "valid_hours_pm10": len(pm10_vals),
        "valid_hours_co": len(co_vals),
        "valid_hours_no2": len(no2_vals),
        "valid_hours_so2": len(so2_vals),
        "valid_hours_o3": len(o3_vals),
        "valid_hours_o3_8h": valid_hours_o3_8h,
        "pm25_24h_avg": pm25_24h,
        "pm10_24h_avg": pm10_24h,
        "co_1h_max": co_1h_max,
        "so2_1h_max": so2_1h_max,
        "no2_1h_max": no2_1h_max,
        "o3_1h_max": o3_1h_max,
        "o3_8h_max": o3_8h_max,
        "aqi_pm25": round_sub_aqi(sub.get("pm25")),
        "aqi_pm10": round_sub_aqi(sub.get("pm10")),
        "aqi_co": round_sub_aqi(sub.get("co")),
        "aqi_so2": round_sub_aqi(sub.get("so2")),
        "aqi_no2": round_sub_aqi(sub.get("no2")),
        "aqi_o3_1h": round_sub_aqi(sub.get("o3_1h")),
        "aqi_o3_8h": round_sub_aqi(sub.get("o3_8h")),
        "aqi_o3": round_sub_aqi(sub.get("o3")),
        "aqi_day": aqi_day,
        "dominant_pollutant": dom,
        "aqi_category": aqi_category(aqi_day),
        "aqi_color": aqi_color(aqi_day),
        "aqi_delta_1d": aqi_delta_1d,
        "aqi_ma_7d": aqi_ma_7d,
        "aqi_trend": aqi_trend,
        "completeness_flag": completeness,
        "aqi_status": aqi_status,
    }


def _mean_col(rows: List[dict], col: str) -> Optional[float]:
    vals = [float(r[col]) for r in rows if r.get(col) is not None]
    return round(sum(vals) / len(vals), 3) if vals else None


def run_daily_pipeline(
    spark,
    cfg: GoldConfig,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    skip_ops_log: bool = False,
) -> dict:
    """Chạy pipeline P4: tổng hợp ngày, O3 8h xuyên đêm, VN_AQI ngày và tổng hợp theo quận."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    started_at = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    fact_h_uri = resolve_storage_path(cfg.fact_hourly_path)
    agg_h_uri = resolve_storage_path(cfg.agg_district_hourly_path)
    fact_d_uri = resolve_storage_path(cfg.fact_daily_path)
    agg_d_uri = resolve_storage_path(cfg.agg_district_daily_path)

    if not DeltaTable.isDeltaTable(spark, fact_h_uri):
        raise FileNotFoundError(f"Không tìm thấy bảng giờ tại {fact_h_uri}")

    h_df = spark.read.format("delta").load(fact_h_uri)
    if start_date is not None:
        h_df = h_df.filter(F.col("event_date") >= F.lit(start_date - timedelta(days=1)))
    if end_date is not None:
        h_df = h_df.filter(F.col("event_date") <= F.lit(end_date))

    h_rows = [r.asDict(recursive=True) for r in h_df.orderBy("window_start", "station_key").collect()]
    target_dates = sorted(
        {
            r["event_date"]
            for r in h_rows
            if (start_date is None or r["event_date"] >= start_date)
            and (end_date is None or r["event_date"] <= end_date)
        }
    )

    if not target_dates:
        if not skip_ops_log:
            log_pipeline_run(
                spark,
                cfg.ops_run_log_path,
                pipeline_name="curated_daily",
                status="SKIPPED",
                started_at=started_at,
                code_version=cfg.code_version,
                message="Khong co du lieu gio trong khoang ngay muc tieu.",
                run_id=run_id,
            )
        return {
            "run_id": run_id,
            "status": "SKIPPED",
            "station_days_written": 0,
            "district_days_written": 0,
        }

    min_d, max_d = target_dates[0], target_dates[-1]
    station_daily_hist = _load_daily_history(spark, fact_d_uri, "station_key", min_d, max_d)

    by_station_ws: Dict[int, Dict[datetime, dict]] = {}
    by_station_date: Dict[Tuple[int, date], List[dict]] = {}
    for r in h_rows:
        sk = int(r["station_key"])
        ws = _as_utc(r["window_start"])
        assert ws is not None
        by_station_ws.setdefault(sk, {})[ws] = r
        d = r["event_date"]
        if min_d <= d <= max_d:
            by_station_date.setdefault((sk, d), []).append(r)

    computed_at = datetime.now(timezone.utc)
    station_daily_rows: List[dict] = []

    for (sk, d), d_rows in sorted(by_station_date.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        s_hist = station_daily_hist.setdefault(sk, {})
        metrics = _compute_daily_metrics(by_station_ws[sk], d_rows, d, cfg, s_hist)
        s_hist[d] = metrics["aqi_day"]
        sample = d_rows[0]

        max_temps = [float(r["max_temperature"]) for r in d_rows if r.get("max_temperature") is not None]
        min_temps = [float(r["min_temperature"]) for r in d_rows if r.get("min_temperature") is not None]
        rain_vals = [float(r["total_rainfall"]) for r in d_rows if r.get("total_rainfall") is not None]

        station_daily_rows.append(
            {
                "date_key": int(d.strftime("%Y%m%d")),
                "event_date": d,
                "station_key": sk,
                "station_id": str(sample["station_id"]),
                "district_key": int(sample["district_key"]),
                "aqi_standard_key": AQI_STANDARD_KEY,
                **metrics,
                "avg_temperature": _mean_col(d_rows, "avg_temperature"),
                "max_temperature": round(max(max_temps), 3) if max_temps else None,
                "min_temperature": round(min(min_temps), 3) if min_temps else None,
                "avg_humidity": _mean_col(d_rows, "avg_humidity"),
                "avg_pressure": _mean_col(d_rows, "avg_pressure"),
                "avg_wind_speed": _mean_col(d_rows, "avg_wind_speed"),
                "total_rainfall": round(sum(rain_vals), 3) if rain_vals else None,
                "aqi_version": AQI_STANDARD_VERSION,
                "computed_at": computed_at,
                "run_id": run_id,
            }
        )

    n_station_days = _merge_daily_delta(
        spark, station_daily_rows, _fact_daily_schema(), FACT_DAILY_COLUMNS, fact_d_uri, "station_key"
    )

    # Tổng hợp ngày theo quận từ bảng agg_district_hourly (đã tính trên nồng độ)
    district_daily_rows: List[dict] = []
    if DeltaTable.isDeltaTable(spark, agg_h_uri):
        ah_df = (
            spark.read.format("delta")
            .load(agg_h_uri)
            .filter(
                (F.col("event_date") >= F.lit(min_d - timedelta(days=1)))
                & (F.col("event_date") <= F.lit(max_d))
            )
            .orderBy("window_start", "district_key")
        )
        ah_rows = [r.asDict(recursive=True) for r in ah_df.collect()]
        district_daily_hist = _load_daily_history(spark, agg_d_uri, "district_key", min_d, max_d)

        by_dist_ws: Dict[int, Dict[datetime, dict]] = {}
        by_dist_date: Dict[Tuple[int, date], List[dict]] = {}
        for r in ah_rows:
            dk = int(r["district_key"])
            ws = _as_utc(r["window_start"])
            assert ws is not None
            by_dist_ws.setdefault(dk, {})[ws] = r
            d = r["event_date"]
            if min_d <= d <= max_d:
                by_dist_date.setdefault((dk, d), []).append(r)

        valid_st_by_dist_date: Dict[Tuple[int, date], int] = {}
        total_st_by_dist_date: Dict[Tuple[int, date], int] = {}
        for sd in station_daily_rows:
            key = (int(sd["district_key"]), sd["event_date"])
            total_st_by_dist_date[key] = total_st_by_dist_date.get(key, 0) + 1
            if sd["aqi_status"] == "VALID":
                valid_st_by_dist_date[key] = valid_st_by_dist_date.get(key, 0) + 1

        for (dk, d), d_rows in sorted(by_dist_date.items(), key=lambda kv: (kv[0][1], kv[0][0])):
            d_hist = district_daily_hist.setdefault(dk, {})
            metrics = _compute_daily_metrics(by_dist_ws[dk], d_rows, d, cfg, d_hist)
            d_hist[d] = metrics["aqi_day"]
            sample = d_rows[0]
            rain_vals = [float(r["total_rainfall"]) for r in d_rows if r.get("total_rainfall") is not None]

            district_daily_rows.append(
                {
                    "date_key": int(d.strftime("%Y%m%d")),
                    "event_date": d,
                    "district_key": dk,
                    "district_code": str(sample["district_code"]),
                    "district_name": str(sample["district_name"]),
                    "aqi_standard_key": AQI_STANDARD_KEY,
                    "station_count": total_st_by_dist_date.get((dk, d), max(int(r["station_count"]) for r in d_rows)),
                    "valid_station_count": valid_st_by_dist_date.get((dk, d), 0),
                    **metrics,
                    "avg_temperature": _mean_col(d_rows, "avg_temperature"),
                    "avg_humidity": _mean_col(d_rows, "avg_humidity"),
                    "avg_pressure": _mean_col(d_rows, "avg_pressure"),
                    "avg_wind_speed": _mean_col(d_rows, "avg_wind_speed"),
                    "total_rainfall": round(sum(rain_vals), 3) if rain_vals else None,
                    "aqi_version": AQI_STANDARD_VERSION,
                    "computed_at": computed_at,
                    "run_id": run_id,
                }
            )

    n_district_days = _merge_daily_delta(
        spark,
        district_daily_rows,
        _agg_district_daily_schema(),
        AGG_DISTRICT_DAILY_COLUMNS,
        agg_d_uri,
        "district_key",
    )

    if not skip_ops_log:
        offset = timedelta(hours=int(cfg.utc_offset_hours))
        w_start = datetime(min_d.year, min_d.month, min_d.day, tzinfo=timezone.utc) - offset
        w_end = datetime(max_d.year, max_d.month, max_d.day, tzinfo=timezone.utc) + timedelta(days=1) - offset
        log_pipeline_run(
            spark,
            cfg.ops_run_log_path,
            pipeline_name="curated_daily",
            status="SUCCESS",
            started_at=started_at,
            rows_in=len(h_rows),
            rows_out=n_station_days,
            target_window_start=w_start,
            target_window_end=w_end,
            code_version=cfg.code_version,
            message=f"station_days={n_station_days}, district_days={n_district_days}, dates={min_d}..{max_d}",
            run_id=run_id,
        )

    return {
        "run_id": run_id,
        "status": "SUCCESS",
        "station_days_written": n_station_days,
        "district_days_written": n_district_days,
        "date_min": min_d.isoformat(),
        "date_max": max_d.isoformat(),
    }


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Pipeline P4: tổng hợp ngày và VN_AQI ngày vào tầng Gold")
    ap.add_argument("--config", default="config/gold.yaml", help="Đường dẫn file YAML cấu hình Gold")
    ap.add_argument("--target-date", help="Chỉ định một ngày địa phương (YYYY-MM-DD)")
    ap.add_argument("--start-date", help="Ngày bắt đầu (YYYY-MM-DD)")
    ap.add_argument("--end-date", help="Ngày kết thúc (YYYY-MM-DD)")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    from lakehouse.spark_session import get_spark

    args = parse_args(argv)
    cfg = load_gold_config(args.config)
    s_date = date.fromisoformat(args.start_date) if args.start_date else None
    e_date = date.fromisoformat(args.end_date) if args.end_date else None
    if args.target_date:
        s_date = e_date = date.fromisoformat(args.target_date)

    spark = get_spark("p4-curated-daily", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        res = run_daily_pipeline(
            spark,
            cfg,
            start_date=s_date,
            end_date=e_date,
            skip_ops_log=args.skip_ops_log,
        )
    finally:
        spark.stop()

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
