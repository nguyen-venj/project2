"""Pipeline P3 (curated_hourly): tổng hợp giờ, Nowcast, VN_AQI giờ, xu hướng và tổng hợp theo quận."""
from __future__ import annotations

import argparse
import json
import math
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Tuple

from lakehouse.aqi import (
    AQI_STANDARD_KEY,
    AQI_STANDARD_VERSION,
    aqi_category,
    aqi_color,
    classify_aqi_trend,
    classify_completeness,
    compute_hourly_aqi,
    nowcast,
    round_sub_aqi,
)
from silver.rules import POLLUTANT_COLUMNS

from .config import GoldConfig, load_gold_config, resolve_storage_path
from .ops_log import log_pipeline_run
from .reference import ensure_all_reference_tables

FACT_HOURLY_COLUMNS = (
    "hour_key",
    "date_key",
    "time_key",
    "event_date",
    "hour_label_local",
    "station_key",
    "station_id",
    "district_key",
    "aqi_standard_key",
    "window_start",
    "window_end",
    "expected_count",
    "sample_count",
    "n_pm25",
    "n_pm10",
    "n_co",
    "n_no2",
    "n_so2",
    "n_o3",
    "avg_pm25",
    "avg_pm10",
    "avg_co",
    "avg_no2",
    "avg_so2",
    "avg_o3",
    "nowcast_pm25",
    "nowcast_pm10",
    "aqi_pm25",
    "aqi_pm10",
    "aqi_co",
    "aqi_no2",
    "aqi_so2",
    "aqi_o3",
    "aqi_hour",
    "dominant_pollutant",
    "aqi_category",
    "aqi_color",
    "aqi_delta_1h",
    "aqi_ma_3h",
    "aqi_trend",
    "avg_temperature",
    "max_temperature",
    "min_temperature",
    "avg_humidity",
    "avg_pressure",
    "avg_wind_speed",
    "max_wind_speed",
    "avg_wind_dir",
    "total_rainfall",
    "completeness_flag",
    "aqi_status",
    "aqi_version",
    "computed_at",
    "run_id",
)

AGG_DISTRICT_HOURLY_COLUMNS = (
    "hour_key",
    "date_key",
    "time_key",
    "event_date",
    "hour_label_local",
    "district_key",
    "district_code",
    "district_name",
    "aqi_standard_key",
    "window_start",
    "window_end",
    "station_count",
    "valid_station_count",
    "avg_pm25",
    "avg_pm10",
    "avg_co",
    "avg_no2",
    "avg_so2",
    "avg_o3",
    "nowcast_pm25",
    "nowcast_pm10",
    "aqi_pm25",
    "aqi_pm10",
    "aqi_co",
    "aqi_no2",
    "aqi_so2",
    "aqi_o3",
    "aqi_hour",
    "dominant_pollutant",
    "aqi_category",
    "aqi_color",
    "aqi_delta_1h",
    "aqi_ma_3h",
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


def _parse_iso_utc(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    return _as_utc(dt)


def compute_vector_wind_dir(sin_sum: Optional[float], cos_sum: Optional[float], count: int) -> Optional[float]:
    """Tính hướng gió trung bình vector theo độ trong [0, 360)."""
    if count <= 0 or sin_sum is None or cos_sum is None:
        return None
    if abs(sin_sum) < 1e-12 and abs(cos_sum) < 1e-12:
        return None
    deg = math.degrees(math.atan2(sin_sum, cos_sum)) % 360.0
    if deg >= 360.0:
        deg = 0.0
    return round(deg, 2)


def local_hour_keys(window_start_utc: datetime, utc_offset_hours: int = 7) -> dict:
    """Quy đổi window_start (UTC) sang nhãn giờ kết thúc và khóa chiều theo giờ địa phương."""
    ws = _as_utc(window_start_utc)
    assert ws is not None
    local_start = ws + timedelta(hours=int(utc_offset_hours))
    event_date = local_start.date()
    date_key = int(event_date.strftime("%Y%m%d"))
    time_key = local_start.hour + 1  # [00:00..01:00) -> 1 (01:00); [23:00..00:00) -> 24 (00:00)
    hour_key = date_key * 100 + time_key
    hour_label = "00:00" if time_key == 24 else f"{time_key:02d}:00"
    return {
        "event_date": event_date,
        "date_key": date_key,
        "time_key": time_key,
        "hour_key": hour_key,
        "hour_label_local": hour_label,
    }


def _fact_hourly_schema():
    from pyspark.sql.types import (
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("hour_key", LongType(), False),
            StructField("date_key", IntegerType(), False),
            StructField("time_key", IntegerType(), False),
            StructField("event_date", DateType(), False),
            StructField("hour_label_local", StringType(), False),
            StructField("station_key", IntegerType(), False),
            StructField("station_id", StringType(), False),
            StructField("district_key", IntegerType(), False),
            StructField("aqi_standard_key", IntegerType(), False),
            StructField("window_start", TimestampType(), False),
            StructField("window_end", TimestampType(), False),
            StructField("expected_count", IntegerType(), False),
            StructField("sample_count", LongType(), False),
            StructField("n_pm25", LongType(), False),
            StructField("n_pm10", LongType(), False),
            StructField("n_co", LongType(), False),
            StructField("n_no2", LongType(), False),
            StructField("n_so2", LongType(), False),
            StructField("n_o3", LongType(), False),
            StructField("avg_pm25", DoubleType(), True),
            StructField("avg_pm10", DoubleType(), True),
            StructField("avg_co", DoubleType(), True),
            StructField("avg_no2", DoubleType(), True),
            StructField("avg_so2", DoubleType(), True),
            StructField("avg_o3", DoubleType(), True),
            StructField("nowcast_pm25", DoubleType(), True),
            StructField("nowcast_pm10", DoubleType(), True),
            StructField("aqi_pm25", IntegerType(), True),
            StructField("aqi_pm10", IntegerType(), True),
            StructField("aqi_co", IntegerType(), True),
            StructField("aqi_no2", IntegerType(), True),
            StructField("aqi_so2", IntegerType(), True),
            StructField("aqi_o3", IntegerType(), True),
            StructField("aqi_hour", IntegerType(), True),
            StructField("dominant_pollutant", StringType(), True),
            StructField("aqi_category", StringType(), True),
            StructField("aqi_color", StringType(), True),
            StructField("aqi_delta_1h", IntegerType(), True),
            StructField("aqi_ma_3h", DoubleType(), True),
            StructField("aqi_trend", StringType(), True),
            StructField("avg_temperature", DoubleType(), True),
            StructField("max_temperature", DoubleType(), True),
            StructField("min_temperature", DoubleType(), True),
            StructField("avg_humidity", DoubleType(), True),
            StructField("avg_pressure", DoubleType(), True),
            StructField("avg_wind_speed", DoubleType(), True),
            StructField("max_wind_speed", DoubleType(), True),
            StructField("avg_wind_dir", DoubleType(), True),
            StructField("total_rainfall", DoubleType(), True),
            StructField("completeness_flag", StringType(), False),
            StructField("aqi_status", StringType(), False),
            StructField("aqi_version", StringType(), False),
            StructField("computed_at", TimestampType(), False),
            StructField("run_id", StringType(), False),
        ]
    )


def _agg_district_hourly_schema():
    from pyspark.sql.types import (
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("hour_key", LongType(), False),
            StructField("date_key", IntegerType(), False),
            StructField("time_key", IntegerType(), False),
            StructField("event_date", DateType(), False),
            StructField("hour_label_local", StringType(), False),
            StructField("district_key", IntegerType(), False),
            StructField("district_code", StringType(), False),
            StructField("district_name", StringType(), False),
            StructField("aqi_standard_key", IntegerType(), False),
            StructField("window_start", TimestampType(), False),
            StructField("window_end", TimestampType(), False),
            StructField("station_count", IntegerType(), False),
            StructField("valid_station_count", IntegerType(), False),
            StructField("avg_pm25", DoubleType(), True),
            StructField("avg_pm10", DoubleType(), True),
            StructField("avg_co", DoubleType(), True),
            StructField("avg_no2", DoubleType(), True),
            StructField("avg_so2", DoubleType(), True),
            StructField("avg_o3", DoubleType(), True),
            StructField("nowcast_pm25", DoubleType(), True),
            StructField("nowcast_pm10", DoubleType(), True),
            StructField("aqi_pm25", IntegerType(), True),
            StructField("aqi_pm10", IntegerType(), True),
            StructField("aqi_co", IntegerType(), True),
            StructField("aqi_no2", IntegerType(), True),
            StructField("aqi_so2", IntegerType(), True),
            StructField("aqi_o3", IntegerType(), True),
            StructField("aqi_hour", IntegerType(), True),
            StructField("dominant_pollutant", StringType(), True),
            StructField("aqi_category", StringType(), True),
            StructField("aqi_color", StringType(), True),
            StructField("aqi_delta_1h", IntegerType(), True),
            StructField("aqi_ma_3h", DoubleType(), True),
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


def _merge_hourly_delta(spark, rows: List[dict], schema, columns: Sequence[str], uri: str, entity_col: str) -> int:
    from delta.tables import DeltaTable

    if not rows:
        return 0
    df = spark.createDataFrame(rows, schema=schema).select(*columns)
    if not DeltaTable.isDeltaTable(spark, uri):
        df.write.format("delta").mode("append").partitionBy("event_date").save(uri)
        return len(rows)

    target = DeltaTable.forPath(spark, uri)
    cond = (
        f"t.hour_key = s.hour_key AND t.{entity_col} = s.{entity_col} "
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


def _read_cleansed_watermark(spark, cleansed_uri: str, watermark_delay_s: int) -> Optional[datetime]:
    from pyspark.sql import functions as F

    df = spark.read.format("delta").load(cleansed_uri)
    row = (
        df.filter(~F.array_contains(F.col("rules_failed"), "Q4"))
        .agg(F.max("event_time").alias("max_et"))
        .collect()[0]
    )
    max_et = _as_utc(row["max_et"])
    if max_et is None:
        return None
    return max_et - timedelta(seconds=int(watermark_delay_s))


def _load_hourly_history(
    spark,
    table_uri: str,
    entity_col: str,
    min_ws_utc: datetime,
    max_ws_utc: datetime,
) -> Dict[object, Dict[datetime, dict]]:
    """Nạp lịch sử tối đa 11 giờ liền trước min_ws_utc (và giữa các cửa sổ) để tính Nowcast và xu hướng."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    history: Dict[object, Dict[datetime, dict]] = {}
    if not DeltaTable.isDeltaTable(spark, table_uri):
        return history

    hist_start = min_ws_utc - timedelta(hours=11)
    df = (
        spark.read.format("delta")
        .load(table_uri)
        .filter(
            (F.col("window_start") >= F.lit(hist_start).cast("timestamp"))
            & (F.col("window_start") <= F.lit(max_ws_utc).cast("timestamp"))
        )
        .select(entity_col, "window_start", "avg_pm25", "avg_pm10", "aqi_hour")
    )
    for r in df.collect():
        ws = _as_utc(r["window_start"])
        if ws is None:
            continue
        ent = r[entity_col]
        history.setdefault(ent, {})[ws] = {
            "avg_pm25": r["avg_pm25"],
            "avg_pm10": r["avg_pm10"],
            "aqi_hour": r["aqi_hour"],
        }
    return history


def _compute_nowcast_aqi_and_trend(
    entity_history: Dict[datetime, dict],
    ws: datetime,
    avgs: Dict[str, Optional[float]],
    valid_pollutants: int,
    has_dust_samples: bool,
    trend_threshold: int,
) -> dict:
    """Tính Nowcast 12h, VN_AQI giờ và chỉ số xu hướng dựa trên lịch sử từng trạm/quận."""
    pm25_series = [avgs["pm25"]] + [
        entity_history.get(ws - timedelta(hours=k), {}).get("avg_pm25") for k in range(1, 12)
    ]
    pm10_series = [avgs["pm10"]] + [
        entity_history.get(ws - timedelta(hours=k), {}).get("avg_pm10") for k in range(1, 12)
    ]
    nc_pm25 = nowcast(pm25_series)
    nc_pm10 = nowcast(pm10_series)

    has_dust_nc = (nc_pm25 is not None) or (nc_pm10 is not None)
    aqi_hour, dom, sub = compute_hourly_aqi(
        nc_pm25,
        nc_pm10,
        avgs["co"],
        avgs["so2"],
        avgs["no2"],
        avgs["o3"],
    )

    if aqi_hour is not None:
        aqi_status = "VALID"
    elif not has_dust_samples:
        aqi_status = "INSUFFICIENT_SAMPLES"
    elif not has_dust_nc:
        aqi_status = "INSUFFICIENT_NOWCAST"
    else:
        aqi_status = "MISSING_DUST"

    completeness = classify_completeness(valid_pollutants, len(POLLUTANT_COLUMNS), has_dust_nc)

    prev_1h = entity_history.get(ws - timedelta(hours=1), {}).get("aqi_hour")
    aqi_delta_1h = int(aqi_hour - prev_1h) if (aqi_hour is not None and prev_1h is not None) else None
    recent_aqi = [
        v
        for v in (
            aqi_hour,
            prev_1h,
            entity_history.get(ws - timedelta(hours=2), {}).get("aqi_hour"),
        )
        if v is not None
    ]
    aqi_ma_3h = round(sum(recent_aqi) / len(recent_aqi), 2) if recent_aqi else None
    aqi_trend = classify_aqi_trend(aqi_delta_1h, threshold=trend_threshold)

    return {
        "nowcast_pm25": round(nc_pm25, 3) if nc_pm25 is not None else None,
        "nowcast_pm10": round(nc_pm10, 3) if nc_pm10 is not None else None,
        "aqi_pm25": round_sub_aqi(sub.get("pm25")),
        "aqi_pm10": round_sub_aqi(sub.get("pm10")),
        "aqi_co": round_sub_aqi(sub.get("co")),
        "aqi_no2": round_sub_aqi(sub.get("no2")),
        "aqi_so2": round_sub_aqi(sub.get("so2")),
        "aqi_o3": round_sub_aqi(sub.get("o3")),
        "aqi_hour": aqi_hour,
        "dominant_pollutant": dom,
        "aqi_category": aqi_category(aqi_hour),
        "aqi_color": aqi_color(aqi_hour),
        "aqi_delta_1h": aqi_delta_1h,
        "aqi_ma_3h": aqi_ma_3h,
        "aqi_trend": aqi_trend,
        "completeness_flag": completeness,
        "aqi_status": aqi_status,
    }


def _build_district_hourly_rows(
    spark,
    station_rows: List[dict],
    district_meta: Dict[int, dict],
    agg_uri: str,
    min_ws: datetime,
    max_ws: datetime,
    cfg: GoldConfig,
    computed_at: datetime,
    run_id: str,
) -> List[dict]:
    """Tổng hợp theo quận từ nồng độ trung bình các trạm (không lấy trung bình AQI)."""
    grouped: Dict[Tuple[int, datetime], List[dict]] = {}
    for row in station_rows:
        grouped.setdefault((int(row["district_key"]), row["window_start"]), []).append(row)

    hist = _load_hourly_history(spark, agg_uri, "district_key", min_ws, max_ws)
    out_rows: List[dict] = []

    for (d_key, ws), items in sorted(grouped.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        d_info = district_meta.get(
            d_key, {"district_code": f"D{d_key:02d}", "district_name": f"Quận {d_key}"}
        )
        avgs: Dict[str, Optional[float]] = {}
        valid_pollutants = 0
        for p in POLLUTANT_COLUMNS:
            vals = [it[f"avg_{p}"] for it in items if it[f"avg_{p}"] is not None]
            if vals:
                avgs[p] = round(sum(vals) / len(vals), 4)
                valid_pollutants += 1
            else:
                avgs[p] = None

        has_dust_samples = (avgs["pm25"] is not None) or (avgs["pm10"] is not None)
        d_hist = hist.setdefault(d_key, {})
        calc = _compute_nowcast_aqi_and_trend(
            d_hist,
            ws,
            avgs,
            valid_pollutants=valid_pollutants,
            has_dust_samples=has_dust_samples,
            trend_threshold=cfg.trend_delta_threshold,
        )
        d_hist[ws] = {
            "avg_pm25": avgs["pm25"],
            "avg_pm10": avgs["pm10"],
            "aqi_hour": calc["aqi_hour"],
        }

        def _mean_col(col: str) -> Optional[float]:
            vals = [it[col] for it in items if it[col] is not None]
            return round(sum(vals) / len(vals), 3) if vals else None

        rain_vals = [it["total_rainfall"] for it in items if it["total_rainfall"] is not None]
        valid_stations = sum(1 for it in items if it["aqi_status"] == "VALID")
        sample = items[0]

        out_rows.append(
            {
                "hour_key": sample["hour_key"],
                "date_key": sample["date_key"],
                "time_key": sample["time_key"],
                "event_date": sample["event_date"],
                "hour_label_local": sample["hour_label_local"],
                "district_key": d_key,
                "district_code": d_info["district_code"],
                "district_name": d_info["district_name"],
                "aqi_standard_key": AQI_STANDARD_KEY,
                "window_start": ws,
                "window_end": sample["window_end"],
                "station_count": len(items),
                "valid_station_count": valid_stations,
                "avg_pm25": avgs["pm25"],
                "avg_pm10": avgs["pm10"],
                "avg_co": avgs["co"],
                "avg_no2": avgs["no2"],
                "avg_so2": avgs["so2"],
                "avg_o3": avgs["o3"],
                **calc,
                "avg_temperature": _mean_col("avg_temperature"),
                "avg_humidity": _mean_col("avg_humidity"),
                "avg_pressure": _mean_col("avg_pressure"),
                "avg_wind_speed": _mean_col("avg_wind_speed"),
                "total_rainfall": round(sum(rain_vals) / len(rain_vals), 3) if rain_vals else None,
                "aqi_version": AQI_STANDARD_VERSION,
                "computed_at": computed_at,
                "run_id": run_id,
            }
        )
    return out_rows


def run_hourly_pipeline(
    spark,
    cfg: GoldConfig,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    expected_count: Optional[int] = None,
    interval_s: Optional[float] = None,
    respect_watermark: bool = False,
    skip_ops_log: bool = False,
) -> dict:
    """Chạy pipeline P3: tổng hợp giờ, Nowcast, VN_AQI giờ và tổng hợp quận."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    started_at = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    cleansed_uri = resolve_storage_path(cfg.cleansed_path)
    fact_uri = resolve_storage_path(cfg.fact_hourly_path)
    agg_uri = resolve_storage_path(cfg.agg_district_hourly_path)

    if not DeltaTable.isDeltaTable(spark, cleansed_uri):
        raise FileNotFoundError(f"Không tìm thấy bảng Silver tại {cleansed_uri}")

    ensure_all_reference_tables(spark, cfg)

    s_utc = _as_utc(start_time)
    e_utc = _as_utc(end_time)

    if respect_watermark and e_utc is not None:
        wm = _read_cleansed_watermark(spark, cleansed_uri, cfg.watermark_delay_s)
        if wm is None or e_utc > wm:
            msg = f"Watermark hiện tại ({wm}) chưa vượt cuối cửa sổ ({e_utc}); bỏ qua."
            if not skip_ops_log:
                log_pipeline_run(
                    spark,
                    cfg.ops_run_log_path,
                    pipeline_name="curated_hourly",
                    status="SKIPPED",
                    started_at=started_at,
                    target_window_start=s_utc,
                    target_window_end=e_utc,
                    code_version=cfg.code_version,
                    message=msg,
                    run_id=run_id,
                )
            return {
                "run_id": run_id,
                "status": "SKIPPED",
                "message": msg,
                "rows_in": 0,
                "station_hours_written": 0,
                "district_hours_written": 0,
            }

    exp_cnt = int(expected_count) if expected_count is not None else cfg.expected_count_for(interval_s)
    min_valid_samples = math.ceil(float(cfg.hourly_min_valid_ratio) * exp_cnt)

    base_df = spark.read.format("delta").load(cleansed_uri)
    if s_utc is not None:
        base_df = base_df.filter(
            (F.col("event_date") >= F.lit((s_utc - timedelta(days=1)).date()))
            & (F.col("event_time") >= F.lit(s_utc).cast("timestamp"))
        )
    if e_utc is not None:
        base_df = base_df.filter(
            (F.col("event_date") <= F.lit((e_utc + timedelta(days=1)).date()))
            & (F.col("event_time") < F.lit(e_utc).cast("timestamp"))
        )

    # Quy tắc VN_AQI: loại bỏ bản ghi SUSPECT (Q4, Q7, Q8), giữ OK và INVALID_PARTIAL
    eligible_df = base_df.filter(F.col("quality_flag") != F.lit("SUSPECT"))

    # Single-pass aggregation theo (station_id, window_start, window_end)
    agg_exprs = [
        F.count("*").alias("sample_count"),
        F.avg("temperature").alias("avg_temperature"),
        F.max("temperature").alias("max_temperature"),
        F.min("temperature").alias("min_temperature"),
        F.avg("humidity").alias("avg_humidity"),
        F.avg("pressure").alias("avg_pressure"),
        F.avg("wind_speed").alias("avg_wind_speed"),
        F.max("wind_speed").alias("max_wind_speed"),
        F.sum("rainfall").alias("total_rainfall"),
        F.sum(
            F.when(
                F.col("wind_dir").isNotNull(),
                F.coalesce(F.col("wind_speed"), F.lit(1.0)) * F.sin(F.radians(F.col("wind_dir"))),
            )
        ).alias("_wd_sin"),
        F.sum(
            F.when(
                F.col("wind_dir").isNotNull(),
                F.coalesce(F.col("wind_speed"), F.lit(1.0)) * F.cos(F.radians(F.col("wind_dir"))),
            )
        ).alias("_wd_cos"),
        F.count("wind_dir").alias("_wd_n"),
    ]
    for p in POLLUTANT_COLUMNS:
        agg_exprs.append(F.count(p).alias(f"n_{p}"))
        agg_exprs.append(F.avg(p).alias(f"_raw_avg_{p}"))

    grouped_rows = (
        eligible_df.withColumn("window_start", F.date_trunc("hour", F.col("event_time")))
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 HOUR"))
        .groupBy("station_id", "window_start", "window_end")
        .agg(*agg_exprs)
        .orderBy("window_start", "station_id")
        .collect()
    )

    if not grouped_rows:
        if not skip_ops_log:
            log_pipeline_run(
                spark,
                cfg.ops_run_log_path,
                pipeline_name="curated_hourly",
                status="SKIPPED",
                started_at=started_at,
                target_window_start=s_utc,
                target_window_end=e_utc,
                code_version=cfg.code_version,
                message="Khong co ban ghi hop le trong khoang thoi gian.",
                run_id=run_id,
            )
        return {
            "run_id": run_id,
            "status": "SKIPPED",
            "rows_in": 0,
            "station_hours_written": 0,
            "district_hours_written": 0,
        }

    # Nạp ánh xạ ref.dim_station và ref.dim_district
    dim_st_df = spark.read.format("delta").load(resolve_storage_path(cfg.dim_station_path))
    station_meta = {
        str(r["station_id"]): {"station_key": int(r["station_key"]), "district_key": int(r["district_key"])}
        for r in dim_st_df.filter(F.col("is_current") == F.lit(True))
        .select("station_id", "station_key", "district_key")
        .collect()
    }
    dim_dist_df = spark.read.format("delta").load(resolve_storage_path(cfg.dim_district_path))
    district_meta = {
        int(r["district_key"]): {
            "district_code": str(r["district_code"]),
            "district_name": str(r["district_name"]),
        }
        for r in dim_dist_df.select("district_key", "district_code", "district_name").collect()
    }

    ws_list = [_as_utc(r["window_start"]) for r in grouped_rows if r["window_start"] is not None]
    min_ws, max_ws = min(ws_list), max(ws_list)
    station_hist = _load_hourly_history(spark, fact_uri, "station_id", min_ws, max_ws)

    computed_at = datetime.now(timezone.utc)
    station_rows: List[dict] = []
    rows_in = 0

    for r in grouped_rows:
        sid = str(r["station_id"])
        if sid not in station_meta:
            continue
        ws = _as_utc(r["window_start"])
        we = _as_utc(r["window_end"])
        assert ws is not None and we is not None
        rows_in += int(r["sample_count"])

        keys = local_hour_keys(ws, cfg.utc_offset_hours)
        st_info = station_meta[sid]

        avgs: Dict[str, Optional[float]] = {}
        n_counts: Dict[str, int] = {}
        valid_pollutants = 0
        for p in POLLUTANT_COLUMNS:
            cnt = int(r[f"n_{p}"] or 0)
            n_counts[f"n_{p}"] = cnt
            raw_avg = r[f"_raw_avg_{p}"]
            if cnt >= min_valid_samples and raw_avg is not None:
                avgs[p] = round(float(raw_avg), 4)
                valid_pollutants += 1
            else:
                avgs[p] = None

        has_dust_samples = (avgs["pm25"] is not None) or (avgs["pm10"] is not None)
        s_hist = station_hist.setdefault(sid, {})
        calc = _compute_nowcast_aqi_and_trend(
            s_hist,
            ws,
            avgs,
            valid_pollutants=valid_pollutants,
            has_dust_samples=has_dust_samples,
            trend_threshold=cfg.trend_delta_threshold,
        )
        s_hist[ws] = {
            "avg_pm25": avgs["pm25"],
            "avg_pm10": avgs["pm10"],
            "aqi_hour": calc["aqi_hour"],
        }

        station_rows.append(
            {
                **keys,
                "station_key": st_info["station_key"],
                "station_id": sid,
                "district_key": st_info["district_key"],
                "aqi_standard_key": AQI_STANDARD_KEY,
                "window_start": ws,
                "window_end": we,
                "expected_count": exp_cnt,
                "sample_count": int(r["sample_count"]),
                **n_counts,
                "avg_pm25": avgs["pm25"],
                "avg_pm10": avgs["pm10"],
                "avg_co": avgs["co"],
                "avg_no2": avgs["no2"],
                "avg_so2": avgs["so2"],
                "avg_o3": avgs["o3"],
                **calc,
                "avg_temperature": round(float(r["avg_temperature"]), 3) if r["avg_temperature"] is not None else None,
                "max_temperature": round(float(r["max_temperature"]), 3) if r["max_temperature"] is not None else None,
                "min_temperature": round(float(r["min_temperature"]), 3) if r["min_temperature"] is not None else None,
                "avg_humidity": round(float(r["avg_humidity"]), 3) if r["avg_humidity"] is not None else None,
                "avg_pressure": round(float(r["avg_pressure"]), 3) if r["avg_pressure"] is not None else None,
                "avg_wind_speed": round(float(r["avg_wind_speed"]), 3) if r["avg_wind_speed"] is not None else None,
                "max_wind_speed": round(float(r["max_wind_speed"]), 3) if r["max_wind_speed"] is not None else None,
                "avg_wind_dir": compute_vector_wind_dir(r["_wd_sin"], r["_wd_cos"], int(r["_wd_n"] or 0)),
                "total_rainfall": round(float(r["total_rainfall"]), 3) if r["total_rainfall"] is not None else None,
                "aqi_version": AQI_STANDARD_VERSION,
                "computed_at": computed_at,
                "run_id": run_id,
            }
        )

    n_station = _merge_hourly_delta(
        spark, station_rows, _fact_hourly_schema(), FACT_HOURLY_COLUMNS, fact_uri, "station_key"
    )
    district_rows = _build_district_hourly_rows(
        spark,
        station_rows,
        district_meta,
        agg_uri,
        min_ws,
        max_ws,
        cfg,
        computed_at,
        run_id,
    )
    n_district = _merge_hourly_delta(
        spark,
        district_rows,
        _agg_district_hourly_schema(),
        AGG_DISTRICT_HOURLY_COLUMNS,
        agg_uri,
        "district_key",
    )

    if not skip_ops_log:
        log_pipeline_run(
            spark,
            cfg.ops_run_log_path,
            pipeline_name="curated_hourly",
            status="SUCCESS",
            started_at=started_at,
            rows_in=rows_in,
            rows_out=n_station,
            target_window_start=s_utc or min_ws,
            target_window_end=e_utc or (max_ws + timedelta(hours=1)),
            code_version=cfg.code_version,
            message=f"station_hours={n_station}, district_hours={n_district}, expected_count={exp_cnt}",
            run_id=run_id,
        )

    return {
        "run_id": run_id,
        "status": "SUCCESS",
        "rows_in": rows_in,
        "expected_count": exp_cnt,
        "min_valid_samples": min_valid_samples,
        "station_hours_written": n_station,
        "district_hours_written": n_district,
        "window_min_utc": min_ws.isoformat(),
        "window_max_utc": max_ws.isoformat(),
    }


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Pipeline P3: tổng hợp giờ và VN_AQI giờ vào tầng Gold")
    ap.add_argument("--config", default="config/gold.yaml", help="Đường dẫn file YAML cấu hình Gold")
    ap.add_argument("--cleansed-path", help="Ghi đè đường dẫn cleansed.telemetry")
    ap.add_argument("--start-time", help="Thời điểm bắt đầu (ISO 8601 UTC)")
    ap.add_argument("--end-time", help="Thời điểm kết thúc (ISO 8601 UTC, exclusive)")
    ap.add_argument("--target-hour", help="Chỉ định một giờ bắt đầu duy nhất (ISO 8601 UTC)")
    ap.add_argument("--expected-count", type=int, help="Số mẫu kỳ vọng trong 1 giờ (mặc định từ interval_s)")
    ap.add_argument("--interval-s", type=float, help="Chu kỳ lấy mẫu (giây) để suy ra expected_count")
    ap.add_argument("--min-valid-ratio", type=float, help="Tỉ lệ mẫu hợp lệ tối thiểu trong giờ (mặc định 0.75)")
    ap.add_argument("--respect-watermark", action="store_true", help="Chỉ tính khi watermark Silver vượt cuối giờ")
    ap.add_argument("--skip-ops-log", action="store_true", help="Không ghi nhật ký vào ops.pipeline_run_log")
    return ap.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    from lakehouse.spark_session import get_spark

    args = parse_args(argv)
    cfg = load_gold_config(args.config)
    if args.cleansed_path:
        cfg.cleansed_path = args.cleansed_path
    if args.min_valid_ratio is not None:
        cfg.hourly_min_valid_ratio = args.min_valid_ratio

    start_dt = _parse_iso_utc(args.start_time)
    end_dt = _parse_iso_utc(args.end_time)
    if args.target_hour:
        start_dt = _parse_iso_utc(args.target_hour)
        assert start_dt is not None
        start_dt = start_dt.replace(minute=0, second=0, microsecond=0)
        end_dt = start_dt + timedelta(hours=1)

    spark = get_spark("p3-curated-hourly", with_kafka=False, driver_memory=None)
    spark.sparkContext.setLogLevel("WARN")
    try:
        res = run_hourly_pipeline(
            spark,
            cfg,
            start_time=start_dt,
            end_time=end_dt,
            expected_count=args.expected_count,
            interval_s=args.interval_s,
            respect_watermark=args.respect_watermark,
            skip_ops_log=args.skip_ops_log,
        )
    finally:
        spark.stop()

    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
