"""Quản lý 5 bảng chiều vùng Reference: dim_station, dim_district, dim_time, dim_date, dim_aqi_breakpoint."""
from __future__ import annotations

from datetime import date, timedelta
from typing import Dict, List

from lakehouse.aqi import AQI_STANDARD_KEY, AQI_STANDARD_VERSION, BREAKPOINTS, I_LEVELS
from silver.reference import (
    DIM_STATION_COLUMNS,
    ensure_dim_station,
    load_stations_from_simulator_yaml,
    write_dim_station,
)

from .config import GoldConfig, resolve_storage_path

DIM_DISTRICT_COLUMNS = ("district_key", "district_code", "district_name")
DIM_TIME_COLUMNS = (
    "time_key",
    "hour_label",
    "window_start_local",
    "window_end_local",
    "hour_end",
    "is_rush_hour",
    "day_part",
)
DIM_DATE_COLUMNS = (
    "date_key",
    "full_date",
    "year",
    "quarter",
    "month",
    "day",
    "day_of_week",
    "day_name",
    "season",
    "is_weekend",
)
DIM_AQI_BREAKPOINT_COLUMNS = (
    "aqi_standard_key",
    "aqi_version",
    "pollutant",
    "avg_period",
    "level_index",
    "i_value",
    "bp_value",
    "unit",
    "effective_date",
)

_VIET_DAY_NAMES = {
    1: "Thứ Hai",
    2: "Thứ Ba",
    3: "Thứ Tư",
    4: "Thứ Năm",
    5: "Thứ Sáu",
    6: "Thứ Bảy",
    7: "Chủ Nhật",
}

_BP_KEY_META = {
    "o3_1h": ("o3", "1h"),
    "o3_8h": ("o3", "8h"),
    "co": ("co", "1h"),
    "so2": ("so2", "1h"),
    "no2": ("no2", "1h"),
    "pm10": ("pm10", "24h"),
    "pm25": ("pm25", "24h"),
}


def build_dim_district_records(sim_config_path: str, extra_stations: int = 0) -> List[dict]:
    """Trích danh sách quận duy nhất theo đúng thứ tự district_key của dim_station."""
    stations = load_stations_from_simulator_yaml(sim_config_path, extra_stations=extra_stations)
    seen: Dict[int, dict] = {}
    for st in stations:
        dk = int(st["district_key"])
        if dk not in seen:
            seen[dk] = {
                "district_key": dk,
                "district_code": str(st["district_code"]),
                "district_name": str(st["district_name"]),
            }
    return [seen[k] for k in sorted(seen)]


def build_dim_time_records() -> List[dict]:
    """Sinh 24 khung giờ địa phương (UTC+7) theo quy ước nhãn giờ kết thúc 01:00..00:00."""
    rows: List[dict] = []
    for time_key in range(1, 25):
        start_h = time_key - 1
        end_h = 0 if time_key == 24 else time_key
        hour_label = f"{end_h:02d}:00"
        if time_key in (1, 2, 3, 4, 5, 24):
            day_part = "Đêm"
        elif time_key in (6, 7, 8, 9, 10, 11):
            day_part = "Sáng"
        elif time_key in (12, 13):
            day_part = "Trưa"
        elif time_key in (14, 15, 16, 17):
            day_part = "Chiều"
        else:
            day_part = "Tối"

        rows.append(
            {
                "time_key": time_key,
                "hour_label": hour_label,
                "window_start_local": f"{start_h:02d}:00",
                "window_end_local": hour_label,
                "hour_end": time_key,
                "is_rush_hour": time_key in (8, 9, 18, 19, 20),
                "day_part": day_part,
            }
        )
    return rows


def _season_hanoi(month: int) -> str:
    if month in (2, 3, 4):
        return "Xuân"
    if month in (5, 6, 7):
        return "Hạ"
    if month in (8, 9, 10):
        return "Thu"
    return "Đông"


def build_dim_date_records(start_date_str: str, end_date_str: str) -> List[dict]:
    """Sinh bảng chiều ngày từ start_date_str đến end_date_str (bao gồm hai đầu)."""
    start_d = date.fromisoformat(start_date_str)
    end_d = date.fromisoformat(end_date_str)
    if end_d < start_d:
        raise ValueError(f"dim_date_end ({end_d}) < dim_date_start ({start_d})")

    rows: List[dict] = []
    cur = start_d
    while cur <= end_d:
        dow = cur.isoweekday()
        rows.append(
            {
                "date_key": int(cur.strftime("%Y%m%d")),
                "full_date": cur,
                "year": cur.year,
                "quarter": (cur.month - 1) // 3 + 1,
                "month": cur.month,
                "day": cur.day,
                "day_of_week": dow,
                "day_name": _VIET_DAY_NAMES[dow],
                "season": _season_hanoi(cur.month),
                "is_weekend": dow >= 6,
            }
        )
        cur += timedelta(days=1)
    return rows


def build_dim_aqi_breakpoint_records() -> List[dict]:
    """Sinh 56 dòng ngưỡng VN_AQI theo Bảng 2 của Quyết định 1459/QĐ-TCMT."""
    eff_date = date(2019, 11, 12)
    rows: List[dict] = []
    for key, (pollutant, avg_period) in _BP_KEY_META.items():
        bps = BREAKPOINTS[key]
        for idx, (i_val, bp_val) in enumerate(zip(I_LEVELS, bps), start=1):
            rows.append(
                {
                    "aqi_standard_key": AQI_STANDARD_KEY,
                    "aqi_version": AQI_STANDARD_VERSION,
                    "pollutant": pollutant,
                    "avg_period": avg_period,
                    "level_index": idx,
                    "i_value": int(i_val),
                    "bp_value": float(bp_val) if bp_val is not None else None,
                    "unit": "ug/m3",
                    "effective_date": eff_date,
                }
            )
    return rows


def write_dim_district(spark, dim_district_path: str, records: List[dict], overwrite: bool = True) -> str:
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("district_key", IntegerType(), False),
            StructField("district_code", StringType(), False),
            StructField("district_name", StringType(), False),
        ]
    )
    uri = resolve_storage_path(dim_district_path)
    df = spark.createDataFrame(records, schema=schema).select(*DIM_DISTRICT_COLUMNS)
    df.write.format("delta").mode("overwrite" if overwrite else "append").save(uri)
    return uri


def write_dim_time(spark, dim_time_path: str, records: List[dict], overwrite: bool = True) -> str:
    from pyspark.sql.types import BooleanType, IntegerType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("time_key", IntegerType(), False),
            StructField("hour_label", StringType(), False),
            StructField("window_start_local", StringType(), False),
            StructField("window_end_local", StringType(), False),
            StructField("hour_end", IntegerType(), False),
            StructField("is_rush_hour", BooleanType(), False),
            StructField("day_part", StringType(), False),
        ]
    )
    uri = resolve_storage_path(dim_time_path)
    df = spark.createDataFrame(records, schema=schema).select(*DIM_TIME_COLUMNS)
    df.write.format("delta").mode("overwrite" if overwrite else "append").save(uri)
    return uri


def write_dim_date(spark, dim_date_path: str, records: List[dict], overwrite: bool = True) -> str:
    from pyspark.sql.types import BooleanType, DateType, IntegerType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("date_key", IntegerType(), False),
            StructField("full_date", DateType(), False),
            StructField("year", IntegerType(), False),
            StructField("quarter", IntegerType(), False),
            StructField("month", IntegerType(), False),
            StructField("day", IntegerType(), False),
            StructField("day_of_week", IntegerType(), False),
            StructField("day_name", StringType(), False),
            StructField("season", StringType(), False),
            StructField("is_weekend", BooleanType(), False),
        ]
    )
    uri = resolve_storage_path(dim_date_path)
    df = spark.createDataFrame(records, schema=schema).select(*DIM_DATE_COLUMNS)
    df.write.format("delta").mode("overwrite" if overwrite else "append").save(uri)
    return uri


def write_dim_aqi_breakpoint(
    spark, dim_aqi_breakpoint_path: str, records: List[dict], overwrite: bool = True
) -> str:
    from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("aqi_standard_key", IntegerType(), False),
            StructField("aqi_version", StringType(), False),
            StructField("pollutant", StringType(), False),
            StructField("avg_period", StringType(), False),
            StructField("level_index", IntegerType(), False),
            StructField("i_value", IntegerType(), False),
            StructField("bp_value", DoubleType(), True),
            StructField("unit", StringType(), False),
            StructField("effective_date", DateType(), False),
        ]
    )
    uri = resolve_storage_path(dim_aqi_breakpoint_path)
    df = spark.createDataFrame(records, schema=schema).select(*DIM_AQI_BREAKPOINT_COLUMNS)
    df.write.format("delta").mode("overwrite" if overwrite else "append").save(uri)
    return uri


def init_all_reference_tables(
    spark,
    cfg: GoldConfig,
    overwrite: bool = True,
    extra_stations: int = 0,
) -> Dict[str, dict]:
    """Khởi tạo hoặc nạp lại toàn bộ 5 bảng vùng Reference."""
    from delta.tables import DeltaTable

    results: Dict[str, dict] = {}

    st_uri = resolve_storage_path(cfg.dim_station_path)
    if overwrite or not DeltaTable.isDeltaTable(spark, st_uri):
        stations = load_stations_from_simulator_yaml(cfg.simulator_config_path, extra_stations=extra_stations)
        write_dim_station(spark, cfg.dim_station_path, stations, overwrite=True)
        st_count = len(stations)
    else:
        st_count = spark.read.format("delta").load(st_uri).count()
    results["dim_station"] = {"uri": st_uri, "rows": int(st_count)}

    dist_uri = resolve_storage_path(cfg.dim_district_path)
    if overwrite or not DeltaTable.isDeltaTable(spark, dist_uri):
        districts = build_dim_district_records(cfg.simulator_config_path, extra_stations=extra_stations)
        write_dim_district(spark, cfg.dim_district_path, districts, overwrite=True)
        dist_count = len(districts)
    else:
        dist_count = spark.read.format("delta").load(dist_uri).count()
    results["dim_district"] = {"uri": dist_uri, "rows": int(dist_count)}

    time_uri = resolve_storage_path(cfg.dim_time_path)
    if overwrite or not DeltaTable.isDeltaTable(spark, time_uri):
        times = build_dim_time_records()
        write_dim_time(spark, cfg.dim_time_path, times, overwrite=True)
        time_count = len(times)
    else:
        time_count = spark.read.format("delta").load(time_uri).count()
    results["dim_time"] = {"uri": time_uri, "rows": int(time_count)}

    date_uri = resolve_storage_path(cfg.dim_date_path)
    if overwrite or not DeltaTable.isDeltaTable(spark, date_uri):
        dates = build_dim_date_records(cfg.dim_date_start, cfg.dim_date_end)
        write_dim_date(spark, cfg.dim_date_path, dates, overwrite=True)
        date_count = len(dates)
    else:
        date_count = spark.read.format("delta").load(date_uri).count()
    results["dim_date"] = {"uri": date_uri, "rows": int(date_count)}

    bp_uri = resolve_storage_path(cfg.dim_aqi_breakpoint_path)
    if overwrite or not DeltaTable.isDeltaTable(spark, bp_uri):
        bps = build_dim_aqi_breakpoint_records()
        write_dim_aqi_breakpoint(spark, cfg.dim_aqi_breakpoint_path, bps, overwrite=True)
        bp_count = len(bps)
    else:
        bp_count = spark.read.format("delta").load(bp_uri).count()
    results["dim_aqi_breakpoint"] = {"uri": bp_uri, "rows": int(bp_count)}

    return results


def ensure_all_reference_tables(spark, cfg: GoldConfig) -> Dict[str, dict]:
    """Bảo đảm 5 bảng Reference đều tồn tại (chỉ tạo bảng còn thiếu)."""
    return init_all_reference_tables(spark, cfg, overwrite=False)


__all__ = [
    "DIM_AQI_BREAKPOINT_COLUMNS",
    "DIM_DATE_COLUMNS",
    "DIM_DISTRICT_COLUMNS",
    "DIM_STATION_COLUMNS",
    "DIM_TIME_COLUMNS",
    "build_dim_aqi_breakpoint_records",
    "build_dim_date_records",
    "build_dim_district_records",
    "build_dim_time_records",
    "ensure_all_reference_tables",
    "ensure_dim_station",
    "init_all_reference_tables",
]
