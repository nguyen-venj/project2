"""Quản lý bảng tham chiếu ref.dim_station phục vụ kiểm tra Q3 ở tầng Silver."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import List, Set

from .config import resolve_storage_path

DIM_STATION_COLUMNS = (
    "station_key",
    "station_id",
    "station_name",
    "district_key",
    "district_code",
    "district_name",
    "lat",
    "lon",
    "sensor_type",
    "valid_from",
    "valid_to",
    "is_current",
)

DEFAULT_VALID_FROM = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


def load_stations_from_simulator_yaml(sim_config_path: str, extra_stations: int = 0) -> List[dict]:
    """Đọc danh sách trạm từ simulator.yaml và chuẩn hóa thành bản ghi dim_station (SCD2)."""
    import yaml

    with open(sim_config_path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    base = list(raw.get("stations") or [])
    if not base:
        raise ValueError(f"Không tìm thấy danh sách stations trong {sim_config_path}")

    expanded = [dict(st) for st in base]
    if extra_stations > len(expanded):
        # Sinh thêm ST06..ST{N} theo đúng quy luật của simulator/config.py
        for i in range(len(expanded), extra_stations):
            tpl = base[i % len(base)]
            expanded.append(
                {
                    "station_id": f"ST{i + 1:02d}",
                    "district_code": tpl["district_code"],
                    "district_name": tpl["district_name"],
                    "lat": tpl["lat"],
                    "lon": tpl["lon"],
                    "scale": tpl.get("scale", 1.0),
                }
            )

    district_keys: dict[str, int] = {}
    records: List[dict] = []
    for idx, st in enumerate(expanded, start=1):
        d_code = str(st["district_code"]).strip()
        d_name = str(st["district_name"]).strip()
        if d_code not in district_keys:
            district_keys[d_code] = len(district_keys) + 1
        sid = str(st["station_id"]).strip()
        records.append(
            {
                "station_key": idx,
                "station_id": sid,
                "station_name": f"Trạm {d_name}" if idx <= len(base) else f"Trạm {sid} ({d_name})",
                "district_key": district_keys[d_code],
                "district_code": d_code,
                "district_name": d_name,
                "lat": float(st["lat"]),
                "lon": float(st["lon"]),
                "sensor_type": "IoT-AQ-Weather-Sim",
                "valid_from": DEFAULT_VALID_FROM,
                "valid_to": None,
                "is_current": True,
            }
        )
    return records


def write_dim_station(
    spark,
    dim_station_path: str,
    stations: List[dict],
    overwrite: bool = True,
) -> str:
    """Ghi bảng Delta ref.dim_station theo schema chuẩn SCD loại 2."""
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("station_key", IntegerType(), False),
            StructField("station_id", StringType(), False),
            StructField("station_name", StringType(), False),
            StructField("district_key", IntegerType(), False),
            StructField("district_code", StringType(), False),
            StructField("district_name", StringType(), False),
            StructField("lat", DoubleType(), False),
            StructField("lon", DoubleType(), False),
            StructField("sensor_type", StringType(), False),
            StructField("valid_from", TimestampType(), False),
            StructField("valid_to", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
        ]
    )
    table_uri = resolve_storage_path(dim_station_path)
    df = spark.createDataFrame(stations, schema=schema).select(*DIM_STATION_COLUMNS)
    mode = "overwrite" if overwrite else "append"
    df.write.format("delta").mode(mode).save(table_uri)
    return table_uri


def ensure_dim_station(
    spark,
    dim_station_path: str,
    sim_config_path: str,
    extra_stations: int = 0,
) -> str:
    """Tạo bảng ref.dim_station nếu chưa tồn tại trong kho Delta."""
    from delta.tables import DeltaTable

    table_uri = resolve_storage_path(dim_station_path)
    if not DeltaTable.isDeltaTable(spark, table_uri):
        stations = load_stations_from_simulator_yaml(sim_config_path, extra_stations=extra_stations)
        write_dim_station(spark, dim_station_path, stations, overwrite=True)
    return table_uri


def get_active_station_ids(spark, dim_station_path: str) -> Set[str]:
    """Đọc tập mã trạm đang hiệu lực (is_current = True) từ ref.dim_station."""
    from pyspark.sql import functions as F

    table_uri = resolve_storage_path(dim_station_path)
    df = spark.read.format("delta").load(table_uri)
    rows = df.filter(F.col("is_current") == F.lit(True)).select("station_id").distinct().collect()
    return {str(r["station_id"]) for r in rows if r["station_id"]}
