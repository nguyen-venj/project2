"""Khởi tạo hoặc cập nhật bảng tham chiếu ref.dim_station từ config/simulator.yaml.

Chạy (trong container spark):
  docker compose exec spark python scripts/ops/init_dim_station.py
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

SRC_DIR = str(Path(__file__).resolve().parents[2] / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from lakehouse.spark_session import get_spark  # noqa: E402
from silver.config import load_silver_config  # noqa: E402
from silver.reference import load_stations_from_simulator_yaml, write_dim_station  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Khởi tạo bảng Delta ref.dim_station (SCD2)")
    ap.add_argument("--config", default="config/silver.yaml", help="Đường dẫn file cấu hình Silver")
    ap.add_argument("--sim-config", help="Đường dẫn config/simulator.yaml")
    ap.add_argument("--dim-station-path", help="Đường dẫn bảng Delta ref.dim_station")
    ap.add_argument("--extra-stations", type=int, default=0, help="Tổng số trạm (ví dụ 20 cho S1, 50 cho S2)")
    args = ap.parse_args()

    cfg = load_silver_config(args.config)
    sim_cfg = args.sim_config or cfg.simulator_config_path
    dim_path = args.dim_station_path or cfg.dim_station_path

    stations = load_stations_from_simulator_yaml(sim_cfg, extra_stations=args.extra_stations)
    spark = get_spark("init-dim-station", with_kafka=False, driver_memory="1g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        uri = write_dim_station(spark, dim_path, stations, overwrite=True)
    finally:
        spark.stop()

    print(f"Da ghi {len(stations)} tram vao {uri}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
