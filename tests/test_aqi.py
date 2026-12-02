"""Kiểm thử đơn vị cho mô-đun tính VN_AQI và Nowcast (QĐ 1459/QĐ-TCMT)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse.aqi import aqi_category, aqi_from_bp, compute_hourly_aqi, nowcast, round_half_up


def test_nowcast_requires_two_of_three_recent():
    assert nowcast([10.0, None, None, 15.0, 20.0]) is None
    nc = nowcast([30.0, 20.0, None, 10.0])
    assert nc is not None and 10.0 <= nc <= 30.0


def test_nowcast_weight_floor():
    # c_min / c_max = 10 / 100 = 0.1 <= 0.5 -> w = 0.5
    vals = [100.0, 10.0, 10.0]
    expected = (100.0 + 0.5 * 10.0 + 0.25 * 10.0) / (1.0 + 0.5 + 0.25)
    assert abs(nowcast(vals) - expected) < 1e-9


def test_breakpoints_and_half_up():
    assert aqi_from_bp(25.0, "pm25") == 50.0
    assert aqi_from_bp(37.5, "pm25") == 75.0
    assert round_half_up(59.35) == 59
    assert round_half_up(59.5) == 60


def test_hourly_aqi_requires_dust():
    aqi, dom, _ = compute_hourly_aqi(None, None, 5000.0, 50.0, 50.0, 50.0)
    assert aqi is None and dom is None


def test_hourly_aqi_dominant_pollutant():
    aqi, dom, _ = compute_hourly_aqi(65.0, 80.0, 2000.0, 40.0, 40.0, 60.0)
    assert dom == "pm25"
    assert aqi == 125
    assert aqi_category(aqi) == "Kém"
