"""Kiểm thử đơn vị cho mô-đun tính VN_AQI và Nowcast (QĐ 1459/QĐ-TCMT)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse.aqi import (
    AQI_STANDARD_VERSION,
    DAILY_MIN_HOURS,
    HOURLY_MIN_VALID_RATIO,
    ROLLING_8H_MIN_HOURS,
    aqi_category,
    aqi_color,
    aqi_from_bp,
    classify_completeness,
    compute_daily_aqi,
    compute_hourly_aqi,
    nowcast,
    round_half_up,
)


def test_nowcast_requires_two_of_three_recent():
    assert nowcast([10.0, None, None, 15.0, 20.0]) is None
    assert nowcast([-5.0, -1.0, None]) is None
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
    # O3 8h chỉ tính đến 400 ug/m3 (I = 300); lớn hơn 400 phải trả về None
    assert aqi_from_bp(400.0, "o3_8h") == 300.0
    assert aqi_from_bp(400.1, "o3_8h") is None


def test_hourly_aqi_requires_dust():
    aqi, dom, _ = compute_hourly_aqi(None, None, 5000.0, 50.0, 50.0, 50.0)
    assert aqi is None and dom is None


def test_hourly_aqi_dominant_pollutant():
    aqi, dom, _ = compute_hourly_aqi(65.0, 80.0, 2000.0, 40.0, 40.0, 60.0)
    assert dom == "pm25"
    assert aqi == 125
    assert aqi_category(aqi) == "Kém"
    assert aqi_color(aqi) == "Da cam"


def test_daily_aqi_and_o3_8h_fallback():
    # Thiếu cả bụi thì không tính AQI ngày
    aqi_none, dom_none, _ = compute_daily_aqi(None, None, 10000.0, 100.0, 100.0, 160.0, 100.0)
    assert aqi_none is None and dom_none is None

    # Khi o3_8h > 400 ug/m3 -> bỏ o3_8h, dùng o3_1h (350 ug/m3 -> AQI 175)
    aqi, dom, sub = compute_daily_aqi(30.0, 40.0, 5000.0, 50.0, 50.0, 350.0, 450.0)
    assert sub["o3_8h"] is None
    assert sub["o3_1h"] == 175.0
    assert sub["o3"] == 175.0
    assert dom == "o3"
    assert aqi == 175
    assert aqi_category(aqi) == "Xấu"
    assert aqi_color(aqi) == "Đỏ"


def test_aqi_colors_and_completeness_constants():
    assert AQI_STANDARD_VERSION == "VN_AQI_2019"
    assert HOURLY_MIN_VALID_RATIO == 0.75
    assert ROLLING_8H_MIN_HOURS == 6
    assert DAILY_MIN_HOURS == 18

    assert [aqi_color(v) for v in (20, 75, 125, 175, 250, 350)] == [
        "Xanh",
        "Vàng",
        "Da cam",
        "Đỏ",
        "Tím",
        "Nâu",
    ]
    assert classify_completeness(6, 6, True) == "COMPLETE"
    assert classify_completeness(4, 6, True) == "PARTIAL"
    assert classify_completeness(4, 6, False) == "INSUFFICIENT"
