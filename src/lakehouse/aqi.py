"""Tính chỉ số VN_AQI theo Quyết định 1459/QĐ-TCMT (12/11/2019)."""
from decimal import Decimal, ROUND_HALF_UP
from typing import Dict, List, Optional, Tuple

I_LEVELS = [0, 50, 100, 150, 200, 300, 400, 500]

# Bảng 2 của QĐ 1459/QĐ-TCMT (đơn vị: ug/m3)
BREAKPOINTS: Dict[str, List[Optional[float]]] = {
    "o3_1h":  [0, 160, 200, 300, 400, 800, 1000, 1200],
    "o3_8h":  [0, 100, 120, 170, 210, 400, None, None],
    "co":     [0, 10000, 30000, 45000, 60000, 90000, 120000, 150000],
    "so2":    [0, 125, 350, 550, 800, 1600, 2100, 2630],
    "no2":    [0, 100, 200, 700, 1200, 2350, 3100, 3850],
    "pm10":   [0, 50, 150, 250, 350, 420, 500, 600],
    "pm25":   [0, 25, 50, 80, 150, 250, 350, 500],
}


def round_half_up(val: float) -> int:
    return int(Decimal(str(val)).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def nowcast(hourly_values: List[Optional[float]]) -> Optional[float]:
    """Tính Nowcast từ tối đa 12 giá trị trung bình 1h (c1 là giờ hiện tại)."""
    if not hourly_values:
        return None
    recent3 = [v for v in hourly_values[:3] if v is not None]
    if len(recent3) < 2:
        return None
    valid = [v for v in hourly_values[:12] if v is not None]
    c_min, c_max = min(valid), max(valid)
    if c_max <= 0:
        return 0.0
    w_star = c_min / c_max
    w = 0.5 if w_star <= 0.5 else w_star
    num = sum((w ** i) * v for i, v in enumerate(hourly_values[:12]) if v is not None)
    den = sum((w ** i) for i, v in enumerate(hourly_values[:12]) if v is not None)
    return num / den if den > 0 else None


def aqi_from_bp(conc: Optional[float], key: str) -> Optional[float]:
    if conc is None or conc < 0:
        return None
    bps = BREAKPOINTS[key]
    # Tìm mức i cao nhất có BP_i không None
    last_idx = max(idx for idx, b in enumerate(bps) if b is not None)
    if conc >= bps[last_idx]:
        return float(I_LEVELS[last_idx])
    for i in range(last_idx):
        bp_i, bp_next = bps[i], bps[i + 1]
        if bp_next is None:
            break
        if bp_i <= conc <= bp_next:
            return ((I_LEVELS[i + 1] - I_LEVELS[i]) / (bp_next - bp_i)) * (conc - bp_i) + I_LEVELS[i]
    return None


def aqi_category(aqi_val: Optional[int]) -> Optional[str]:
    if aqi_val is None:
        return None
    if aqi_val <= 50:
        return "Tốt"
    if aqi_val <= 100:
        return "Trung bình"
    if aqi_val <= 150:
        return "Kém"
    if aqi_val <= 200:
        return "Xấu"
    if aqi_val <= 300:
        return "Rất xấu"
    return "Nguy hại"


def compute_hourly_aqi(
    pm25_nc: Optional[float],
    pm10_nc: Optional[float],
    co: Optional[float],
    so2: Optional[float],
    no2: Optional[float],
    o3: Optional[float],
) -> Tuple[Optional[int], Optional[str], Dict[str, Optional[float]]]:
    """Tính AQI giờ; bắt buộc có ít nhất một trong hai thông số bụi."""
    if pm25_nc is None and pm10_nc is None:
        return None, None, {}
    sub = {
        "pm25": aqi_from_bp(pm25_nc, "pm25"),
        "pm10": aqi_from_bp(pm10_nc, "pm10"),
        "co": aqi_from_bp(co, "co"),
        "so2": aqi_from_bp(so2, "so2"),
        "no2": aqi_from_bp(no2, "no2"),
        "o3": aqi_from_bp(o3, "o3_1h"),
    }
    valid = {k: v for k, v in sub.items() if v is not None}
    if not valid:
        return None, None, sub
    dom = max(valid, key=lambda k: valid[k])
    return round_half_up(valid[dom]), dom, sub
