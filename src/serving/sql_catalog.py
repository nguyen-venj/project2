"""Sinh DDL đăng ký bảng Delta Lake và các view phục vụ trong Trino."""
from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Set

from .config import ServingConfig, TableSpec

SERVING_VIEW_NAMES = (
    "v_station_latest_aqi",
    "v_district_latest_aqi",
    "v_hourly_aqi_trend",
    "v_daily_aqi_trend",
    "v_station_ranking",
    "v_data_quality_summary",
    "v_pipeline_health",
    "v_ops_run_summary",
    "v_dq_results_latest",
    "v_pipeline_metrics_latest",
)


def build_schema_ddls(cfg: ServingConfig) -> List[str]:
    """Sinh các câu lệnh CREATE SCHEMA IF NOT EXISTS cho delta.* và serving.aq."""
    delta_schemas: List[str] = []
    for spec in cfg.tables:
        if spec.schema not in delta_schemas:
            delta_schemas.append(spec.schema)

    ddls = [f"CREATE SCHEMA IF NOT EXISTS {cfg.delta_catalog}.{sch}" for sch in delta_schemas]
    ddls.append(f"CREATE SCHEMA IF NOT EXISTS {cfg.serving_catalog}.{cfg.serving_schema}")
    return ddls


def build_register_table_sql(cfg: ServingConfig, spec: TableSpec) -> str:
    """Sinh lời gọi procedure delta.system.register_table cho một bảng Delta trên S3."""
    s3_loc = spec.s3_uri(cfg.s3_bucket)
    return (
        f"CALL {cfg.delta_catalog}.system.register_table("
        f"schema_name => '{spec.schema}', "
        f"table_name => '{spec.table}', "
        f"table_location => '{s3_loc}')"
    )


def build_view_ddls(
    cfg: ServingConfig,
    registered_tables: Optional[Iterable[str]] = None,
) -> Dict[str, str]:
    """Sinh 8 câu lệnh CREATE OR REPLACE VIEW trong catalog serving."""
    reg: Set[str] = set(registered_tables) if registered_tables is not None else {t.full_name for t in cfg.tables}
    d = cfg.delta_catalog
    s = f"{cfg.serving_catalog}.{cfg.serving_schema}"

    views: Dict[str, str] = {}

    # 1. Trạng thái VN_AQI giờ mới nhất của từng trạm (ưu tiên giờ có VN_AQI hợp lệ)
    views["v_station_latest_aqi"] = f"""
CREATE OR REPLACE VIEW {s}.v_station_latest_aqi AS
WITH ranked AS (
    SELECT
        f.hour_key,
        f.date_key,
        f.time_key,
        f.event_date,
        f.hour_label_local,
        f.station_key,
        f.station_id,
        f.district_key,
        CAST(f.window_start AS TIMESTAMP WITH TIME ZONE) AS window_start,
        CAST(f.window_end AS TIMESTAMP WITH TIME ZONE) AS time_utc,
        f.expected_count,
        f.sample_count,
        f.avg_pm25,
        f.avg_pm10,
        f.avg_co,
        f.avg_no2,
        f.avg_so2,
        f.avg_o3,
        f.nowcast_pm25,
        f.nowcast_pm10,
        f.aqi_pm25,
        f.aqi_pm10,
        f.aqi_co,
        f.aqi_no2,
        f.aqi_so2,
        f.aqi_o3,
        f.aqi_hour,
        f.dominant_pollutant,
        f.aqi_category,
        f.aqi_color,
        f.aqi_delta_1h,
        f.aqi_ma_3h,
        f.aqi_trend,
        f.avg_temperature,
        f.avg_humidity,
        f.avg_pressure,
        f.avg_wind_speed,
        f.avg_wind_dir,
        f.total_rainfall,
        f.completeness_flag,
        f.aqi_status,
        CAST(f.computed_at AS TIMESTAMP WITH TIME ZONE) AS computed_at,
        ROW_NUMBER() OVER (
            PARTITION BY f.station_key
            ORDER BY
                CASE WHEN f.aqi_hour IS NOT NULL THEN 0 ELSE 1 END ASC,
                f.window_end DESC
        ) AS rn
    FROM {d}.curated.fact_aq_hourly f
)
SELECT
    r.hour_key,
    r.date_key,
    r.time_key,
    r.event_date,
    r.hour_label_local,
    r.station_key,
    r.station_id,
    st.station_name,
    r.district_key,
    di.district_code,
    di.district_name,
    st.lat,
    st.lon,
    r.window_start,
    r.time_utc,
    r.expected_count,
    r.sample_count,
    r.avg_pm25,
    r.avg_pm10,
    r.avg_co,
    r.avg_no2,
    r.avg_so2,
    r.avg_o3,
    r.nowcast_pm25,
    r.nowcast_pm10,
    r.aqi_pm25,
    r.aqi_pm10,
    r.aqi_co,
    r.aqi_no2,
    r.aqi_so2,
    r.aqi_o3,
    r.aqi_hour,
    r.dominant_pollutant,
    r.aqi_category,
    r.aqi_color,
    r.aqi_delta_1h,
    r.aqi_ma_3h,
    r.aqi_trend,
    r.avg_temperature,
    r.avg_humidity,
    r.avg_pressure,
    r.avg_wind_speed,
    r.avg_wind_dir,
    r.total_rainfall,
    r.completeness_flag,
    r.aqi_status,
    r.computed_at
FROM ranked r
JOIN {d}.ref.dim_station st
    ON r.station_key = st.station_key AND st.is_current = TRUE
JOIN {d}.ref.dim_district di
    ON r.district_key = di.district_key
WHERE r.rn = 1
""".strip()

    # 2. Trạng thái VN_AQI giờ mới nhất của từng quận (kèm tọa độ trung bình để vẽ bản đồ quận)
    views["v_district_latest_aqi"] = f"""
CREATE OR REPLACE VIEW {s}.v_district_latest_aqi AS
WITH district_coords AS (
    SELECT
        district_key,
        AVG(lat) AS lat,
        AVG(lon) AS lon
    FROM {d}.ref.dim_station
    WHERE is_current = TRUE
    GROUP BY district_key
),
ranked AS (
    SELECT
        a.*,
        CAST(a.window_end AS TIMESTAMP WITH TIME ZONE) AS time_utc,
        ROW_NUMBER() OVER (
            PARTITION BY a.district_key
            ORDER BY
                CASE WHEN a.aqi_hour IS NOT NULL THEN 0 ELSE 1 END ASC,
                a.window_end DESC
        ) AS rn
    FROM {d}.curated.agg_district_hourly a
)
SELECT
    r.hour_key,
    r.event_date,
    r.hour_label_local,
    r.district_key,
    r.district_code,
    r.district_name,
    c.lat,
    c.lon,
    r.time_utc,
    r.station_count,
    r.valid_station_count,
    r.avg_pm25,
    r.avg_pm10,
    r.avg_co,
    r.avg_no2,
    r.avg_so2,
    r.avg_o3,
    r.nowcast_pm25,
    r.nowcast_pm10,
    r.aqi_hour,
    r.dominant_pollutant,
    r.aqi_category,
    r.aqi_color,
    r.aqi_delta_1h,
    r.aqi_ma_3h,
    r.aqi_trend,
    r.avg_temperature,
    r.avg_humidity,
    r.avg_wind_speed,
    r.completeness_flag,
    r.aqi_status
FROM ranked r
LEFT JOIN district_coords c
    ON r.district_key = c.district_key
WHERE r.rn = 1
""".strip()

    # 3. Chuỗi thời gian AQI giờ & thời tiết đối chiếu
    views["v_hourly_aqi_trend"] = f"""
CREATE OR REPLACE VIEW {s}.v_hourly_aqi_trend AS
SELECT
    f.hour_key,
    f.date_key,
    f.time_key,
    f.event_date,
    f.hour_label_local,
    f.station_key,
    f.station_id,
    st.station_name,
    f.district_key,
    di.district_code,
    di.district_name,
    CAST(f.window_start AS TIMESTAMP WITH TIME ZONE) AS window_start,
    CAST(f.window_end AS TIMESTAMP WITH TIME ZONE) AS time_utc,
    f.expected_count,
    f.sample_count,
    f.avg_pm25,
    f.avg_pm10,
    f.avg_co,
    f.avg_no2,
    f.avg_so2,
    f.avg_o3,
    f.nowcast_pm25,
    f.nowcast_pm10,
    f.aqi_pm25,
    f.aqi_pm10,
    f.aqi_co,
    f.aqi_no2,
    f.aqi_so2,
    f.aqi_o3,
    f.aqi_hour,
    f.dominant_pollutant,
    f.aqi_category,
    f.aqi_color,
    f.aqi_delta_1h,
    f.aqi_ma_3h,
    f.aqi_trend,
    f.avg_temperature,
    f.max_temperature,
    f.min_temperature,
    f.avg_humidity,
    f.avg_pressure,
    f.avg_wind_speed,
    f.max_wind_speed,
    f.avg_wind_dir,
    f.total_rainfall,
    f.completeness_flag,
    f.aqi_status
FROM {d}.curated.fact_aq_hourly f
JOIN {d}.ref.dim_station st
    ON f.station_key = st.station_key AND st.is_current = TRUE
JOIN {d}.ref.dim_district di
    ON f.district_key = di.district_key
""".strip()

    # 4. Chuỗi thời gian AQI ngày
    views["v_daily_aqi_trend"] = f"""
CREATE OR REPLACE VIEW {s}.v_daily_aqi_trend AS
SELECT
    f.date_key,
    f.event_date,
    with_timezone(CAST(f.event_date AS TIMESTAMP), 'Asia/Ho_Chi_Minh') AS time_utc,
    dd.day_name,
    dd.season,
    dd.is_weekend,
    f.station_key,
    f.station_id,
    st.station_name,
    f.district_key,
    di.district_code,
    di.district_name,
    f.valid_hours_total,
    f.valid_hours_o3_8h,
    f.pm25_24h_avg,
    f.pm10_24h_avg,
    f.co_1h_max,
    f.so2_1h_max,
    f.no2_1h_max,
    f.o3_1h_max,
    f.o3_8h_max,
    f.aqi_pm25,
    f.aqi_pm10,
    f.aqi_co,
    f.aqi_so2,
    f.aqi_no2,
    f.aqi_o3_1h,
    f.aqi_o3_8h,
    f.aqi_o3,
    f.aqi_day,
    f.dominant_pollutant,
    f.aqi_category,
    f.aqi_color,
    f.aqi_delta_1d,
    f.aqi_ma_7d,
    f.aqi_trend,
    f.avg_temperature,
    f.avg_humidity,
    f.avg_wind_speed,
    f.total_rainfall,
    f.completeness_flag,
    f.aqi_status
FROM {d}.curated.fact_aq_daily f
JOIN {d}.ref.dim_station st
    ON f.station_key = st.station_key AND st.is_current = TRUE
JOIN {d}.ref.dim_district di
    ON f.district_key = di.district_key
LEFT JOIN {d}.ref.dim_date dd
    ON f.date_key = dd.date_key
""".strip()

    # 5. So sánh và xếp hạng các trạm theo VN_AQI giờ mới nhất & trung bình 24h gần nhất
    views["v_station_ranking"] = f"""
CREATE OR REPLACE VIEW {s}.v_station_ranking AS
WITH max_ws AS (
    SELECT MAX(window_end) AS global_max_end
    FROM {d}.curated.fact_aq_hourly
),
avg_24h AS (
    SELECT
        f.station_key,
        ROUND(AVG(CAST(f.aqi_hour AS DOUBLE)), 2) AS avg_aqi_24h,
        MAX(f.aqi_hour) AS max_aqi_24h,
        COUNT(f.aqi_hour) AS valid_hours_24h
    FROM {d}.curated.fact_aq_hourly f
    CROSS JOIN max_ws m
    WHERE f.window_end >= m.global_max_end - INTERVAL '24' HOUR
    GROUP BY f.station_key
)
SELECT
    DENSE_RANK() OVER (ORDER BY l.aqi_hour DESC NULLS LAST, l.station_id ASC) AS aqi_rank,
    l.station_id,
    l.station_name,
    l.district_name,
    l.time_utc,
    l.hour_label_local,
    l.aqi_hour,
    l.aqi_category,
    l.aqi_color,
    l.dominant_pollutant,
    l.aqi_delta_1h,
    l.aqi_trend,
    l.nowcast_pm25,
    l.nowcast_pm10,
    l.avg_pm25,
    l.avg_pm10,
    l.avg_temperature,
    l.avg_humidity,
    l.sample_count,
    l.expected_count,
    l.completeness_flag,
    a.avg_aqi_24h,
    a.max_aqi_24h,
    a.valid_hours_24h
FROM {s}.v_station_latest_aqi l
LEFT JOIN avg_24h a
    ON l.station_key = a.station_key
""".strip()

    # 6. Tổng hợp chất lượng dữ liệu theo mã quy tắc Q1-Q8 & gói đến muộn
    dq_parts: List[str] = [
        f"""
        SELECT
            rule_code,
            'cleansed.telemetry' AS source_table,
            COUNT(*) AS violation_count
        FROM {d}.cleansed.telemetry
        CROSS JOIN UNNEST(rules_failed) AS t(rule_code)
        GROUP BY rule_code
        """.strip()
    ]
    if "quarantine.telemetry_rejected" in reg:
        dq_parts.append(
            f"""
            SELECT
                SUBSTRING(rule_code, 1, 2) AS rule_code,
                'quarantine.telemetry_rejected' AS source_table,
                COUNT(*) AS violation_count
            FROM {d}.quarantine.telemetry_rejected
            GROUP BY SUBSTRING(rule_code, 1, 2)
            """.strip()
        )
    if "quarantine.telemetry_late" in reg:
        dq_parts.append(
            f"""
            SELECT
                'LATE_WATERMARK' AS rule_code,
                'quarantine.telemetry_late' AS source_table,
                COUNT(*) AS violation_count
            FROM {d}.quarantine.telemetry_late
            """.strip()
        )
    dq_union = "\n        UNION ALL\n        ".join(dq_parts)
    views["v_data_quality_summary"] = f"""
CREATE OR REPLACE VIEW {s}.v_data_quality_summary AS
WITH rule_agg AS (
    {dq_union}
),
cleansed_totals AS (
    SELECT
        COUNT(*) AS total_cleansed,
        SUM(CASE WHEN quality_flag = 'OK' THEN 1 ELSE 0 END) AS ok_rows,
        SUM(CASE WHEN quality_flag = 'INVALID_PARTIAL' THEN 1 ELSE 0 END) AS invalid_partial_rows,
        SUM(CASE WHEN quality_flag = 'SUSPECT' THEN 1 ELSE 0 END) AS suspect_rows
    FROM {d}.cleansed.telemetry
)
SELECT
    r.rule_code,
    r.source_table,
    r.violation_count,
    c.total_cleansed,
    c.ok_rows,
    c.invalid_partial_rows,
    c.suspect_rows
FROM rule_agg r
CROSS JOIN cleansed_totals c
""".strip()

    # 7. Tình trạng vận hành pipeline theo từng trạm (freshness & latency)
    offline_min = int(cfg.station_offline_minutes)
    views["v_pipeline_health"] = f"""
CREATE OR REPLACE VIEW {s}.v_pipeline_health AS
WITH silver_stats AS (
    SELECT
        station_id,
        COUNT(*) AS total_cleansed_rows,
        MAX(CAST(event_time AS TIMESTAMP WITH TIME ZONE)) AS last_event_time,
        MAX(CAST(ingest_time AS TIMESTAMP WITH TIME ZONE)) AS last_ingest_time,
        MAX(CAST(processed_time AS TIMESTAMP WITH TIME ZONE)) AS last_processed_time,
        ROUND(AVG(CAST(to_unixtime(CAST(ingest_time AS TIMESTAMP WITH TIME ZONE)) - to_unixtime(CAST(event_time AS TIMESTAMP WITH TIME ZONE)) AS DOUBLE)), 2) AS avg_ingest_latency_s
    FROM {d}.cleansed.telemetry
    GROUP BY station_id
),
hourly_stats AS (
    SELECT
        station_id,
        MAX(CAST(window_end AS TIMESTAMP WITH TIME ZONE)) AS latest_hourly_window_end,
        MAX(CAST(computed_at AS TIMESTAMP WITH TIME ZONE)) AS latest_hourly_computed_at
    FROM {d}.curated.fact_aq_hourly
    GROUP BY station_id
)
SELECT
    st.station_id,
    st.station_name,
    di.district_name,
    s.total_cleansed_rows,
    s.last_event_time,
    s.last_ingest_time,
    s.last_processed_time,
    ROUND(CAST(to_unixtime(CURRENT_TIMESTAMP) - to_unixtime(s.last_event_time) AS DOUBLE) / 60.0, 2) AS minutes_since_last_event,
    ROUND(CAST(to_unixtime(CURRENT_TIMESTAMP) - to_unixtime(s.last_ingest_time) AS DOUBLE) / 60.0, 2) AS minutes_since_last_ingest,
    s.avg_ingest_latency_s,
    h.latest_hourly_window_end,
    h.latest_hourly_computed_at,
    ROUND(CAST(to_unixtime(h.latest_hourly_computed_at) - to_unixtime(h.latest_hourly_window_end) AS DOUBLE) / 60.0, 2) AS hourly_e2e_latency_min,
    CASE
        WHEN s.last_ingest_time IS NULL THEN 'OFFLINE'
        WHEN (to_unixtime(CURRENT_TIMESTAMP) - to_unixtime(s.last_ingest_time)) > {offline_min * 60} THEN 'OFFLINE'
        ELSE 'ONLINE'
    END AS station_status
FROM {d}.ref.dim_station st
JOIN {d}.ref.dim_district di
    ON st.district_key = di.district_key
LEFT JOIN silver_stats s
    ON st.station_id = s.station_id
LEFT JOIN hourly_stats h
    ON st.station_id = h.station_id
WHERE st.is_current = TRUE
""".strip()

    # 8. Lịch sử chạy gần nhất của các pipeline batch (ops.pipeline_run_log)
    views["v_ops_run_summary"] = f"""
CREATE OR REPLACE VIEW {s}.v_ops_run_summary AS
SELECT
    run_id,
    pipeline_name,
    status,
    rows_in,
    rows_out,
    rows_rejected,
    duration_ms,
    CAST(started_at AS TIMESTAMP WITH TIME ZONE) AS started_at,
    CAST(finished_at AS TIMESTAMP WITH TIME ZONE) AS finished_at,
    code_version,
    aqi_version,
    message,
    run_date
FROM {d}.ops.pipeline_run_log
""".strip()

    # 9. Kết quả kiểm tra chất lượng dữ liệu mới nhất theo từng (suite_name, rule_id)
    if "ops.dq_results" in reg:
        views["v_dq_results_latest"] = f"""
CREATE OR REPLACE VIEW {s}.v_dq_results_latest AS
WITH ranked AS (
    SELECT
        dq_run_id,
        suite_name,
        zone,
        table_name,
        rule_id,
        rule_name,
        expectation_type,
        severity,
        passed,
        observed_value,
        threshold_desc,
        failed_count,
        total_count,
        details_json,
        CAST(evaluated_at AS TIMESTAMP WITH TIME ZONE) AS evaluated_at,
        run_date,
        ROW_NUMBER() OVER (
            PARTITION BY suite_name, rule_id
            ORDER BY evaluated_at DESC
        ) AS rn
    FROM {d}.ops.dq_results
)
SELECT
    dq_run_id,
    suite_name,
    zone,
    table_name,
    rule_id,
    rule_name,
    expectation_type,
    severity,
    passed,
    observed_value,
    threshold_desc,
    failed_count,
    total_count,
    details_json,
    evaluated_at,
    run_date
FROM ranked
WHERE rn = 1
""".strip()
    else:
        views["v_dq_results_latest"] = f"""
CREATE OR REPLACE VIEW {s}.v_dq_results_latest AS
SELECT
    CAST(NULL AS VARCHAR) AS dq_run_id,
    CAST(NULL AS VARCHAR) AS suite_name,
    CAST(NULL AS VARCHAR) AS zone,
    CAST(NULL AS VARCHAR) AS table_name,
    CAST(NULL AS VARCHAR) AS rule_id,
    CAST(NULL AS VARCHAR) AS rule_name,
    CAST(NULL AS VARCHAR) AS expectation_type,
    CAST(NULL AS VARCHAR) AS severity,
    CAST(NULL AS BOOLEAN) AS passed,
    CAST(NULL AS VARCHAR) AS observed_value,
    CAST(NULL AS VARCHAR) AS threshold_desc,
    CAST(NULL AS BIGINT) AS failed_count,
    CAST(NULL AS BIGINT) AS total_count,
    CAST(NULL AS VARCHAR) AS details_json,
    CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS evaluated_at,
    CAST(NULL AS DATE) AS run_date
WHERE 1 = 0
""".strip()

    # 10. Chỉ số giám sát pipeline & lưu trữ bảng Delta mới nhất
    if "ops.pipeline_metrics" in reg:
        views["v_pipeline_metrics_latest"] = f"""
CREATE OR REPLACE VIEW {s}.v_pipeline_metrics_latest AS
WITH ranked AS (
    SELECT
        snapshot_id,
        metric_group,
        entity_name,
        metric_name,
        metric_value,
        unit,
        status,
        details_json,
        CAST(collected_at AS TIMESTAMP WITH TIME ZONE) AS collected_at,
        metric_date,
        ROW_NUMBER() OVER (
            PARTITION BY metric_group, entity_name, metric_name
            ORDER BY collected_at DESC
        ) AS rn
    FROM {d}.ops.pipeline_metrics
)
SELECT
    snapshot_id,
    metric_group,
    entity_name,
    metric_name,
    metric_value,
    unit,
    status,
    details_json,
    collected_at,
    metric_date
FROM ranked
WHERE rn = 1
""".strip()
    else:
        views["v_pipeline_metrics_latest"] = f"""
CREATE OR REPLACE VIEW {s}.v_pipeline_metrics_latest AS
SELECT
    CAST(NULL AS VARCHAR) AS snapshot_id,
    CAST(NULL AS VARCHAR) AS metric_group,
    CAST(NULL AS VARCHAR) AS entity_name,
    CAST(NULL AS VARCHAR) AS metric_name,
    CAST(NULL AS DOUBLE) AS metric_value,
    CAST(NULL AS VARCHAR) AS unit,
    CAST(NULL AS VARCHAR) AS status,
    CAST(NULL AS VARCHAR) AS details_json,
    CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS collected_at,
    CAST(NULL AS DATE) AS metric_date
WHERE 1 = 0
""".strip()

    return views
