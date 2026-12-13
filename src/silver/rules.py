"""Các quy tắc chất lượng Q1-Q8, chuẩn hóa và khử trùng lặp cho tầng Silver (Cleansed & Quarantine)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from functools import reduce
from operator import or_
from typing import Iterable, Optional, Sequence, Tuple

from .config import SilverConfig

POLLUTANT_COLUMNS = ("pm25", "pm10", "co", "no2", "so2", "o3")
WEATHER_COLUMNS = ("temperature", "humidity", "pressure", "wind_speed", "wind_dir", "rainfall")
MEASUREMENT_COLUMNS = POLLUTANT_COLUMNS + WEATHER_COLUMNS

VALID_QUALITY_FLAGS = ("OK", "SUSPECT", "INVALID_PARTIAL")

CLEANSED_COLUMNS = (
    "packet_id",
    "station_id",
    "seq_no",
    "schema_ver",
    "event_time",
    "event_date",
    "ingest_time",
    *MEASUREMENT_COLUMNS,
    "quality_flag",
    "rules_failed",
    "source_stream",
    "source_partition",
    "source_offset",
    "processed_time",
)

REJECTED_COLUMNS = (
    "source_stream",
    "source_partition",
    "source_offset",
    "source_key",
    "ingest_time",
    "payload_raw",
    "rule_code",
    "reason",
    "detected_time",
    "detected_date",
)

LATE_COLUMNS = (
    "packet_id",
    "station_id",
    "seq_no",
    "schema_ver",
    "event_time",
    "ingest_time",
    "payload_raw",
    "source_stream",
    "source_partition",
    "source_offset",
    "watermark_at_detection",
    "lateness_seconds",
    "detected_time",
    "detected_date",
)


def get_payload_schema(extra_columns: Sequence[str] = ()):
    """Schema tường minh của gói tin JSON nguồn (giữ event_time dạng string để parse an toàn)."""
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    fields = [
        StructField("packet_id", StringType(), True),
        StructField("station_id", StringType(), True),
        StructField("seq_no", LongType(), True),
        StructField("schema_ver", StringType(), True),
        StructField("event_time", StringType(), True),
    ]
    for col_name in MEASUREMENT_COLUMNS:
        fields.append(StructField(col_name, DoubleType(), True))
    seen = set(MEASUREMENT_COLUMNS) | {"packet_id", "station_id", "seq_no", "schema_ver", "event_time"}
    for col_name in extra_columns:
        c = str(col_name).strip()
        if c and c not in seen:
            fields.append(StructField(c, DoubleType(), True))
            seen.add(c)
    return StructType(fields)


def detect_unknown_json_fields(batch_df, extra_columns: Sequence[str] = ()) -> list[str]:
    """Phát hiện các trường JSON lạ chưa được khai báo trong schema Silver."""
    from pyspark.sql import functions as F

    known = {
        "packet_id",
        "station_id",
        "seq_no",
        "schema_ver",
        "event_time",
        *MEASUREMENT_COLUMNS,
        *(str(c).strip() for c in extra_columns if str(c).strip()),
    }
    keys_df = (
        batch_df.select(F.from_json(F.col("payload_raw"), "map<string, string>").alias("_m"))
        .filter(F.col("_m").isNotNull())
        .select(F.explode(F.map_keys(F.col("_m"))).alias("_k"))
        .distinct()
    )
    found = [str(r["_k"]) for r in keys_df.collect() if r["_k"] is not None]
    return sorted(k for k in found if k not in known)


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _filter_empty_array_strings(arr_col):
    from pyspark.sql import functions as F

    return F.filter(arr_col, lambda x: x.isNotNull()).cast("array<string>")


def split_and_clean_batch(
    batch_df,
    valid_station_ids: Iterable[str],
    cfg: SilverConfig,
    current_watermark: Optional[datetime] = None,
) -> Tuple[object, object, object, Optional[datetime]]:
    """Phân tách một lô Bronze thành (cleansed_df, rejected_df, late_df, new_watermark).

    - Q1 (PARSE_ERROR), Q2 (MISSING_KEY), Q3 (UNKNOWN_STATION) -> rejected_df
    - Bản ghi có event_time < current_watermark -> late_df (vượt watermark)
    - Bản ghi hợp lệ còn lại: áp dụng Q6, Q5, Q4, khử trùng theo (station_id, event_time)
      -> cleansed_df
    - Cập nhật watermark chỉ dựa trên bản ghi không vi phạm Q4 (tránh lệch đồng hồ dương kéo watermark).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    station_list = sorted({str(s) for s in valid_station_ids if s})
    extra_cols = tuple(
        dict.fromkeys(
            str(c).strip()
            for c in getattr(cfg, "extra_measurement_columns", ())
            if c and str(c).strip() and str(c).strip() not in MEASUREMENT_COLUMNS
        )
    )
    all_meas_cols = MEASUREMENT_COLUMNS + extra_cols
    schema = get_payload_schema(extra_cols)
    wm_utc = _as_utc(current_watermark)

    raw_trimmed = F.trim(F.col("payload_raw"))
    parsed_df = batch_df.withColumn("parsed", F.from_json(F.col("payload_raw"), schema))

    # Spark 4.0 bật ANSI mặc định: dùng try_to_timestamp để chuỗi sai trả NULL thay vì ném exception
    parsed_df = (
        parsed_df.withColumn("_raw_pid", F.trim(F.col("parsed.packet_id")))
        .withColumn("_raw_sid", F.trim(F.col("parsed.station_id")))
        .withColumn("_raw_et", F.trim(F.col("parsed.event_time")))
        .withColumn("event_time", F.expr("try_to_timestamp(parsed.event_time)"))
        .withColumn(
            "_is_json_obj",
            raw_trimmed.isNotNull()
            & raw_trimmed.startswith("{")
            & raw_trimmed.endswith("}")
            & F.col("parsed").isNotNull(),
        )
        .withColumn(
            "_missing_key",
            F.col("_raw_pid").isNull()
            | (F.col("_raw_pid") == "")
            | F.col("_raw_sid").isNull()
            | (F.col("_raw_sid") == "")
            | F.col("_raw_et").isNull()
            | (F.col("_raw_et") == ""),
        )
        .withColumn("_bad_ts", (~F.col("_missing_key")) & F.col("event_time").isNull())
        .withColumn("_q1_fail", (~F.col("_is_json_obj")) | F.col("_bad_ts"))
        .withColumn("_q2_fail", (~F.col("_q1_fail")) & F.col("_missing_key"))
        .withColumn(
            "_q3_fail",
            (~F.col("_q1_fail"))
            & (~F.col("_q2_fail"))
            & (~F.col("_raw_sid").isin(station_list) if station_list else F.lit(True)),
        )
    )

    rejected_df = (
        parsed_df.filter(F.col("_q1_fail") | F.col("_q2_fail") | F.col("_q3_fail"))
        .withColumn(
            "rule_code",
            F.when(F.col("_q1_fail"), F.lit("Q1"))
            .when(F.col("_q2_fail"), F.lit("Q2"))
            .otherwise(F.lit("Q3")),
        )
        .withColumn(
            "reason",
            F.when(F.col("_q1_fail"), F.lit("PARSE_ERROR"))
            .when(F.col("_q2_fail"), F.lit("MISSING_KEY"))
            .otherwise(F.lit("UNKNOWN_STATION")),
        )
        .withColumn("detected_time", F.current_timestamp())
        .withColumn("detected_date", F.to_date(F.col("detected_time")))
        .select(*REJECTED_COLUMNS)
    )

    passed_df = parsed_df.filter(~(F.col("_q1_fail") | F.col("_q2_fail") | F.col("_q3_fail")))

    # Khai triển các cột đã phân tích (dùng withColumns để tránh lồng nhiều Project)
    passed_df = passed_df.withColumns(
        {
            "packet_id": F.col("_raw_pid"),
            "station_id": F.col("_raw_sid"),
            "seq_no": F.col("parsed.seq_no"),
            "schema_ver": F.coalesce(F.col("parsed.schema_ver"), F.lit("1.0")),
            **{col_name: F.col(f"parsed.{col_name}") for col_name in all_meas_cols},
        }
    )

    # Tách gói đến muộn vượt watermark
    if wm_utc is not None:
        wm_lit = F.lit(wm_utc).cast("timestamp")
        late_cond = F.col("event_time") < wm_lit
        # Ghi chú: lateness_seconds là độ trễ so với max_event_time ước tính tại thời điểm phát hiện
        # (current_watermark + watermark_delay_s - event_time), luôn > watermark_delay_s.
        late_df = (
            passed_df.filter(late_cond)
            .withColumn("watermark_at_detection", wm_lit)
            .withColumn(
                "lateness_seconds",
                F.unix_timestamp(wm_lit)
                + F.lit(int(cfg.watermark_delay_s))
                - F.unix_timestamp(F.col("event_time")),
            )
            .withColumn("detected_time", F.current_timestamp())
            .withColumn("detected_date", F.to_date(F.col("detected_time")))
            .select(*LATE_COLUMNS)
        )
        in_wm_df = passed_df.filter(~late_cond)
    else:
        late_df = (
            passed_df.limit(0)
            .withColumn("watermark_at_detection", F.lit(None).cast("timestamp"))
            .withColumn("lateness_seconds", F.lit(None).cast("bigint"))
            .withColumn("detected_time", F.current_timestamp())
            .withColumn("detected_date", F.to_date(F.col("detected_time")))
            .select(*LATE_COLUMNS)
        )
        in_wm_df = passed_df

    # Q6: có ít nhất 1 trường đo gốc bị thiếu (NULL)
    q6_cond = reduce(or_, [F.col(c).isNull() for c in MEASUREMENT_COLUMNS])
    in_wm_df = in_wm_df.withColumn("_q6_fail", q6_cond)

    # Q5: đánh dấu vi phạm trước khi đặt về NULL (gộp projection phẳng tránh lồng Project)
    bounded_cols = [c for c in all_meas_cols if c in cfg.physical_bounds]
    if bounded_cols:
        in_wm_df = in_wm_df.withColumns(
            {
                f"_q5_out_{c}": F.col(c).isNotNull()
                & (
                    (F.col(c) < F.lit(float(cfg.physical_bounds[c][0])))
                    | (F.col(c) > F.lit(float(cfg.physical_bounds[c][1])))
                )
                for c in bounded_cols
            }
        )
        in_wm_df = in_wm_df.withColumns(
            {
                **{
                    c: F.when(F.col(f"_q5_out_{c}"), F.lit(None).cast("double")).otherwise(F.col(c))
                    for c in bounded_cols
                },
                "_q5_fail": reduce(or_, [F.col(f"_q5_out_{c}") for c in bounded_cols]),
            }
        )
    else:
        in_wm_df = in_wm_df.withColumn("_q5_fail", F.lit(False))

    # Q4: lệch đồng hồ giữa event_time và ingest_time vượt dung sai
    if cfg.clock_skew_enabled:
        q4_cond = (
            F.abs(F.unix_timestamp(F.col("event_time")) - F.unix_timestamp(F.col("ingest_time")))
            > F.lit(int(cfg.clock_skew_tolerance_s))
        )
    else:
        q4_cond = F.lit(False)
    in_wm_df = in_wm_df.withColumn("_q4_fail", q4_cond)

    rules_arr = _filter_empty_array_strings(
        F.array(
            F.when(F.col("_q4_fail"), F.lit("Q4")),
            F.when(F.col("_q5_fail"), F.lit("Q5")),
            F.when(F.col("_q6_fail"), F.lit("Q6")),
        )
    )
    in_wm_df = (
        in_wm_df.withColumn("rules_failed", rules_arr)
        .withColumn(
            "quality_flag",
            F.when(F.col("_q4_fail"), F.lit("SUSPECT"))
            .when(F.col("_q5_fail"), F.lit("INVALID_PARTIAL"))
            .otherwise(F.lit("OK")),
        )
        .withColumn("event_date", F.to_date(F.col("event_time")))
        .withColumn("processed_time", F.current_timestamp())
    )

    # Khử trùng lặp trong lô theo khóa nghiệp vụ (station_id, event_time), giữ bản ghi đến sớm nhất
    dedup_win = Window.partitionBy("station_id", "event_time").orderBy(
        F.col("ingest_time").asc(),
        F.col("source_partition").asc(),
        F.col("source_offset").asc(),
    )
    cleansed_df = (
        in_wm_df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .select(*(CLEANSED_COLUMNS + extra_cols))
    )

    # Cập nhật watermark chỉ từ bản ghi không vi phạm Q4 để tránh đồng hồ lệch dương kéo watermark
    wm_source_df = cleansed_df.filter(~F.array_contains(F.col("rules_failed"), "Q4"))
    max_et_row = wm_source_df.agg(F.max("event_time").alias("max_et")).collect()[0]
    max_et = _as_utc(max_et_row["max_et"])
    new_watermark = wm_utc
    if max_et is not None:
        cand_wm = max_et - timedelta(seconds=int(cfg.watermark_delay_s))
        if new_watermark is None or cand_wm > new_watermark:
            new_watermark = cand_wm

    return cleansed_df, rejected_df, late_df, new_watermark


def apply_batch_q7_q8(df, cfg: SilverConfig, keep_extra_cols: bool = False):
    """Áp dụng kiểm tra Q7 (spike) và Q8 (stuck) theo chuỗi thời gian mỗi trạm bằng Spark SQL Window.

    Chỉ dùng một phân vùng sắp xếp (station_id, _et_ms) và 2 pass phẳng (không cửa sổ lồng nhau)
    để tránh bùng nổ kế hoạch Catalyst và bộ nhớ. Với Q8, kết hợp số mẫu tối thiểu và khoảng thời gian
    tối thiểu (stuck_min_duration_s) để không báo giả ở tần suất cao S1/S2.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    min_n = max(2, int(cfg.stuck_min_consecutive))
    dur_s = int(cfg.stuck_min_duration_s)

    base_df = df.withColumn("_et_ms", F.unix_millis(F.col("event_time")))
    station_win = Window.partitionBy("station_id").orderBy(F.col("_et_ms").asc())

    if dur_s > 0:
        d_ms = dur_s * 1000
        span_min_ms = max(0, int(d_ms * 0.95))
        back_win = station_win.rangeBetween(-d_ms, 0)
        fwd_win = station_win.rangeBetween(0, d_ms)
    else:
        back_win = station_win.rowsBetween(-(min_n - 1), 0)
        fwd_win = station_win.rowsBetween(0, min_n - 1)

    spike_cols = [(c, float(d)) for c, d in cfg.spike_delta_thresholds.items() if c in MEASUREMENT_COLUMNS]
    stuck_cols = [c for c in cfg.stuck_columns if c in MEASUREMENT_COLUMNS]

    # Pass 1: tính sẵn 4 láng giềng (Q7) và cờ kết thúc chuỗi kẹt (Q8) trong một lần select
    pass1_exprs = []
    for col_name, _ in spike_cols:
        pass1_exprs.extend(
            [
                F.lag(col_name, 2).over(station_win).alias(f"_lag2_{col_name}"),
                F.lag(col_name, 1).over(station_win).alias(f"_lag1_{col_name}"),
                F.lead(col_name, 1).over(station_win).alias(f"_lead1_{col_name}"),
                F.lead(col_name, 2).over(station_win).alias(f"_lead2_{col_name}"),
            ]
        )
    for col_name in stuck_cols:
        if dur_s > 0:
            stuck_end_expr = F.when(
                (F.count("*").over(back_win) >= F.lit(min_n))
                & (F.count(F.col(col_name)).over(back_win) == F.count("*").over(back_win))
                & (F.min(F.col(col_name)).over(back_win) == F.max(F.col(col_name)).over(back_win))
                & ((F.col("_et_ms") - F.min(F.col("_et_ms")).over(back_win)) >= F.lit(span_min_ms)),
                F.lit(1),
            ).otherwise(F.lit(0))
        else:
            stuck_end_expr = F.when(
                (F.count(F.col(col_name)).over(back_win) == F.lit(min_n))
                & (F.min(F.col(col_name)).over(back_win) == F.max(F.col(col_name)).over(back_win)),
                F.lit(1),
            ).otherwise(F.lit(0))
        pass1_exprs.append(stuck_end_expr.alias(f"_stuck_end_{col_name}"))

    work_df = base_df.select("*", *pass1_exprs) if pass1_exprs else base_df

    # Pass 2: đánh giá Q7 (trung vị 4 láng giềng) và Q8 (lan truyền cờ kết thúc về phía trước fwd_win)
    q7_checks = []
    for col_name, delta in spike_cols:
        neighbors = F.array_sort(
            F.filter(
                F.array(
                    F.col(f"_lag2_{col_name}"),
                    F.col(f"_lag1_{col_name}"),
                    F.col(f"_lead1_{col_name}"),
                    F.col(f"_lead2_{col_name}"),
                ),
                lambda x: x.isNotNull(),
            )
        )
        n_sz = F.size(neighbors)
        mid_idx = F.greatest(F.floor((n_sz + F.lit(1)) / F.lit(2)).cast("int"), F.lit(1))
        med = F.when(n_sz > 0, F.element_at(neighbors, mid_idx))
        q7_checks.append(
            F.col(col_name).isNotNull()
            & med.isNotNull()
            & (F.abs(F.col(col_name) - med) > F.lit(delta))
        )

    q8_checks = [
        F.col(col_name).isNotNull() & (F.max(F.col(f"_stuck_end_{col_name}")).over(fwd_win) == F.lit(1))
        for col_name in stuck_cols
    ]

    q7_cond = reduce(or_, q7_checks) if q7_checks else F.lit(False)
    q8_cond = reduce(or_, q8_checks) if q8_checks else F.lit(False)
    work_df = work_df.select("*", q7_cond.alias("_q7_fail"), q8_cond.alias("_q8_fail"))

    # Giữ nguyên các quy tắc khác (Q4, Q5, Q6...), tính lại Q7/Q8 idempotent
    base_rules = F.filter(
        F.coalesce(F.col("rules_failed"), F.array().cast("array<string>")),
        lambda r: (r != F.lit("Q7")) & (r != F.lit("Q8")),
    )
    new_q7_q8 = _filter_empty_array_strings(
        F.array(
            F.when(F.col("_q7_fail"), F.lit("Q7")),
            F.when(F.col("_q8_fail"), F.lit("Q8")),
        )
    )
    merged_rules = F.array_distinct(F.concat(base_rules, new_q7_q8)).cast("array<string>")

    new_flag = (
        F.when(
            F.array_contains(merged_rules, "Q4")
            | F.array_contains(merged_rules, "Q7")
            | F.array_contains(merged_rules, "Q8"),
            F.lit("SUSPECT"),
        )
        .when(F.array_contains(merged_rules, "Q5"), F.lit("INVALID_PARTIAL"))
        .otherwise(F.lit("OK"))
    )

    extra_cols = [c for c in ("_old_flag", "_old_rules") if keep_extra_cols and c in work_df.columns]
    return work_df.withColumns({"rules_failed": merged_rules, "quality_flag": new_flag}).select(
        *CLEANSED_COLUMNS, *extra_cols
    )
