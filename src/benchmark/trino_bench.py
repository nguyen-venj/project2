"""Benchmark hiệu năng truy vấn SQL trên Trino cho các bảng thực nghiệm Tuần 12 - 13."""
from __future__ import annotations

from typing import Dict, List, Optional

from serving.trino_client import TrinoClient, TrinoQueryError

from .common import compute_percentiles
from .config import BenchmarkConfig


def _s3_uri(bucket: str, rel_path: str) -> str:
    return f"s3://{bucket}/{rel_path.lstrip('/')}"


def _reregister_table(client: TrinoClient, catalog: str, schema: str, table: str, s3_loc: str) -> None:
    try:
        client.execute(
            f"CALL {catalog}.system.unregister_table(schema_name => '{schema}', table_name => '{table}')"
        )
    except TrinoQueryError:
        pass
    client.execute(
        f"CALL {catalog}.system.register_table("
        f"schema_name => '{schema}', "
        f"table_name => '{table}', "
        f"table_location => '{s3_loc}')"
    )


def _time_query(client: TrinoClient, sql: str, warmup: int, runs: int) -> dict:
    for _ in range(max(0, warmup)):
        client.execute(sql)
    latencies: List[float] = []
    last_rows = []
    for _ in range(max(1, runs)):
        res = client.execute(sql)
        latencies.append(float(res.elapsed_ms))
        last_rows = res.rows
    stats = compute_percentiles(latencies)
    return {
        "median_ms": stats["p50"],
        "mean_ms": stats["mean"],
        "p95_ms": stats["p95"],
        "min_ms": stats["min"],
        "max_ms": stats["max"],
        "runs_ms": [round(x, 2) for x in latencies],
        "result_rows": len(last_rows),
        "sample": last_rows[:5],
    }


def benchmark_trino_all(
    cfg: BenchmarkConfig,
    scalability_report: Optional[dict] = None,
    compaction_report: Optional[dict] = None,
    schema_report: Optional[dict] = None,
) -> dict:
    """Đăng ký các bảng thực nghiệm vào schema delta.bench và đo thời gian truy vấn Trino."""
    t_cfg = cfg.trino
    client = TrinoClient(t_cfg.trino_url, user=t_cfg.user, timeout_s=120.0)
    info = client.wait_until_ready(timeout_s=120.0)
    cat = t_cfg.delta_catalog
    sch = t_cfg.bench_schema
    bucket = t_cfg.s3_bucket
    warmup = t_cfg.warmup_runs
    runs = t_cfg.timed_runs

    client.execute(f"CREATE SCHEMA IF NOT EXISTS {cat}.{sch}")

    out: Dict[str, dict] = {
        "trino_version": info.get("nodeVersion", {}).get("version"),
        "warmup_runs": warmup,
        "timed_runs": runs,
    }

    # 1. Scalability (Volume 1h tables)
    if scalability_report and scalability_report.get("volume"):
        vol_queries: Dict[str, dict] = {}
        for code, sc_res in scalability_report["volume"].items():
            tbls = sc_res.get("tables") or {}
            c_lower = code.lower()
            reg_map = {}
            for key, rel in tbls.items():
                tname = f"vol_{c_lower}_{key}"
                _reregister_table(client, cat, sch, tname, _s3_uri(bucket, rel))
                reg_map[key] = f"{cat}.{sch}.{tname}"

            vol_queries[code] = {
                "Q_A_silver_full_groupby": _time_query(
                    client,
                    f"SELECT station_id, COUNT(*) AS n, ROUND(AVG(pm25), 2) AS avg_pm25 "
                    f"FROM {reg_map['cleansed']} GROUP BY station_id",
                    warmup,
                    runs,
                ),
                "Q_B_silver_single_station": _time_query(
                    client,
                    f"SELECT COUNT(*) AS n, ROUND(AVG(pm25), 2) AS avg_pm25, MAX(pm10) AS max_pm10 "
                    f"FROM {reg_map['cleansed']} "
                    f"WHERE event_date = DATE '2026-12-10' AND station_id = 'ST01'",
                    warmup,
                    runs,
                ),
                "Q_C_gold_hourly_read": _time_query(
                    client,
                    f"SELECT station_id, aqi_hour, dominant_pollutant "
                    f"FROM {reg_map['fact_hourly']} ORDER BY aqi_hour DESC",
                    warmup,
                    runs,
                ),
                "Q_D_raw_json_parse": _time_query(
                    client,
                    f"SELECT json_extract_scalar(payload_raw, '$.station_id') AS station_id, "
                    f"COUNT(*) AS n, "
                    f"ROUND(AVG(CAST(json_extract_scalar(payload_raw, '$.pm25') AS DOUBLE)), 2) AS avg_pm25 "
                    f"FROM {reg_map['raw']} GROUP BY 1",
                    warmup,
                    runs,
                ),
            }
        out["scalability_queries"] = vol_queries

    # 2. Compaction & Partitioning
    if compaction_report:
        comp_queries: Dict[str, dict] = {}
        for scale_name in ("s2", "s0"):
            sc_data = compaction_report.get(scale_name)
            if not sc_data:
                continue
            tbls = sc_data.get("tables") or {}
            comp_queries[scale_name] = {}
            in_list = (
                "('ST01','ST02','ST03','ST04','ST05','ST06','ST07','ST08','ST09','ST10')"
                if scale_name == "s2"
                else "('ST01','ST02')"
            )
            for variant, rel in tbls.items():
                tname = f"comp_{scale_name}_{variant}"
                fq = f"{cat}.{sch}.{tname}"
                _reregister_table(client, cat, sch, tname, _s3_uri(bucket, rel))
                comp_queries[scale_name][variant] = {
                    "Q1_full_scan": _time_query(
                        client,
                        f"SELECT station_id, COUNT(*) AS n, ROUND(AVG(pm25), 2) AS avg_pm25 FROM {fq} GROUP BY station_id",
                        warmup,
                        runs,
                    ),
                    "Q2_single_station": _time_query(
                        client,
                        f"SELECT COUNT(*) AS n, ROUND(AVG(pm25), 2) AS avg_pm25 FROM {fq} "
                        f"WHERE event_date = DATE '2026-12-10' AND station_id = 'ST01'",
                        warmup,
                        runs,
                    ),
                    "Q3_subset_stations": _time_query(
                        client,
                        f"SELECT station_id, COUNT(*) AS n, ROUND(AVG(pm25), 2) AS avg_pm25 FROM {fq} "
                        f"WHERE event_date = DATE '2026-12-10' AND station_id IN {in_list} GROUP BY station_id",
                        warmup,
                        runs,
                    ),
                    "Q4_time_range": _time_query(
                        client,
                        f"SELECT COUNT(*) AS n, MAX(pm25) AS max_pm25 FROM {fq} "
                        f"WHERE event_date = DATE '2026-12-10' "
                        f"AND event_time >= TIMESTAMP '2026-12-10 01:02:00 UTC' "
                        f"AND event_time < TIMESTAMP '2026-12-10 01:05:00 UTC'",
                        warmup,
                        runs,
                    ),
                }
        out["compaction_queries"] = comp_queries

    # 3. Schema Evolution
    if schema_report and schema_report.get("tables"):
        tbls = schema_report["tables"]
        raw_t = f"{cat}.{sch}.schema_evo_raw"
        cln_t = f"{cat}.{sch}.schema_evo_cleansed"
        _reregister_table(client, cat, sch, "schema_evo_raw", _s3_uri(bucket, tbls["raw"]))
        _reregister_table(client, cat, sch, "schema_evo_cleansed", _s3_uri(bucket, tbls["cleansed"]))

        desc_res = client.execute(f"DESCRIBE {cln_t}")
        described_cols = [str(r[0]) for r in desc_res.rows if r]
        agg_bench = _time_query(
            client,
            f"SELECT schema_ver, COUNT(*) AS total_rows, COUNT(pm1) AS pm1_rows, "
            f"ROUND(AVG(pm1), 2) AS avg_pm1, COUNT(voc) AS voc_rows, ROUND(AVG(voc), 2) AS avg_voc "
            f"FROM {cln_t} GROUP BY schema_ver ORDER BY schema_ver",
            warmup,
            runs,
        )
        out["schema_evolution_queries"] = {
            "cleansed_columns": described_cols,
            "cleansed_column_count": len(described_cols),
            "cross_version_aggregation": agg_bench,
        }

    return out
