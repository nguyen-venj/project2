"""Sinh 6 biểu đồ PNG (300 DPI) và file bảng tổng hợp Markdown từ kết quả thực nghiệm Tuần 12 - 13."""
from __future__ import annotations

import json
import os
from typing import Dict, List

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def _setup_style() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.titlesize": 12,
            "axes.titleweight": "bold",
            "axes.labelsize": 10,
            "axes.grid": True,
            "grid.alpha": 0.28,
            "grid.linestyle": "--",
            "axes.spines.top": False,
            "axes.spines.right": False,
        }
    )


def _annotate_bars(ax, rects, fmt: str = "{:.1f}", fontsize: int = 8) -> None:
    for r in rects:
        h = r.get_height()
        if h is None:
            continue
        ax.annotate(
            fmt.format(h),
            xy=(r.get_x() + r.get_width() / 2.0, h),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=fontsize,
        )


def _fig1_throughput(scal: dict, out_dir: str) -> str:
    scenarios = ["S0", "S1", "S2"]
    labels = ["S0\n(5 trạm, 5s)", "S1\n(20 trạm, 1s)", "S2\n(50 trạm, 0,5s)"]
    vol = scal.get("volume") or {}
    stream = scal.get("streaming") or {}

    target = [float(vol[s]["target_rate_rps"]) for s in scenarios]
    live_ingest = [float(stream.get(s, {}).get("actual_ingest_rate_rps", 0.0)) for s in scenarios]
    bronze_batch = [float(vol[s]["throughput"]["bronze_rows_per_sec"]) for s in scenarios]
    silver_batch = [float(vol[s]["throughput"]["silver_rows_per_sec"]) for s in scenarios]

    x = np.arange(len(scenarios))
    w = 0.20

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8))
    r1 = ax1.bar(x - w / 2, target, w * 1.4, label="Tải mục tiêu (gói/s)", color="#64748b")
    r2 = ax1.bar(x + w / 2, live_ingest, w * 1.4, label="Streaming thực tế MQTT->Kafka (gói/s)", color="#2563eb")
    _annotate_bars(ax1, r1, "{:.1f}")
    _annotate_bars(ax1, r2, "{:.1f}")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Thông lượng (bản ghi/giây)")
    ax1.set_title("A. Thông lượng luồng thu nhận thời gian thực")
    ax1.legend(frameon=False, fontsize=8.5)

    r3 = ax2.bar(x - w * 0.75, bronze_batch, w * 1.3, label="Bronze P1 (bản ghi/s)", color="#d97706")
    r4 = ax2.bar(x + w * 0.75, silver_batch, w * 1.3, label="Silver P2 (bản ghi/s)", color="#059669")
    _annotate_bars(ax2, r3, "{:,.0f}")
    _annotate_bars(ax2, r4, "{:,.0f}")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Tốc độ xử lý Spark (bản ghi/giây)")
    ax2.set_title("B. Thông lượng xử lý khối lượng 1 giờ (availableNow)")
    ax2.legend(frameon=False, fontsize=8.5)

    fig.suptitle("Thông lượng hệ thống qua các kịch bản mở rộng S0, S1, S2", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = os.path.join(out_dir, "fig1_throughput_by_scenario.png")
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return path


def _fig2_latency(scal: dict, out_dir: str) -> str:
    scenarios = ["S0", "S1", "S2"]
    labels = ["S0 (1 rec/s)", "S1 (20 rec/s)", "S2 (100 rec/s)"]
    stream = scal.get("streaming") or {}

    p50_b = [float(stream[s]["latency"]["bronze_ingest_s"]["p50"] or 0.0) for s in scenarios]
    p95_b = [float(stream[s]["latency"]["bronze_ingest_s"]["p95"] or 0.0) for s in scenarios]
    p50_e2e = [float(stream[s]["latency"]["e2e_stream_s"]["p50"] or 0.0) for s in scenarios]
    p95_e2e = [float(stream[s]["latency"]["e2e_stream_s"]["p95"] or 0.0) for s in scenarios]
    p99_e2e = [float(stream[s]["latency"]["e2e_stream_s"]["p99"] or 0.0) for s in scenarios]

    x = np.arange(len(scenarios))
    w = 0.22

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8))
    b1 = ax1.bar(x - w / 2, p50_b, w * 1.2, label="Bronze p50 (s)", color="#f59e0b")
    b2 = ax1.bar(x + w / 2, p95_b, w * 1.2, label="Bronze p95 (s)", color="#b45309")
    _annotate_bars(ax1, b1, "{:.2f}")
    _annotate_bars(ax1, b2, "{:.2f}")
    ax1.axhline(30.0, color="#dc2626", linestyle="--", linewidth=1.3, label="Ngưỡng NFR2 Raw (30s)")
    ax1.set_ylim(0, 34)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Độ trễ (giây)")
    ax1.set_title("A. Độ trễ thu nhận tầng Bronze (event_time -> ingest_time)")
    ax1.legend(loc="center right", frameon=False, fontsize=8.5)

    e1 = ax2.bar(x - w, p50_e2e, w, label="E2E p50 (s)", color="#38bdf8")
    e2 = ax2.bar(x, p95_e2e, w, label="E2E p95 (s)", color="#0284c7")
    e3 = ax2.bar(x + w, p99_e2e, w, label="E2E p99 (s)", color="#1e3a8a")
    _annotate_bars(ax2, e1, "{:.2f}")
    _annotate_bars(ax2, e2, "{:.2f}")
    _annotate_bars(ax2, e3, "{:.2f}")
    ax2.axhline(60.0, color="#dc2626", linestyle="--", linewidth=1.3, label="Ngân sách Raw+Silver (60s)")
    ax2.set_ylim(0, 74)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Độ trễ đầu-cuối (giây)")
    ax2.set_title("B. Độ trễ đầu-cuối Streaming (event_time -> Cleansed)")
    ax2.legend(loc="upper left", ncol=2, frameon=False, fontsize=8.5)

    fig.suptitle("Phân vị độ trễ luồng thời gian thực ở các mức tải S0, S1, S2", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = os.path.join(out_dir, "fig2_latency_percentiles.png")
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return path


def _fig3_storage(scal: dict, out_dir: str) -> str:
    scenarios = ["S0", "S1", "S2"]
    labels = ["S0\n(3.600 gói/h)", "S1\n(72.000 gói/h)", "S2\n(360.000 gói/h)"]
    vol = scal.get("volume") or {}

    raw_mb = [float(vol[s]["storage"]["raw_json"]["mb_1h"]) for s in scenarios]
    bz_mb = [float(vol[s]["storage"]["bronze"]["extrapolated"]["mb_1h"]) for s in scenarios]
    sv_mb = [float(vol[s]["storage"]["silver"]["extrapolated"]["mb_1h"]) for s in scenarios]

    gb_30d_json = [float(vol[s]["storage"]["raw_json"]["gb_30d"]) for s in scenarios]
    gb_30d_lh = [float(vol[s]["storage"]["total_lakehouse"]["gb_30d"]) for s in scenarios]

    x = np.arange(len(scenarios))
    w = 0.25

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8))
    r1 = ax1.bar(x - w, raw_mb, w, label="JSON thô chưa nén", color="#94a3b8")
    r2 = ax1.bar(x, bz_mb, w, label="Delta Bronze (Parquet)", color="#d97706")
    r3 = ax1.bar(x + w, sv_mb, w, label="Delta Silver (Parquet)", color="#059669")
    _annotate_bars(ax1, r1, "{:.2f}")
    _annotate_bars(ax1, r2, "{:.2f}")
    _annotate_bars(ax1, r3, "{:.2f}")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Dung lượng 1 giờ (MB)")
    ax1.set_title("A. Dung lượng thực đo 1 giờ theo tầng")
    ax1.legend(frameon=False, fontsize=8.5)

    r4 = ax2.bar(x - 0.17, gb_30d_json, 0.34, label="JSON thô 30 ngày (GB)", color="#64748b")
    r5 = ax2.bar(x + 0.17, gb_30d_lh, 0.34, label="Tổng Lakehouse 30 ngày (GB)", color="#0ea5e9")
    _annotate_bars(ax2, r4, "{:.2f}")
    _annotate_bars(ax2, r5, "{:.2f}")
    ax2.set_xticks(x)
    ax2.set_xticklabels(["S0", "S1", "S2"])
    ax2.set_ylabel("Dung lượng ngoại suy 30 ngày (GB)")
    ax2.set_title("B. Ngoại suy lưu trữ 30 ngày (JSON thô vs Lakehouse)")
    ax2.legend(frameon=False, fontsize=8.5)

    fig.suptitle("Hiệu quả nén Delta Parquet và ngoại suy dung lượng lưu trữ", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = os.path.join(out_dir, "fig3_storage_compression.png")
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return path


def _fig4_compaction(comp: dict, out_dir: str) -> str:
    s2 = comp["s2"]["variants"]
    s0 = comp["s0"]["variants"]

    cats = ["event_date\n(Trước)", "event_date\n(OPTIMIZE)", "event_date\n(ZORDER)", "date+station\n(Trước)", "date+station\n(OPTIMIZE)"]
    keys = ["by_date_before", "by_date_after", "by_date_zorder_after", "by_date_station_before", "by_date_station_after"]
    s2_files = [int(s2[k]["num_files"]) for k in keys]
    s2_kb = [float(s2[k]["avg_file_size_kb"]) for k in keys]
    s0_files = [int(s0[k]["num_files"]) for k in keys]

    x = np.arange(len(cats))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 4.8))
    b1 = ax1.bar(x - 0.18, s2_files, 0.36, label="S2 (50 trạm, 75.000 dòng)", color="#ef4444")
    b2 = ax1.bar(x + 0.18, s0_files, 0.36, label="S0 (5 trạm, 7.500 dòng)", color="#3b82f6")
    _annotate_bars(ax1, b1, "{:d}")
    _annotate_bars(ax1, b2, "{:d}")
    ax1.set_xticks(x)
    ax1.set_xticklabels(cats, fontsize=8.5)
    ax1.set_ylabel("Số lượng tệp Parquet hoạt động")
    ax1.set_title("A. Số lượng tệp nhỏ trước và sau Compaction")
    ax1.legend(frameon=False, fontsize=8.5)

    b3 = ax2.bar(x, s2_kb, 0.5, color=["#fca5a5", "#10b981", "#059669", "#fdba74", "#0ea5e9"])
    _annotate_bars(ax2, b3, "{:,.1f}")
    ax2.set_ylim(0, 4800)
    ax2.set_xticks(x)
    ax2.set_xticklabels(cats, fontsize=8.5)
    ax2.set_ylabel("Kích thước tệp trung bình (KB)")
    ax2.set_title("B. Kích thước tệp trung bình ở quy mô S2 (50 trạm)")

    fig.suptitle("Ảnh hưởng của OPTIMIZE và chiến lược phân vùng đến bài toán tệp nhỏ", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = os.path.join(out_dir, "fig4_compaction_small_files.png")
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return path


def _fig5_query_latency(comp: dict, scal: dict, out_dir: str) -> str:
    cq = comp.get("trino_queries", {}).get("s2", {})
    sq = scal.get("trino_queries", {})

    variants = ["by_date_before", "by_date_after", "by_date_zorder_after", "by_date_station_before", "by_date_station_after"]
    v_labels = ["date\nTrước", "date\nOPTIMIZE", "date\nZORDER", "date+st\nTrước", "date+st\nOPTIMIZE"]
    q_keys = ["Q1_full_scan", "Q2_single_station", "Q3_subset_stations", "Q4_time_range"]
    q_labels = ["Q1: Quét toàn bảng", "Q2: Lọc 1 trạm", "Q3: Lọc 10 trạm", "Q4: Khoảng thời gian"]
    colors = ["#6366f1", "#059669", "#f59e0b", "#ec4899"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 4.9))
    x = np.arange(len(variants))
    w = 0.19
    for idx, (qk, ql) in enumerate(zip(q_keys, q_labels)):
        vals = [float(cq.get(v, {}).get(qk, {}).get("median_ms") or 0.0) for v in variants]
        bars = ax1.bar(x + (idx - 1.5) * w, vals, w, label=ql, color=colors[idx])
        _annotate_bars(ax1, bars, "{:.0f}", fontsize=7)
    ax1.set_xticks(x)
    ax1.set_xticklabels(v_labels, fontsize=8.5)
    ax1.set_ylabel("Độ trễ truy vấn Trino median (ms)")
    ax1.set_title("A. Trino S2 (75k dòng): Trước vs Sau Compaction & Phân vùng")
    ax1.legend(frameon=False, fontsize=8)

    sc_list = ["S0", "S1", "S2"]
    x2 = np.arange(len(sc_list))
    w2 = 0.24
    raw_ms = [float(sq.get(s, {}).get("Q_D_raw_json_parse", {}).get("median_ms") or 0.0) for s in sc_list]
    slv_ms = [float(sq.get(s, {}).get("Q_A_silver_full_groupby", {}).get("median_ms") or 0.0) for s in sc_list]
    gld_ms = [float(sq.get(s, {}).get("Q_C_gold_hourly_read", {}).get("median_ms") or 0.0) for s in sc_list]

    r_raw = ax2.bar(x2 - w2, raw_ms, w2, label="Raw (parse JSON)", color="#94a3b8")
    r_slv = ax2.bar(x2, slv_ms, w2, label="Silver (cột Parquet)", color="#059669")
    r_gld = ax2.bar(x2 + w2, gld_ms, w2, label="Gold (fact_hourly)", color="#eab308")
    _annotate_bars(ax2, r_raw, "{:.0f}")
    _annotate_bars(ax2, r_slv, "{:.0f}")
    _annotate_bars(ax2, r_gld, "{:.0f}")
    ax2.set_xticks(x2)
    ax2.set_xticklabels(["S0 (3,6k)", "S1 (72k)", "S2 (360k)"])
    ax2.set_ylabel("Độ trễ truy vấn Trino median (ms)")
    ax2.set_title("B. Trino theo tầng Medallion (Raw vs Silver vs Gold)")
    ax2.legend(frameon=False, fontsize=8.5)

    fig.suptitle("Hiệu năng truy vấn SQL trên Trino 476", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = os.path.join(out_dir, "fig5_query_latency_comparison.png")
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return path


def _fig6_schema_evolution(schema_rep: dict, out_dir: str) -> str:
    phases = ["Pha 1\n(v1.0 gốc)", "Pha 2\n(Nguồn v2,\nSilver v1)", "Pha 3\n(mergeSchema\nv2.0)", "Pha 4\n(Backfill\ntừ Raw)"]
    col_counts = [
        schema_rep["phase_1_v1_baseline"]["column_count"],
        schema_rep["phase_2_v2_source_silver_v1"]["column_count"],
        schema_rep["phase_3_silver_v2_merge_schema"]["column_count"],
        schema_rep["phase_4_backfill_and_time_travel"]["column_count"],
    ]

    p3_v2 = schema_rep["phase_3_silver_v2_merge_schema"]["by_schema_ver"].get("2.0", {})
    p4_v2 = schema_rep["phase_4_backfill_and_time_travel"]["by_schema_ver"].get("2.0", {})
    p3_cov = 100.0 * float(p3_v2.get("voc_non_null", 0)) / max(1, int(p3_v2.get("rows", 1)))
    p4_cov = 100.0 * float(p4_v2.get("voc_non_null", 0)) / max(1, int(p4_v2.get("rows", 1)))

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    x = np.arange(len(phases))
    bars = ax1.bar(x, col_counts, 0.5, color=["#64748b", "#f59e0b", "#10b981", "#2563eb"])
    _annotate_bars(ax1, bars, "{:d}")
    ax1.set_xticks(x)
    ax1.set_xticklabels(phases, fontsize=8.5)
    ax1.set_ylim(0, max(col_counts) + 5)
    ax1.set_ylabel("Số cột bảng cleansed.telemetry")
    ax1.set_title("A. Tiến hóa số cột qua 4 pha triển khai")

    bars2 = ax2.bar(
        [0, 1],
        [p3_cov, p4_cov],
        0.45,
        color=["#f59e0b", "#059669"],
    )
    _annotate_bars(ax2, bars2, "{:.1f}%")
    ax2.set_xticks([0, 1])
    ax2.set_xticklabels(["Trước Backfill\n(sau Pha 3)", "Sau Backfill từ Raw\n(Pha 4)"])
    ax2.set_ylim(0, 115)
    ax2.set_ylabel("Tỉ lệ bản ghi v2.0 có đủ cảm biến mới (%)")
    ax2.set_title("B. Phục hồi dữ liệu cảm biến mới (pm1, voc) từ Raw")

    fig.suptitle("Thực nghiệm Schema Evolution: Thêm cảm biến mới không mất dữ liệu", fontsize=13, fontweight="bold")
    fig.tight_layout()
    path = os.path.join(out_dir, "fig6_schema_evolution_summary.png")
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return path


def _build_summary_markdown(scal: dict, comp: dict, schema_rep: dict) -> str:
    lines: List[str] = [
        "# Tổng hợp số liệu thực nghiệm Tuần 12 - 13",
        "",
        "## 1. Khả năng mở rộng: Streaming & Volume 1 giờ (S0, S1, S2)",
        "",
        "| Kịch bản | Trạm / Chu kỳ | Tải mục tiêu | Streaming thực tế | Bronze batch (rec/s) | Silver batch (rec/s) | E2E p50 / p95 / p99 (s) | Mất gói / Trùng |",
        "| --- | --- | ---: | ---: | ---: | ---: | --- | --- |",
    ]
    for code in ("S0", "S1", "S2"):
        v = scal["volume"][code]
        st = scal["streaming"][code]
        lat = st["latency"]["e2e_stream_s"]
        lines.append(
            f"| {code} | {v['stations']} trạm / {v['interval_s']}s | {v['target_rate_rps']} rec/s | "
            f"{st['actual_ingest_rate_rps']} rec/s | {v['throughput']['bronze_rows_per_sec']:,.1f} | "
            f"{v['throughput']['silver_rows_per_sec']:,.1f} | "
            f"{lat['p50']} / {lat['p95']} / {lat['p99']} | "
            f"{st['missing_unique_packets']} / {st['duplicate_business_keys']} |"
        )

    lines += [
        "",
        "## 2. Dung lượng lưu trữ thực đo (1 giờ) và ngoại suy",
        "",
        "| Kịch bản | TB gói JSON | JSON thô 1h (MB) | Bronze 1h (MB) | Silver 1h (MB) | Tỉ số nén Raw/Silver | Tổng Lakehouse 30 ngày (GB) | Tổng Lakehouse 1 năm (GB) |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for code in ("S0", "S1", "S2"):
        sto = scal["volume"][code]["storage"]
        lines.append(
            f"| {code} | {scal['volume'][code]['avg_packet_bytes']} B | {sto['raw_json']['mb_1h']} | "
            f"{sto['bronze']['extrapolated']['mb_1h']} | {sto['silver']['extrapolated']['mb_1h']} | "
            f"{sto['compression_ratio_raw_json_to_silver']}x | {sto['total_lakehouse']['gb_30d']} | {sto['total_lakehouse']['gb_1y']} |"
        )

    lines += [
        "",
        "## 3. Compaction, phân vùng và hiệu năng truy vấn Trino (Quy mô S2: 75.000 dòng)",
        "",
        "| Biến thể bảng | Số file | TB file (KB) | Giảm file (%) | Q1 Full Scan (ms) | Q2 1 Trạm (ms) | Q3 10 Trạm (ms) | Q4 Khoảng giờ (ms) |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    s2v = comp["s2"]["variants"]
    s2q = comp.get("trino_queries", {}).get("s2", {})
    red = comp["s2"]["file_reduction_pct"]
    red_map = {
        "by_date_before": "-",
        "by_date_after": f"{red['by_date']}%",
        "by_date_zorder_after": f"{red['by_date_zorder']}%",
        "by_date_station_before": "-",
        "by_date_station_after": f"{red['by_date_station']}%",
    }
    for var in ("by_date_before", "by_date_after", "by_date_zorder_after", "by_date_station_before", "by_date_station_after"):
        st = s2v[var]
        q = s2q.get(var, {})
        lines.append(
            f"| `{var}` | {st['num_files']} | {st['avg_file_size_kb']} | {red_map[var]} | "
            f"{q.get('Q1_full_scan', {}).get('median_ms', '-')} | "
            f"{q.get('Q2_single_station', {}).get('median_ms', '-')} | "
            f"{q.get('Q3_subset_stations', {}).get('median_ms', '-')} | "
            f"{q.get('Q4_time_range', {}).get('median_ms', '-')} |"
        )

    lines += [
        "",
        "## 4. Schema Evolution (v1.0 -> v2.0 thêm `pm1`, `voc`)",
        "",
        f"- Pha 1 (`v1.0` baseline): `{schema_rep['phase_1_v1_baseline']['column_count']}` cột, `{schema_rep['phase_1_v1_baseline']['row_count']}` dòng.",
        f"- Pha 2 (nguồn `v2.0`, Silver `v1.0`): phát hiện trường lạ `{schema_rep['phase_2_v2_source_silver_v1']['unknown_fields_detected']}`, 0 lỗi rớt dòng, Bronze bảo toàn `{schema_rep['phase_2_v2_source_silver_v1']['raw_v2_packets_preserved']}` gói.",
        f"- Pha 3 (`mergeSchema=True`): tiến hóa thành `{schema_rep['phase_3_silver_v2_merge_schema']['column_count']}` cột (thêm `{schema_rep['phase_3_silver_v2_merge_schema']['added_columns']}`), quy tắc Q5 chặn `{schema_rep['phase_3_silver_v2_merge_schema']['q5_invalid_partial_on_new_sensor']}` gói `pm1 = -10.0`.",
        f"- Pha 4 (backfill & time travel): tổng `{schema_rep['phase_4_backfill_and_time_travel']['row_count']}` dòng (`0` trùng khóa), `versionAsOf=0` đọc lại đúng `{schema_rep['phase_4_backfill_and_time_travel']['time_travel_v0']['column_count']}` cột / `{schema_rep['phase_4_backfill_and_time_travel']['time_travel_v0']['row_count']}` dòng.",
        "",
    ]
    return "\n".join(lines)


def generate_all_charts_and_tables(result_dir: str) -> dict:
    _setup_style()
    with open(os.path.join(result_dir, "scalability_results.json"), encoding="utf-8") as fh:
        scal = json.load(fh)
    with open(os.path.join(result_dir, "compaction_partition_results.json"), encoding="utf-8") as fh:
        comp = json.load(fh)
    with open(os.path.join(result_dir, "schema_evolution_results.json"), encoding="utf-8") as fh:
        schema_rep = json.load(fh)

    charts_dir = os.path.join(result_dir, "charts")
    os.makedirs(charts_dir, exist_ok=True)

    charts = [
        _fig1_throughput(scal, charts_dir),
        _fig2_latency(scal, charts_dir),
        _fig3_storage(scal, charts_dir),
        _fig4_compaction(comp, charts_dir),
        _fig5_query_latency(comp, scal, charts_dir),
        _fig6_schema_evolution(schema_rep, charts_dir),
    ]

    md_path = os.path.join(result_dir, "summary_tables.md")
    with open(md_path, "w", encoding="utf-8") as fh:
        fh.write(_build_summary_markdown(scal, comp, schema_rep))

    return {"charts": charts, "summary_tables": md_path}
