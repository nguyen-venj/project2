# Tuần 11: Chất lượng Dữ liệu (DQ), Giám sát Pipeline và Kiểm thử Toàn diện

Mục tiêu theo kế hoạch (`docs/plan/Ke_hoach_do_an_2.docx`) và Chương 2–3: xây dựng hệ thống kiểm tra chất lượng dữ liệu khai báo theo từng vùng (mô phỏng Great Expectations chạy thuần trên PySpark 4.0.1 + Delta Lake 4.0.1, gọn nhẹ phù hợp giới hạn RAM WSL2), triển khai hệ thống giám sát 7 nhóm chỉ số vận hành và lưu trữ bảng Delta, mở rộng lớp phục vụ Trino + Grafana + Airflow DAG, và hoàn thiện bộ kiểm thử tự động cho toàn bộ các job chính của pipeline.

## 1. Các thành phần mới và cập nhật

```
config/dq.yaml                                     # cấu hình 4 bộ quy tắc DQ (28 quy tắc) và ngưỡng 7 nhóm giám sát
src/quality/
  __init__.py                                      # export các thành phần gói quality
  config.py                                        # đọc YAML cấu hình DQ & Monitoring, override KAFKA_BOOTSTRAP
  expectations.py                                  # 4 suite kiểm tra: raw_suite, reference_suite, cleansed_suite, curated_suite
  dq_store.py                                      # ghi kết quả DQ vào bảng Delta ops.dq_results (partition run_date)
  monitoring.py                                    # thu thập 7 nhóm chỉ số (kèm Kafka consumer lag) vào ops.pipeline_metrics
  runner.py                                        # điều phối chạy suite, tổng hợp báo cáo và ghi ops.pipeline_run_log
scripts/ops/
  run_dq_checks.py                                 # CLI chạy 4 bộ quy tắc DQ và xuất báo cáo JSON
  run_monitoring.py                                # CLI thu thập 7 nhóm chỉ số giám sát và xuất báo cáo JSON
  verify_dq_monitoring.py                          # CLI kiểm chứng đầu-cuối Tuần 11 (DQ + Monitoring + Trino + Grafana)
config/serving.yaml                                # đăng ký thêm ops.dq_results và ops.pipeline_metrics (16 bảng Delta)
config/gold.yaml, src/gold/config.py               # bổ sung 2 bảng Ops mới vào danh mục compaction bảo trì (P6)
src/serving/sql_catalog.py                         # bổ sung 2 view: v_dq_results_latest, v_pipeline_metrics_latest (10 view)
docker/grafana/provisioning/alerting/alert_rules.yaml # thêm 2 quy tắc cảnh báo: aq-dq-critical-failure, aq-small-files-high (5 alerts)
docker/grafana/dashboards/air_quality_lakehouse.json  # thêm panel 13 (ops.dq_results) và panel 14 (ops.pipeline_metrics) (23 panels)
airflow/dags/
  dag_dq_monitoring.py                             # DAG thứ 7 chạy định kỳ 4 bộ quy tắc DQ và thu thập chỉ số giám sát
  dag_dq_raw_reconcile.py, dag_cleansed_validate_batch.py, dag_curated_hourly.py, dag_curated_daily.py, dag_table_maintenance.py
tests/
  test_quality.py                                  # 4 bài kiểm thử cho DQ suites, chèn lỗi vi phạm và monitoring/Kafka lag
  test_bridge.py                                   # 2 bài kiểm thử Bridge MQTT -> Kafka (topic parsing & manual_ack at-least-once)
  test_pipeline_e2e.py                             # kiểm thử tích hợp đầu-cuối toàn chuỗi + bất biến chu kỳ 0,5s (S2)
  test_gold.py, test_serving.py                    # cập nhật kiểm thử cho 7 Airflow DAG, 16 bảng, 10 view, 23 panel, 5 alert rules
```

## 2. Các bộ quy tắc chất lượng dữ liệu và nhóm chỉ số giám sát

1. **Bộ 1 (`raw_suite` – 6 quy tắc `RAW_01` đến `RAW_06`):** kiểm tra schema 8 cột `raw.telemetry`, bảng có dữ liệu, 0 NULL ở 6 cột metadata bắt buộc, duy nhất khóa tự nhiên theo ngày thu nhận `(ingest_date, source_stream, source_partition, source_offset)` (đồng thời ghi nhận `cross_date_offset_reuse` nếu Kafka reset offset giữa các ngày), tỉ lệ JSON hợp lệ có `packet_id` ($\ge 95\%$), và đối soát không mất gói (`missing_count = 0`) so với `sent_log` của Simulator.
2. **Bộ 2 (`reference_suite` – 5 quy tắc `REF_01` đến `REF_05`):** kiểm tra 5 bảng chiều vùng Reference (`dim_station` có $\ge 5$ trạm đang hiệu lực và tọa độ nằm trong khung Hà Nội `[20,5; 21,5] x [105,2; 106,2]`, `dim_district` $\ge 5$ quận, `dim_time` đúng 24 khung giờ `01:00`–`00:00`, `dim_date` $\ge 365$ ngày, `dim_aqi_breakpoint` đúng 56 ngưỡng chuẩn `VN_AQI` QĐ 1459/QĐ-TCMT).
3. **Bộ 3 (`cleansed_suite` – 8 quy tắc `CLN_01` đến `CLN_08`):** kiểm tra schema 25 cột Silver, 0 NULL cột khóa, duy nhất khóa nghiệp vụ `(station_id, event_time)`, 100% `station_id` thuộc `dim_station` (Q3), `quality_flag` hợp lệ, 0 giá trị ngoài miền vật lý lọt vào `cleansed.telemetry` (Q5), tỉ lệ dữ liệu đủ điều kiện AQI ($\ge 80\%$) và `OK` ($\ge 70\%$) kèm thống kê Q1–Q8, cùng tính toàn vẹn truy vết của 2 bảng `quarantine.*`.
4. **Bộ 4 (`curated_suite` – 9 quy tắc `CUR_01` đến `CUR_09`):** kiểm tra duy nhất khóa trên cả 4 bảng Curated (`fact_aq_hourly`, `agg_district_hourly`, `fact_aq_daily`, `agg_district_daily`), tính nhất quán công thức `VN_AQI` giờ và ngày (`aqi_hour`/`aqi_day` bằng `max` các AQI thành phần, bắt buộc có ít nhất một thông số bụi, tên màu chuẩn QĐ 1459, quy tắc bỏ `O3 8h` khi $> 400~\mu\text{g/m}^3$), mức đầy đủ (`COMPLETE`/`PARTIAL`/`INSUFFICIENT`), và toàn vẹn tham chiếu khóa ngoại `station_key`/`district_key`.
5. **Bộ 5 (`monitoring_suite` – 7 nhóm chỉ số + 5 cảnh báo Grafana):** thu thập `latency` (`p50/p95/p99` thu nhận, xử lý Silver, đầu-cuối AQI giờ), `kafka_lag` theo từng phân đoạn `aq.telemetry.raw`, `throughput` (tổng dòng, 15 phút gần nhất, tốc độ dòng/phút), `error_rate` (Q1–Q8, `LATE_WATERMARK`, tỉ lệ `OK`/`INVALID_PARTIAL`/`SUSPECT`), `station_health` (phút từ gói cuối và số trạm `ONLINE`/`OFFLINE` theo ngưỡng 5 phút), `completeness` theo trạm/giờ/ngày, và `table_storage` (`num_files`, `size_bytes`, `avg_file_size_kb`, `freshness_minutes` qua `DeltaTable.detail()`). Kết hợp 2 cảnh báo Grafana mới `aq-dq-critical-failure` và `aq-small-files-high` (tổng 5 quy tắc).

## 3. Các bước thực hiện (Windows PowerShell)

**Bước 1. Tạm dừng streaming writers (`bronze`, `silver`) để giữ quy tắc 1 writer trên S3:**

> **Lưu ý giới hạn RAM WSL2 (~3,69 GiB):** Khi chạy toàn bộ `pytest` (tạo nhiều `SparkSession` cục bộ nối tiếp) hoặc chạy `verify_dq_monitoring.py` đồng thời với Trino (~`1,1 GiB`) và Grafana (~`250 MiB`), cần tạm dừng `trino` và `grafana` (cùng `airflow` khi không dùng) để tránh Docker Desktop WSL2 hết RAM gây nghẽn DNS nội bộ (`UnknownHostException: silo`). Sau khi chạy xong thì bật lại `trino`, `grafana`, `bronze`, `silver`.

```powershell
docker stop bronze silver trino grafana
docker start spark
docker exec spark python -m pytest -v tests
```

**Bước 2. Chạy kiểm tra chất lượng dữ liệu (DQ) và giám sát pipeline trên kho Delta SILO S3:**

```powershell
docker exec spark python scripts/ops/run_dq_checks.py `
  --config config/dq.yaml `
  --output-json data/reconcile/dq_latest.json

docker exec spark python scripts/ops/run_monitoring.py `
  --config config/dq.yaml `
  --output-json data/reconcile/monitoring_latest.json
```

**Bước 3. Cập nhật Trino (16 bảng, 10 view), khởi động lại Grafana (23 panel, 5 cảnh báo) và kiểm chứng Serving:**

```powershell
docker start trino grafana
docker exec spark python scripts/ops/init_serving.py --config config/serving.yaml
docker compose restart grafana
docker exec spark python scripts/ops/verify_serving.py `
  --config config/serving.yaml `
  --output-json data/reconcile/verify_serving_latest.json
```

**Bước 4. Bật lại luồng streaming và kiểm tra trạng thái hệ thống:**

```powershell
docker start bronze silver
docker compose ps -a
```

**Bước 5. Phân biệt cảnh báo `WARN` bình thường với lỗi thật:**
- Trong Spark/S3A: các dòng `WARN NativeCodeLoader`, `WARN MetricsConfig`, `WARN SparkStringUtils: Truncated the string representation of a plan`, `WARN S3ABlockOutputStream: Application invoked the Syncable API ... This is Unsupported` là bình thường khi chạy Spark trên SILO S3.
- Lỗi thật khi chạy DQ/Monitoring: `run_dq_checks.py` trả mã thoát `1` với `failed_critical > 0`, hoặc `monitoring` ghi nhận `kafka_lag_probe_error` / `status = CRITICAL` ở trạm đang chạy thật hay `num_files > 100`.
- Lưu ý thực tế đã phát hiện trên dữ liệu lịch sử: bảng `raw.telemetry` hoàn toàn không ghi trùng trong cùng ngày (`2026-12-02`: `37.176/37.176`, `2026-12-06`: `305/305`, `2026-12-09`: `191.008/191.008`), nhưng có `22.476` giá trị `source_offset` tái sử dụng giữa các ngày khác nhau do Kafka reset/hết hạn lưu giữ 7 ngày. Vì vậy quy tắc `RAW_04` kiểm tra duy nhất theo `(ingest_date, source_stream, source_partition, source_offset)` và vẫn ghi nhận `cross_date_offset_reuse` để truy vết.

## 4. Tiêu chí hoàn thành tuần 11 và trạng thái kiểm chứng

- **Kiểm thử tự động (`pytest -v tests`):** đạt **64/64 PASS** trong `426,80s` (gồm 57 bài cũ và 7 bài mới trong `tests/test_quality.py`, `tests/test_bridge.py`, `tests/test_pipeline_e2e.py` kiểm chứng cả chu kỳ `0,5s` S2).
- **Kiểm tra chất lượng dữ liệu (`run_dq_checks.py`):** đạt **28/28 quy tắc PASS** (`failed_critical = 0`, `failed_warning = 0`): `raw_suite = 6/6` (`228.489` bản ghi Raw, `100%` JSON hợp lệ, `missing = 0` khi đối soát `sent_20261209T090505Z.jsonl`), `reference_suite = 5/5`, `cleansed_suite = 8/8` (`98.820` bản ghi sạch, `0` trùng khóa, `86,41%` đủ điều kiện AQI, `86,21%` `OK`, `32.166` rejected & `191.008` late truy vết đầy đủ), `curated_suite = 9/9` (`143` dòng giờ, `20` dòng ngày, `84,62%` giờ có `VN_AQI` hợp lệ, `0` lỗi nhất quán `VN_AQI` và `0` khóa ngoại mồ côi).
- **Giám sát pipeline (`run_monitoring.py`):** thu thập **135 chỉ số** thuộc đủ **7 nhóm** trên **16 bảng Delta**, `total_kafka_lag_messages = 0` trên cả 5 partition `aq.telemetry.raw`, thống kê đầy đủ `Q3 = 32.166`, `Q4 = 4.500`, `Q5 = 224`, `Q6 = 993`, `Q7 = 541`, `Q8 = 8.451`, `LATE_WATERMARK = 191.008`, và dung lượng/số file toàn bộ 16 bảng (`raw.telemetry` 60 file / `22,9 MB`, `cleansed.telemetry` 25 file / `6,6 MB`, tất cả đều dưới ngưỡng 100 file nhỏ).
- **Lớp phục vụ Trino & Grafana (`verify_serving.py`):** Trino `476` có `16/16` bảng và `10/10` view có dữ liệu (`v_dq_results_latest = 28` dòng / `79,34 ms`, `v_pipeline_metrics_latest = 135` dòng / `103,89 ms`); Grafana `11.6.0` có `23` panel (panel 13 và 14 truy vấn trực tiếp `/api/ds/query` trả đủ `28` và `135` dòng không lỗi) và `5/5` quy tắc cảnh báo ở trạng thái `health = ok`.
- **Báo cáo JSON kiểm chứng lưu trữ:** `docs/result/tuan11/dq_20261211.json`, `docs/result/tuan11/monitoring_20261211.json`, `docs/result/tuan11/verify_week11_20261211.json`.
