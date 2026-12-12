# Session 09: Chất lượng Dữ liệu, Giám sát Pipeline và Kiểm thử Toàn diện (tuần 11)

## 1. Session Information

- **Date:** 2026-12-11
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Chất lượng và đánh giá — Chất lượng dữ liệu, giám sát và kiểm thử (tuần 11)
- **Topic:** Engine kiểm tra chất lượng dữ liệu (4 suite, 28 quy tắc), hệ thống giám sát 7 nhóm chỉ số (`ops.dq_results`, `ops.pipeline_metrics`), mở rộng Trino/Grafana/Airflow và bộ kiểm thử 64 bài (bao gồm E2E & chu kỳ `0,5s`)
- **Objective:** Hoàn thành toàn bộ mục tiêu Tuần 11 trong `docs/plan/Ke_hoach_do_an_2.docx` và Chương 2–3 (`sec:van-hanh`, `sec:trien-khai-dq`), bảo đảm pipeline được kiểm soát chất lượng xuyên suốt các vùng dữ liệu và có đầy đủ kiểm thử cho mọi job chính.

## 2. Problem Description

Sau khi hoàn thành Tuần 10 (lớp Serving SQL Trino và Dashboard/Alerting Grafana), hệ thống cần triển khai Tuần 11 để bảo đảm pipeline vận hành đáng tin cậy:
1. Thiết lập các bộ quy tắc kiểm tra chất lượng dữ liệu khai báo theo từng vùng (Raw, Reference, Cleansed & Quarantine, Curated) và lưu vết lịch sử kết quả vào bảng Delta `ops.dq_results`.
2. Xây dựng hệ thống giám sát pipeline (độ trễ theo phân vị, Kafka consumer lag, thông lượng, tỉ lệ lỗi Q1–Q8, trạng thái trạm mất kết nối, mức đầy đủ và lưu trữ/file nhỏ của từng bảng Delta) ghi vào `ops.pipeline_metrics`, phơi bày lên Trino và Grafana kèm cảnh báo tự động.
3. Tích hợp bước kiểm tra DQ & Monitoring vào các DAG Airflow hiện có, bổ sung DAG `dq_monitoring`, và viết bổ sung các bài kiểm thử cho gói `quality`, `bridge` và luồng tích hợp đầu-cuối (E2E) gồm cả chu kỳ lấy mẫu cao `0,5s`.

## 3. Prompt / User Input

Các chỉ dẫn của người dùng trong phiên:

1. **Yêu cầu triển khai Tuần 11 và làm rõ các bộ quy tắc:**
   > Giúp tôi triển khai theo kế hoạch tuần 11. Sau đó nêu rõ dùng những bộ quy tắc nào, điều đó giúp kiểm tra điều gì

## 4. AI Response Summary

- **Thiết kế và triển khai gói `src/quality/` + `config/dq.yaml`:**
  - Chọn giải pháp YAML Expectation Engine thuần PySpark 4.0.1 + Delta Lake 4.0.1 (mô phỏng Great Expectations nhưng không cài thêm phụ thuộc nặng gây xung đột Spark 4.0 hay vượt trần RAM WSL2 `3,69 GiB`).
  - Cài đặt 4 bộ quy tắc DQ (28 quy tắc) trong `src/quality/expectations.py`, tối ưu mỗi bảng chỉ đọc 1 lượt `.agg(...)` phẳng, lưu kết quả vào `ops.dq_results` (`src/quality/dq_store.py`).
  - Cài đặt hệ thống giám sát 7 nhóm chỉ số (`latency`, `kafka_lag`, `throughput`, `error_rate`, `station_health`, `completeness`, `table_storage`) trong `src/quality/monitoring.py`, tối ưu lấy `lastModified` trực tiếp từ `DeltaTable.detail()` (bỏ 16 truy vấn `DESCRIBE HISTORY` dư thừa) và ghi vào `ops.pipeline_metrics`.
- **Phát hiện thực tế khi chạy trên dữ liệu thật tại SILO S3 và cách xử lý:**
  - Lần chạy đầu tiên của `run_dq_checks.py` phát hiện `raw.telemetry` có `228.489` dòng nhưng chỉ có `206.013` bộ `(source_stream, source_partition, source_offset)` duy nhất toàn bảng (lệch `22.476`). Truy vấn đối chiếu theo `ingest_date` qua Trino cho thấy từng ngày đều không trùng (`2026-12-02`: `37.176/37.176`, `2026-12-06`: `305/305`, `2026-12-09`: `191.008/191.008`), nguyên nhân là Kafka reset offset về 0 sau chu kỳ lưu giữ / tái tạo topic trong khi Raw giữ dữ liệu lịch sử dài hạn. Từ đó `RAW_04` được chuẩn hóa kiểm tra duy nhất theo `(ingest_date, source_stream, source_partition, source_offset)` (vẫn ghi `cross_date_offset_reuse` vào `details` để truy vết), còn `RAW_06` tập trung kiểm tra `missing_count == 0` và `diff_transmissions >= 0`.
  - Khi chạy gộp DQ + Monitoring trên WSL2 `3,689 GiB` trong lúc Trino giữ `1,11 GiB`, Spark gặp áp lực bộ nhớ và nghẽn DNS tạm thời tới `silo`; đã tách 2 `SparkSession` ngắn trong `verify_dq_monitoring.py`, loại bỏ `DESCRIBE HISTORY` thừa trong `monitoring.py` và lập quy ước tạm dừng `trino`/`grafana` cùng `bronze`/`silver` khi chạy các đợt kiểm thử `pytest` lớn.
- **Mở rộng Serving (Trino + Grafana), Airflow và Kiểm thử (`tests/`):**
  - Cập nhật `config/serving.yaml` (16 bảng Delta), `src/serving/sql_catalog.py` (10 view, thêm `v_dq_results_latest` và `v_pipeline_metrics_latest`), `docker/grafana/provisioning/alerting/alert_rules.yaml` (5 quy tắc cảnh báo, thêm `aq-dq-critical-failure` và `aq-small-files-high`), `docker/grafana/dashboards/air_quality_lakehouse.json` (23 panel, thêm panel 13 và 14), 5 DAG Airflow cũ và DAG thứ 7 `airflow/dags/dag_dq_monitoring.py`.
  - Bổ sung `tests/test_quality.py` (4 test), `tests/test_bridge.py` (2 test), `tests/test_pipeline_e2e.py` (1 test đầu-cuối toàn chuỗi kèm bất biến chu kỳ `0,5s`), và cập nhật `tests/test_gold.py`, `tests/test_serving.py`.

## 5. Implementation / Verification

- **Kiểm thử tự động (`docker exec spark python -m pytest -v tests`):** Đạt **64/64 PASS** trong `426,80s` (`test_aqi.py`: 7, `test_bridge.py`: 2, `test_bronze.py`: 8, `test_gold.py`: 11, `test_pipeline_e2e.py`: 1, `test_quality.py`: 4, `test_serving.py`: 5, `test_silver.py`: 11, `test_simulator.py`: 15).
- **Kiểm tra chất lượng dữ liệu thực tế (`scripts/ops/run_dq_checks.py`):** Trả mã thoát `0`, đạt **28/28 quy tắc PASS** (`failed_critical = 0`, `failed_warning = 0`):
  - `raw_suite` (`6/6`): `228.489` bản ghi Raw, `0` NULL metadata, `0` trùng khóa trong ngày (`cross_date_offset_reuse = 22.476`), `100%` JSON hợp lệ, đối soát `sent_20261209T090505Z.jsonl` (`93.600` gói duy nhất) đạt `missing = 0`.
  - `reference_suite` (`5/5`): `5` trạm hợp lệ tọa độ Hà Nội, `5` quận, `24` khung giờ, `1.095` ngày, `56` ngưỡng `VN_AQI`.
  - `cleansed_suite` (`8/8`): `98.820` bản ghi sạch, `0` trùng khóa nghiệp vụ, `0` rò rỉ Q5, `86,41%` đủ điều kiện AQI, `86,21%` `OK`, `32.166` rejected (`err=0`) và `191.008` late (`err=0`).
  - `curated_suite` (`9/9`): `fact_aq_hourly = 143`, `agg_district_hourly = 143`, `fact_aq_daily = 20`, `agg_district_daily = 20`, `84,62%` giờ có `VN_AQI` hợp lệ, `0` lỗi nhất quán `VN_AQI` và `0` khóa ngoại mồ côi.
- **Giám sát pipeline thực tế (`scripts/ops/run_monitoring.py`):** Chạy trong `1m33s`, thu thập **135 chỉ số** thuộc đủ **7 nhóm** trên **16 bảng Delta**, `total_kafka_lag_messages = 0` trên cả 5 partition của `aq.telemetry.raw`, thống kê đầy đủ `Q3 = 32.166`, `Q4 = 4.500`, `Q5 = 224`, `Q6 = 993`, `Q7 = 541`, `Q8 = 8.451`, `LATE_WATERMARK = 191.008`, và số file/dung lượng toàn bộ 16 bảng (`raw.telemetry`: 60 file / `22.912.489` byte, `cleansed.telemetry`: 25 file / `6.601.126` byte).
- **Kiểm chứng Serving & Grafana (`scripts/ops/verify_serving.py` + kiểm tra `/api/ds/query`):** Trino `476` đăng ký `16/16` bảng và `10/10` view có dữ liệu (`v_dq_results_latest = 28` dòng / `79,34 ms`, `v_pipeline_metrics_latest = 135` dòng / `103,89 ms`); Grafana `11.6.0` có `23` panel (panel 13 trả `28` dòng, panel 14 trả `135` dòng không lỗi) và `5/5` quy tắc cảnh báo ở trạng thái `health = ok`.
- **Trạng thái container sau kiểm chứng:** Đã bật lại `bronze` và `silver`; toàn bộ 9 container vận hành (`silo`, `mosquitto`, `kafka`, `bridge`, `bronze`, `silver`, `spark`, `trino`, `grafana`) đều `Up`.

## 6. Results

- Cấu hình & mã nguồn Tuần 11: `config/dq.yaml`, `src/quality/` (`__init__.py`, `config.py`, `expectations.py`, `dq_store.py`, `monitoring.py`, `runner.py`), `scripts/ops/` (`run_dq_checks.py`, `run_monitoring.py`, `verify_dq_monitoring.py`), `airflow/dags/dag_dq_monitoring.py` + 5 DAG cập nhật, `config/serving.yaml`, `config/gold.yaml`, `src/gold/config.py`, `src/serving/sql_catalog.py`, `docker/grafana/provisioning/alerting/alert_rules.yaml`, `docker/grafana/dashboards/air_quality_lakehouse.json`.
- Bộ kiểm thử tự động: `tests/test_quality.py`, `tests/test_bridge.py`, `tests/test_pipeline_e2e.py`, `tests/test_gold.py`, `tests/test_serving.py` đạt **64/64 PASS**.
- Báo cáo kiểm chứng lưu trữ: `docs/result/tuan11/dq_20261211.json`, `docs/result/tuan11/monitoring_20261211.json`, `docs/result/tuan11/verify_week11_20261211.json`.
- Tài liệu và báo cáo: `docs/weekly/tuan11_chat_luong_giam_sat_kiem_thu.md`, `docs/report/tex/chuong3_trien_khai.tex`, `README.md` và nhật ký phiên này.

## 7. Human Contribution and Evaluation

- Giao nhiệm vụ triển khai theo kế hoạch Tuần 11 và yêu cầu làm rõ vai trò kiểm chứng của từng bộ quy tắc chất lượng dữ liệu.
- Định hướng nguyên tắc bất biến theo tần suất (`0,5s`), quy ước tối ưu PySpark/Delta và quy tắc 1 writer S3 được áp dụng xuyên suốt quá trình triển khai và kiểm thử.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 11).
- Báo cáo kiểm chứng thực tế: `docs/result/tuan11/dq_20261211.json`, `docs/result/tuan11/monitoring_20261211.json`, `docs/result/tuan11/verify_week11_20261211.json`.
- Hướng dẫn vận hành tuần 11: `docs/weekly/tuan11_chat_luong_giam_sat_kiem_thu.md`.
- Báo cáo LaTeX: `docs/report/tex/chuong3_trien_khai.tex` (`sec:trien-khai-dq`).

## 9. Conclusion

Phiên làm việc đã hoàn thành và kiểm chứng thực tế toàn bộ Tuần 11: hệ thống hiện có 4 bộ quy tắc kiểm tra chất lượng dữ liệu (28 quy tắc) ghi về `ops.dq_results`, hệ thống giám sát 7 nhóm chỉ số ghi về `ops.pipeline_metrics`, 16 bảng và 10 view trên Trino, 23 panel và 5 cảnh báo tự động trên Grafana, 7 Airflow DAG, cùng bộ kiểm thử tự động đạt **64/64 PASS**, sẵn sàng bước sang thực nghiệm đánh giá khả năng mở rộng ở Tuần 12–13.
