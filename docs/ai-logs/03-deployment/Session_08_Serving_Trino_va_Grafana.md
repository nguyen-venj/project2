# Session 08: Lớp Phục vụ SQL (Trino), Dashboard và Cảnh báo trên Grafana (tuần 10)

## 1. Session Information

- **Date:** 2026-12-10
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Xử lý và tổng hợp — Phục vụ và trực quan hóa (tuần 10)
- **Topic:** Query engine Trino trên Delta Lake/SILO S3, 8 view `serving.aq.*`, Grafana + plugin `trino-datasource`, dashboard 4 nhóm và 3 quy tắc cảnh báo
- **Objective:** Hoàn thành trọn vẹn Tuần 10 theo `docs/plan/Ke_hoach_do_an_2.docx`, Chương 2 (`sec:van-hanh`) và Chương 3 (`sec:trien-khai-serving`), bảo đảm người dùng truy vấn SQL trực tiếp trên lakehouse, xem được dashboard trực quan với bản đồ 5 quận theo chuẩn `VN_AQI` và nhận cảnh báo hoạt động thực tế.

## 2. Problem Description

Sau khi hoàn thành Tuần 9 (tầng Gold, vùng Reference và điều phối Apache Airflow), hệ thống cần triển khai lớp Serving ở Tuần 10:
1. Cài đặt **Trino** kết nối trực tiếp tới các bảng Delta Lake lưu trên kho S3 (SILO) mà không phải sao chép dữ liệu sang CSDL trung gian, đăng ký đầy đủ 14 bảng thuộc các vùng Raw, Cleansed, Quarantine, Reference, Curated và Ops, đồng thời tạo các view phục vụ phân tích.
2. Cài đặt **Grafana** kết nối Trino làm nguồn dữ liệu, tự động provisioning dashboard gồm 4 nhóm thông tin (bản đồ 5 quận tô 6 màu chuẩn `VN_AQI` QĐ 1459/QĐ-TCMT, diễn biến AQI giờ/ngày & nồng độ bụi đối chiếu thời tiết, bảng xếp hạng/so sánh trạm & quận, bảng chất lượng dữ liệu Q1–Q8 & tình trạng vận hành pipeline).
3. Thiết lập 3 quy tắc cảnh báo hoạt động thực tế (`VN_AQI` giờ >= 101, trạm mất kết nối > 5 phút, độ trễ đầu - cuối AQI giờ > 20 phút), kèm kiểm thử tự động (`pytest`) và kiểm chứng đầu-cuối (`verify_serving.py`).

## 3. Prompt / User Input

Các chỉ dẫn của người dùng trong phiên:

1. **Yêu cầu triển khai Tuần 10 theo kế hoạch:**
   > Thực hiện triển khai kế hoạch tuần 10
2. **Đánh giá mức độ đáp ứng thiết kế và yêu cầu tinh chỉnh dashboard:**
   > Các kiểm thử đã thành công chưa, cần lưu ý thêm điều gì? Dashboard này đã đáp ứng hết các yêu cầu của phần phân tích thiết kế chưa?
3. **Yêu cầu nâng cấp độ hài hòa màu sắc, bộ lọc và thẻ KPI:**
   > Thực hiện điều đó, kiểm tra thêm màu nền, độ hài hòa màu sắc, có thể thêm các filter hay card cho chuyên nghiệp

## 4. AI Response Summary

- **Thiết kế và cấu hình Trino 476 (`docker/trino/etc/`):**
  - Xử lý đặc thù tương thích Trino 476 (chạy Java 24): dùng cờ `-XX:PerBytecodeRecompilationCutoff=10000`, bỏ thuộc tính đã loại bỏ `query.max-total-memory-per-node`, dùng `fs.native-s3.enabled=true` (thay cho `fs.s3.enabled`) để kết nối tới SILO S3.
  - Vì connector `delta_lake` của Trino không hỗ trợ `CREATE VIEW`, đã tách 2 catalog dùng file-based metastore trên prefix riêng `s3://lakehouse/_trino_metastore/` (tuân thủ quy tắc 1 writer S3, không ghi chạm vào `_delta_log`): `delta` (`delta_lake`) đọc 14 bảng Delta và `serving` (`hive`) lưu bền vững 8 view `serving.aq.*`.
  - Khi chạy đồng thời cả 10 container trên VM WSL2 có trần `3,689 GiB` RAM gây nghẽn Docker Engine (HTTP 500), đã tinh gọn heap Trino xuống `-Xmx512m` (`query.max-memory=192MB`, `query.max-total-memory=256MB`), tắt `GF_PLUGINS_PREINSTALL_DISABLED` của Grafana để giảm tải nền, và xác lập chế độ vận hành mượt mà (~`2,41 GiB / 3,689 GiB` khi chạy đồng thời `silo`, `mosquitto`, `kafka`, `bridge`, `bronze`, `silver`, `trino`, `grafana`, `spark`, tạm dừng `airflow` khi không kích hoạt DAG batch).
- **Gói phục vụ Python & CLI (`config/serving.yaml`, `src/serving/`, `scripts/ops/`):**
  - Viết `TrinoClient` thuần stdlib gọi REST API `/v1/statement` và `/v1/info`, `sql_catalog.py` sinh DDL cho 6 schema Delta + `serving.aq` + `CALL delta.system.register_table` cho 14 bảng + 8 view (`v_station_latest_aqi`, `v_district_latest_aqi`, `v_hourly_aqi_trend`, `v_daily_aqi_trend`, `v_station_ranking`, `v_data_quality_summary`, `v_pipeline_health`, `v_ops_run_summary`).
  - Viết `bootstrap.py` (`scripts/ops/init_serving.py`) và `audit.py` (`scripts/ops/verify_serving.py`) kiểm chứng toàn diện cả Trino lẫn Grafana API.
- **Grafana 11.6.0 + `trino-datasource v1.5.1` (`docker/grafana/`):**
  - Đóng gói Dockerfile cài sẵn `trino-datasource v1.5.1`; kiểm chứng trực tiếp định dạng payload của plugin (`rawSQL`, `format: 0` cho `graph`, `format: 1` cho `table`, macro `$__timeFilter(time_utc)` và biểu thức `__expr__` `threshold` tự tách nhãn `station_id`).
  - Provisioning datasource `trino-lakehouse`, dashboard `lakehouse-aq-overview` (21 panel gồm 4 bộ lọc `Trạm`/`Quận`/`Mức đầy đủ`/`Mức VN_AQI`, 5 thẻ KPI tổng quan, Geomap 5 quận nền Carto tự động tối/sáng tô 6 màu chuẩn `VN_AQI`, diễn biến giờ/ngày, biểu đồ đối chiếu Thời tiết với `VN_AQI` giờ trục kép, bảng xếp hạng trạm/quận gắn màu trạng thái chữ hài hòa, chất lượng dữ liệu và vận hành), và 3 quy tắc cảnh báo trong `alert_rules.yaml`.

## 5. Implementation / Verification

- **Kiểm tra cấu hình và cú pháp:** `docker compose config --quiet` và `python -m py_compile` cho toàn bộ `src/serving/*.py` và `scripts/ops/*_serving.py` đều trả mã thoát `0`.
- **Khởi tạo bảng và view trên Trino (`init_serving.py`):** Trino `476` đăng ký mới `14/14` bảng Delta (`raw.telemetry`, `cleansed.telemetry`, `quarantine.telemetry_rejected`, `quarantine.telemetry_late`, 5 bảng `ref.*`, 4 bảng `curated.*`, `ops.pipeline_run_log`) và tạo đủ `8/8` view `serving.aq.*`.
- **Kiểm chứng truy vấn live từng panel dashboard trên Grafana (`/api/ds/query`):** Toàn bộ 4 truy vấn biến lọc và 17 truy vấn panel (gồm 5 thẻ KPI + 12 panel nội dung) trả dữ liệu không rỗng trong `67,93 ms`–`412,17 ms`.
- **Kiểm chứng đầu-cuối (`scripts/ops/verify_serving.py`):** Trả mã thoát `0` (`KIEM CHUNG SERVING THANH CONG`):
  - **Trino 476:** `starting = false`, `14/14` bảng có dữ liệu (`raw.telemetry = 228.489`, `cleansed.telemetry = 98.820`, `quarantine.telemetry_rejected = 32.166`, `quarantine.telemetry_late = 191.008`, `fact_aq_hourly = 143`, `agg_district_hourly = 143`, `fact_aq_daily = 20`, `agg_district_daily = 20`, `ops.pipeline_run_log = 14`), `8/8` view truy vấn nhanh (`55,38 ms`–`392,37 ms`), `5/5` trạm có tọa độ Hà Nội và `VN_AQI` (`ST01 = 96`, `ST02 = 88`, `ST03 = 123`, `ST04 = 109`, `ST05 = 90`).
  - **Grafana 11.6.0:** `database = ok`, `datasource_health = OK`, `dashboard_panels_count = 21`, `ds_query_rows = 5`, `ds_query_error = null`, `3/3` quy tắc cảnh báo đều có `health = ok`, `lastError = null`; cụ thể `aq-high-hourly-aqi` đánh giá chính xác theo từng trạm (`ST03 = 123` và `ST04 = 109` ở trạng thái `Alerting`, `ST01`/`ST02`/`ST05` ở trạng thái `Normal`), `aq-station-offline-5m` và `aq-hourly-latency-high` phát hiện đúng trạng thái dữ liệu lịch sử (`Alerting` trên 5 trạm).
- **Kiểm thử tự động (`docker exec spark python -m pytest -v tests`):** Đạt **57/57 PASS** trong `277,44s` (`test_aqi.py`: 7, `test_bronze.py`: 8, `test_gold.py`: 11, `test_serving.py`: 5, `test_silver.py`: 11, `test_simulator.py`: 15).
- **Kiểm tra trạng thái và RAM sau khi bật lại streaming (`bronze`, `silver`):** 9 container đang chạy (`grafana` `93,7 MiB`, `trino` `761,1 MiB`, `silver` `671,5 MiB`, `bronze` `574,8 MiB`, `kafka` `202,1 MiB`, `silo` `89,3 MiB`, `spark` `12,3 MiB`, `bridge` `3,5 MiB`, `mosquitto` `0,9 MiB` — tổng ~`2,41 GiB / 3,689 GiB`), cả `http://localhost:8081/v1/info` và `http://localhost:3000/api/health` phản hồi bình thường.

## 6. Results

- Mã nguồn và cấu hình Tuần 10: `config/serving.yaml`, `docker/trino/etc/` (`node.properties`, `jvm.config`, `config.properties`, `catalog/delta.properties`, `catalog/serving.properties`), `docker/grafana/` (`Dockerfile`, `provisioning/`, `dashboards/air_quality_lakehouse.json`), `src/serving/` (`__init__.py`, `config.py`, `trino_client.py`, `sql_catalog.py`, `bootstrap.py`, `audit.py`), `scripts/ops/init_serving.py`, `scripts/ops/verify_serving.py`, `tests/test_serving.py`, `docker-compose.yml`, `.env.example`.
- Bộ kiểm thử tự động đạt **57/57 PASS**.
- Báo cáo kiểm chứng lưu tại `docs/result/tuan10/verify_serving_20261210.json`.
- Tài liệu và báo cáo: `docs/weekly/tuan10_serving_trino_grafana.md`, `README.md`, `docs/report/tex/chuong3_trien_khai.tex` và nhật ký phiên này.

## 7. Human Contribution and Evaluation

- Giao nhiệm vụ triển khai Tuần 10 theo đúng kế hoạch tổng thể (`Ke_hoach_do_an_2.docx`) và thiết kế hệ thống ở Chương 2–3.
- Sau khi hoàn thành phiên làm việc, người dùng trực tiếp mở Grafana tại `http://localhost:3000` và Trino Web UI tại `http://localhost:8081` để đánh giá trực quan bản đồ 5 quận, biểu đồ diễn biến AQI và danh sách cảnh báo.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 10).
- Thiết kế và triển khai: `docs/report/tex/chuong2_phan_tich_thiet_ke.tex` (`sec:van-hanh`), `docs/report/tex/chuong3_trien_khai.tex` (`tab:dich-vu`, `sec:trien-khai-serving`).
- Kết quả kiểm chứng lưu trữ: `docs/result/tuan10/verify_serving_20261210.json`.
- Tài liệu hướng dẫn tuần 10: `docs/weekly/tuan10_serving_trino_grafana.md`.

## 9. Conclusion

Phiên làm việc đã hoàn thành và kiểm chứng thực tế toàn bộ Tuần 10 (Lớp phục vụ SQL bằng Trino 476, Dashboard và Cảnh báo trên Grafana 11.6.0): 14 bảng Delta Lake được đăng ký trực tiếp trên SILO S3 kèm 8 view `serving.aq.*`, dashboard tự động provisioning 21 panel (4 bộ lọc, 5 thẻ KPI, bản đồ 5 quận theo 6 màu chuẩn `VN_AQI`, diễn biến giờ/ngày, đối chiếu Thời tiết với `VN_AQI` giờ trục kép, bảng xếp hạng trạm/quận, chất lượng dữ liệu và vận hành), 3 quy tắc cảnh báo đánh giá thực tế không lỗi, và `57/57` bài kiểm thử `pytest` đạt 100%. Hệ thống sẵn sàng chuyển sang Tuần 11 (Chất lượng dữ liệu, giám sát và kiểm thử nâng cao).
