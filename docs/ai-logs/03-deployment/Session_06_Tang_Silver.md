# Session 06: Tầng Silver — Làm sạch, khử trùng lặp, watermark và chuẩn hóa VN_AQI (tuần 8)

## 1. Session Information

- **Date:** 2026-12-03 – 2026-12-06
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Xử lý và tổng hợp (tuần 8)
- **Topic:** Job Spark Structured Streaming P2 (`raw.telemetry` $\to$ `cleansed.telemetry` & `quarantine`), tác vụ batch kiểm tra Q7/Q8 (`cleansed_validate_batch`), bảng tham chiếu `ref.dim_station`, kiểm chứng tầng Silver và hoàn thiện mô-đun `VN_AQI`
- **Objective:** Hoàn thành toàn bộ công việc Tuần 8 theo `docs/plan/Ke_hoach_do_an_2.docx`, bảo đảm dữ liệu tầng Silver sạch, chuẩn hóa UTC, không trùng khóa `(station_id, event_time)`, xử lý dữ liệu đến trễ bằng watermark, cách ly bản ghi lỗi Q1–Q3 và gói quá trễ vào Quarantine, đồng thời tuân thủ chặt chẽ các quy tắc `VN_AQI` (Quyết định 1459/QĐ-TCMT) ở Chương 1 và Chương 2.

## 2. Problem Description

Sau khi hoàn thành Tuần 7 (tầng Bronze với bảng Delta `raw.telemetry`), Tuần 8 cần triển khai tầng Silver (`cleansed.telemetry`, `quarantine.telemetry_rejected`, `quarantine.telemetry_late`, `ref.dim_station`):
1. Chuẩn hóa kiểu dữ liệu và múi giờ UTC, giữ nồng độ theo đơn vị `µg/m³` khớp bảng ngưỡng `VN_AQI`.
2. Áp dụng đầy đủ 8 quy tắc chất lượng Q1–Q8 (Chương 2, Bảng `tab:quy-tac-silver`): tách Q1/Q2/Q3 sang `quarantine.telemetry_rejected`, gắn cờ `SUSPECT` cho Q4/Q7/Q8, đặt `null` và gắn `INVALID_PARTIAL` cho Q5, giữ `null` cho Q6.
3. Khử trùng lặp theo khóa `(station_id, event_time)` và tách gói trễ vượt watermark 10 phút sang `quarantine.telemetry_late` (cô lập ảnh hưởng của lệch đồng hồ dương Q4 lên watermark).
4. Rà soát `src/lakehouse/aqi.py` để khớp toàn bộ quy tắc tính `VN_AQI` theo Quyết định 1459/QĐ-TCMT (bao gồm quy tắc `o3_8h > 400 µg/m³`, `compute_daily_aqi`, `aqi_color`, hằng số đầy đủ).

## 3. Prompt / User Input

Các chỉ dẫn và phản hồi đóng góp trực tiếp của người dùng trong phiên:

1. **Yêu cầu triển khai bám sát thiết kế và chuẩn `VN_AQI`:**
   > Thực hiện triển khai tuần 8 theo kế hoạch (silver), chú ý thực hiện đúng theo các cách tính chỉ số AQI ... ở phần cơ sở lý thuyết và phân tích thiết kế. Sau đó giải thích ngắn gọn các việc đã làm.
2. **Phát hiện và báo lỗi dừng đột ngột khi chạy kiểm thử thực tế trên Docker (kèm ảnh chụp terminal):**
   > bị lỗi rồi, tôi chạy 2 lần đến đây đều dừng
   *(Dừng đột ngột ngay tại `tests/test_silver.py::test_batch_q7_spike_and_q8_stuck_idempotent`, dẫn tới việc rà soát và tái cấu trúc kế hoạch Catalyst để bỏ cửa sổ lồng nhau, gộp projection và bỏ self-join.)*
3. **Yêu cầu rà soát lại hướng dẫn thực hành và đặt nguyên tắc tối ưu trước khi viết mã:**
   > File .md tuần 8 có cần sửa lại hướng dẫn không, và chú ý sau này luôn tìm cách tối ưu trước khi viết
4. **Phản biện kiểm tra tính độc lập của bộ test khi tạm dừng dịch vụ streaming:**
   > nếu dừng bronze với silver thì test_bronze.py với test_silver.py không lỗi à
5. **Phát hiện bất thường từ kết quả Bước 6 trên dữ liệu thật (kèm ảnh chụp kết quả `q8_flagged: 3212 / 5220`):**
   > bước 6 bị vậy rồi
   *(Giúp phát hiện tỉ lệ báo giả Q8 ở tần suất cao S1/S2 tuần 6 và bổ sung tiêu chí thời lượng `stuck_min_duration_s: 140` kết hợp số mẫu tối thiểu.)*
6. **Chốt lưu trữ kết quả và chuẩn hóa cách ghi nhật ký các phiên sau:**
   > Giúp tôi thực hiện, sau này cập nhật vào các session thì cũng cập nhật lại luôn những prompt mang tính đóng góp

## 4. AI Response Summary

- **Hoàn thiện mô-đun `VN_AQI` (`src/lakehouse/aqi.py`, `tests/test_aqi.py`):**
  - Sửa `aqi_from_bp` cho `o3_8h` trả về `None` khi nồng độ `> 400 µg/m³` đúng theo Bảng 2 và quy tắc của Quyết định 1459/QĐ-TCMT; lọc giá trị âm ở `nowcast`.
  - Bổ sung `compute_daily_aqi`, `aqi_color`, `classify_completeness` và các hằng số phiên bản/ngưỡng đầy đủ (`VN_AQI_2019`, `0.75`, `6`, `18`).
- **Xây dựng gói `src/silver/` và `config/silver.yaml`:**
  - `config.py`: đọc YAML `config/silver.yaml`, kiểm tra phân vùng `(event_date, station_id)`, tham số watermark `600s`, dung sai lệch đồng hồ `300s`, miền vật lý 12 biến đo, ngưỡng Q7 và ngưỡng Q8 (`stuck_min_consecutive: 20`, `stuck_min_duration_s: 140`).
  - `reference.py`: khởi tạo và truy vấn bảng Delta `ref.dim_station` (SCD loại 2) từ `config/simulator.yaml` (xử lý `.strip()` tên quận và hỗ trợ mở rộng trạm `ST06+`).
  - `rules.py`: triển khai `split_and_clean_batch` (Q1–Q6 dùng `try_to_timestamp` an toàn dưới Spark 4.0 ANSI mode, watermark 10 phút bảo vệ khỏi Q4 dương, khử trùng trong lô, đánh dấu cờ Q5 trước khi gán `NULL` bằng `withColumns`) và `apply_batch_q7_q8` (thuần Spark SQL Window).
  - `pipeline.py`: streaming P2 dùng `foreachBatch` + Delta `MERGE` idempotent vào `cleansed.telemetry`, `quarantine.telemetry_rejected`, `quarantine.telemetry_late`, khôi phục watermark khi khởi động lại và chờ an toàn nếu `raw.telemetry` chưa sẵn sàng.
  - `validate_batch.py`: tác vụ batch `cleansed_validate_batch` quét cửa sổ (có đệm ngữ cảnh) và chỉ `MERGE` cập nhật các dòng thay đổi cờ/quy tắc.
  - `audit.py`: kiểm chứng toàn diện trùng khóa nghiệp vụ, trạm lạ, rò rỉ giá trị ngoài miền Q5, phân bố cờ chất lượng và số dòng sẵn sàng tính `VN_AQI`.
- **Tối ưu hóa sau phản hồi kiểm thử thực tế:**
  - Viết lại `apply_batch_q7_q8` chỉ dùng **1 phân vùng sắp xếp duy nhất** `(station_id, _et_ms)` theo mili-giây (`unix_millis`) với 2 pass `.select(...)` phẳng, loại bỏ hoàn toàn cửa sổ lồng nhau (`sum(lag(...))`) và 9 phân vùng động ở Q8, gộp các vòng lặp `.withColumn()` thành `.withColumns(...)`.
  - Tối ưu `run_validate_batch`: giữ sẵn `_old_flag`/`_old_rules` để bỏ self-join, `persist(StorageLevel.MEMORY_AND_DISK)` một lần, và gom 4 phép đếm vào 1 lệnh `.agg(...)` duy nhất.
  - Bổ sung tiêu chí thời lượng `stuck_min_duration_s: 140` (`rangeBetween(140s)` kết hợp `>= 20` mẫu) vào Q8 để không báo giả ở dữ liệu tần suất cao `1s` (S1) và `0,5s` (S2), đồng thời giảm `max_files_per_trigger` về `20` và `local_spark` driver memory trong `test_silver.py` về `768m`.
- **Công cụ vận hành, Docker, tài liệu và báo cáo:** thêm `scripts/ops/init_dim_station.py`, `scripts/ops/verify_silver.py`, dịch vụ `silver` trong `docker-compose.yml` (cổng UI `4042`), `tests/test_silver.py` (11 bài kiểm thử), `docs/weekly/tuan08_tang_silver.md`, cập nhật `README.md` và `docs/report/tex/chuong3_trien_khai.tex`.

## 5. Implementation / Verification

- **Kiểm tra cú pháp và cấu hình:** `python -m py_compile` trên toàn bộ mã nguồn mới/sửa và `docker compose config --quiet` đều trả mã thoát `0`.
- **Kiểm thử tự động trên Docker (`docker compose exec spark python -m pytest -v tests`, sau khi tạm dừng `bronze` và `silver`):** đạt **41/41 PASS** trong `98.74s` (`tests/test_aqi.py`: 7, `tests/test_bronze.py`: 8, `tests/test_silver.py`: 11, `tests/test_simulator.py`: 15), không còn hiện tượng treo/dừng ở `test_batch_q7_spike_and_q8_stuck_idempotent`.
- **Thực nghiệm Bước 6 (`python -m silver.validate_batch --config config/silver.yaml`):**
  - Lần chạy 1 (dọn cờ báo giả Q8 trên 5.220 dòng thật gồm cả dữ liệu S1/S2 cũ): `rows_scanned = 5220`, `q7_flagged = 20`, `q8_flagged = 30` (giảm từ `3212` xuống `30`), `rows_updated = 3182`.
  - Lần chạy 2 (kiểm tra idempotency): `rows_scanned = 5220`, `q7_flagged = 20`, `q8_flagged = 30`, `rows_updated = 0`.
- **Kiểm chứng tổng thể (`python scripts/ops/verify_silver.py --config config/silver.yaml`):**
  - Trả về mã thoát `0` (`KIEM CHUNG SILVER THANH CONG: du lieu sach, khong trung khoa, dat quy tac Q1-Q8.`).
  - `total_cleansed = 5220`, `distinct_business_keys = 5220`, `duplicate_business_keys = 0`, `unknown_stations_in_cleansed = 0`, `out_of_range_leaks = 0`, `invalid_quality_flags = 0`, phân vùng `['event_date', 'station_id']`, `137` file (`1.280.635` byte).
  - Phân bố cờ: `OK = 683`, `INVALID_PARTIAL = 5`, `SUSPECT = 4532` (gồm `Q4 = 4500` từ lô lịch sử `2026-11-29`, `Q7 = 20`, `Q8 = 30`); `quarantine.telemetry_rejected = 32166` (`Q3:UNKNOWN_STATION` từ các trạm S1/S2 tuần 6 khi `dim_station` cấu hình 5 trạm); `quarantine.telemetry_late = 0`; số dòng sẵn sàng tính `VN_AQI`: `688` (`688` có thông số bụi).
  - Sau khi hoàn tất đã khởi động lại `bronze` và `silver` (`docker compose start bronze silver`).

## 6. Results

- Mã nguồn và cấu hình Tuần 8: `config/silver.yaml`, `src/silver/` (`__init__.py`, `config.py`, `reference.py`, `rules.py`, `pipeline.py`, `validate_batch.py`, `audit.py`), cập nhật `src/lakehouse/aqi.py`, `scripts/ops/init_dim_station.py`, `scripts/ops/verify_silver.py`, `docker-compose.yml`.
- Bộ kiểm thử tự động đạt **41/41 PASS** (`tests/test_aqi.py`, `tests/test_bronze.py`, `tests/test_silver.py`, `tests/test_simulator.py`).
- Kết quả kiểm chứng tầng Silver lưu tại `docs/result/tuan8/verify_silver_20261206.json` (sao chép từ `data/reconcile/verify_silver_latest.json`).
- Tài liệu và báo cáo: `docs/weekly/tuan08_tang_silver.md`, `README.md` (Tuần 8: Hoàn thành), `docs/report/tex/chuong3_trien_khai.tex`, và nhật ký phiên này.

## 7. Human Contribution and Evaluation

- Định hướng triển khai Tuần 8 bám sát kế hoạch tổng thể và các công thức/ngưỡng `VN_AQI` trong Chương 1 và Chương 2.
- Thực thi trực tiếp kiểm thử trên Docker, phát hiện hai vấn đề thực tế quan trọng mà test đơn lẻ ban đầu chưa lộ ra: (1) container `spark` dừng đột ngột ở `test_batch_q7_spike_and_q8_stuck_idempotent` do quá tải Catalyst/bộ nhớ khi chạy song song, và (2) tỉ lệ báo giả Q8 (`3212/5220`) ở Bước 6 trên dữ liệu đa tần suất S1/S2 từ tuần 6.
- Đặt nguyên tắc thiết kế cho các tuần sau: luôn tìm cách tối ưu (giảm shuffle/stage, bỏ cửa sổ lồng nhau, cân đối RAM) trước khi viết mã; phản biện lại giả định tạm dừng dịch vụ khi chạy test; và yêu cầu lưu giữ đầy đủ các prompt mang tính đóng góp vào nhật ký phiên.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 8).
- Cơ sở lý thuyết và thiết kế: `docs/report/tex/chuong1_co_so_ly_thuyet.tex` (mục `sec:aqi`), `docs/report/tex/chuong2_phan_tich_thiet_ke.tex` (mục `sec:cleansed`, `sec:curated`), `docs/report/tex/chuong3_trien_khai.tex` (mục `sec:trien-khai-cleansed`).
- Kết quả kiểm chứng lưu trữ: `docs/result/tuan8/verify_silver_20261206.json`.
- Tài liệu hướng dẫn tuần 8: `docs/weekly/tuan08_tang_silver.md`.

## 9. Conclusion

Phiên làm việc đã hoàn thành trọn vẹn và kiểm chứng thực tế toàn bộ Tuần 8 (tầng Silver và chuẩn hóa `VN_AQI`): làm sạch, chuẩn hóa kiểu và múi giờ UTC, khử trùng lặp theo `(station_id, event_time)`, watermark 10 phút, cách ly bản ghi lỗi Q1–Q3 và gói quá trễ vào Quarantine, tối ưu batch Q7/Q8 theo thời lượng 140 giây + 20 mẫu, 41/41 bài kiểm thử đạt và `verify_silver.py` xác nhận `KIEM CHUNG SILVER THANH CONG` (kết quả lưu tại `docs/result/tuan8/`). Đồ án sẵn sàng chuyển sang Tuần 9 (tầng Gold: tính `VN_AQI` giờ/ngày, bảng fact/dim và điều phối).
