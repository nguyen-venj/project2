# Session 07: Tầng Gold và Điều phối Apache Airflow (tuần 9)

## 1. Session Information

- **Date:** 2026-12-06 – 2026-12-09
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Xử lý và tổng hợp (tuần 9)
- **Topic:** Vùng Reference (5 bảng chiều), vùng Curated (`fact_aq_hourly`, `fact_aq_daily`, `agg_district_hourly`, `agg_district_daily`), vùng Ops (`ops.pipeline_run_log`), các pipeline P3–P6 và điều phối bằng Apache Airflow
- **Objective:** Hoàn thành trọn vẹn Tuần 9 theo `docs/plan/Ke_hoach_do_an_2.docx`, Chương 2 (`sec:curated`, `sec:van-hanh`, Bảng `tab:dim`, `tab:pipeline-con`, `tab:dag`) và Chương 3 (`sec:trien-khai-curated`), bảo đảm luồng MVP đầu–cuối chạy ổn định và được kiểm chứng thực tế trên Docker Desktop.

## 2. Problem Description

Sau khi hoàn thành Tuần 8 (tầng Silver với dữ liệu sạch ở `cleansed.telemetry`), Tuần 9 cần triển khai tầng Gold và điều phối batch:
1. Khởi tạo đầy đủ 5 bảng vùng Reference (`ref.dim_station`, `ref.dim_district`, `ref.dim_time`, `ref.dim_date`, `ref.dim_aqi_breakpoint`).
2. Xây dựng các pipeline batch: P3 (`curated_hourly`: Nowcast 12h, `VN_AQI` giờ, xu hướng 1h/3h, tổng hợp quận trên nồng độ trước khi tính AQI), P4 (`curated_daily`: trung bình 24h bụi, 1h max khí, rolling 8h `O3` xuyên đêm đọc thêm 7 giờ ngày trước, bỏ `O3 8h > 400 µg/m³`, `VN_AQI` ngày, xu hướng 1d/7d, tổng hợp quận), P5 (`late_reprocess`: bù gói trễ từ `quarantine.telemetry_late` vào `cleansed` và tính lại P3/P4), P6 (`table_maintenance`: Delta `OPTIMIZE` compaction và `VACUUM`), cùng nhật ký `ops.pipeline_run_log`.
3. Tích hợp Apache Airflow vào `docker-compose.yml` với 6 DAG khớp Bảng `tab:dag`, tuân thủ quy tắc 1 writer trên S3/SILO và vận hành bền vững trong giới hạn RAM WSL2 thực tế (~3,7 GiB).

## 3. Prompt / User Input

Các chỉ dẫn, câu hỏi và phản hồi đóng góp trực tiếp của người dùng trong phiên:

1. **Yêu cầu triển khai Tuần 9 theo kế hoạch:**
   > Thực hiện triển khai tuần 9 theo kế hoạch đã vạch ra
2. **Phát hiện và báo lỗi thực tế khi chạy Bước 5 trên Airflow (kèm ảnh chụp terminal `curated_daily.compute_daily` thất bại):**
   > Chạy bước 5 thì như này
   *(Dẫn tới việc đo `docker stats`, phát hiện trần WSL2 chỉ `3,689 GiB` khiến `bronze`/`silver` bị OOM-kill và tối ưu lại cấu hình RAM + `pause_containers=("bronze", "silver")` trên toàn bộ 6 DAG.)*
3. **Yêu cầu kiểm tra kết quả Bước 6 sau khi tự chạy lại:**
   > Kiểm tra xem b6 ok chưa
4. **Phản biện trực quan về tham số ngày chạy trên Airflow:**
   > Nay là ngày khác rồi, chạy theo air flow ngày trước đó thì không có gì là phải
   *(Giúp làm rõ sự khác biệt giữa chế độ `manual` và `scheduled` trong hướng dẫn `tuan09_tang_gold.md` và cập nhật ví dụ ngày chạy trực quan.)*
5. **Yêu cầu đối soát log sau khi hoàn tất Bước 5 và Bước 6:**
   > Tôi đã chạy xong bước 5 và bước 6, check log kiểm tra
   *(Giúp phát hiện thêm lỗi `failOnDataLoss` của `bronze` do Kafka hết hạn retention 7 ngày ở phân đoạn 3–4, từ đó dọn checkpoint cũ, xả đủ 191.008 bản ghi và hoàn tất kiểm chứng Gold có đầy đủ `VN_AQI` hợp lệ.)*

## 4. AI Response Summary

- **Cấu hình và hàm dùng chung (`config/gold.yaml`, `src/gold/config.py`, `src/lakehouse/aqi.py`):**
  - Bổ sung `AQI_STANDARD_KEY = 1`, `round_sub_aqi`, `classify_aqi_trend` vào `src/lakehouse/aqi.py`.
  - Tạo `config/gold.yaml` và `src/gold/config.py` quản lý đường dẫn 5 bảng Reference, 4 bảng Curated, `ops/pipeline_run_log`, ngưỡng quy ước (`hourly_min_valid_ratio: 0.75`, `rolling_8h_min_hours: 6`, `daily_min_hours: 18`) và danh sách 9 bảng bảo trì P6.
- **Vùng Reference & Ops (`src/gold/reference.py`, `src/gold/ops_log.py`, `scripts/ops/init_reference.py`):**
  - Sinh đầy đủ 5 bảng chiều (`dim_station` SCD2, `dim_district`, `dim_time` 24 khung giờ kết thúc `01:00..00:00`, `dim_date` 1.095 ngày kèm mùa Hà Nội, `dim_aqi_breakpoint` 56 dòng chuẩn `VN_AQI_2019`), khai báo tường minh `StructType` an toàn dưới Spark 4.0 ANSI mode.
- **Các pipeline P3–P6 và kiểm chứng (`src/gold/hourly.py`, `daily.py`, `reprocess.py`, `maintenance.py`, `audit.py`, `scripts/ops/verify_gold.py`):**
  - P3 dùng single-pass Spark SQL `.groupBy(...).agg(...)` tính đồng thời số mẫu hợp lệ, trung bình nồng độ và hướng gió vector trọng số tốc độ gió; tính Nowcast 12h và `VN_AQI` giờ (`ROUND_HALF_UP`), tính trung bình nồng độ quận trước khi quy đổi `VN_AQI` quận, ghi Delta `MERGE` idempotent.
  - P4 đọc thêm phân vùng ngày liền trước để lấy 7 giờ cuối phục vụ cửa sổ trượt 8h `O3` xuyên qua nửa đêm và xử lý đúng quy tắc bỏ `O3 8h > 400 µg/m³`.
  - P5 lọc chống trùng qua `left_anti` + `persist(StorageLevel.MEMORY_AND_DISK)` + 1 lệnh `.agg(...)`, nạp gói trễ không gắn nhầm Q4, chạy lại Q7/Q8 và tính lại P3 (kèm 11 giờ tiếp theo cho Nowcast) cùng P4.
  - P6 thực hiện `OPTIMIZE` trên các bảng Delta và ghi thống kê số file/dung lượng trước-sau; `audit.py` và `verify_gold.py` kiểm chứng toàn vẹn Reference, Curated và Ops.
- **Điều phối Apache Airflow và tối ưu thực tế trên WSL2 3,69 GiB RAM (`docker/airflow/`, `airflow/dags/`, `docker-compose.yml`):**
  - Dùng `apache/airflow:2.10.5-python3.11` với `SequentialExecutor`, SQLite, `AIRFLOW__WEBSERVER__WORKERS=1`, `AIRFLOW__SCHEDULER__PARSING_PROCESSES=1` và Docker Python SDK (`docker_runner.py`).
  - Sau khi phát hiện giới hạn RAM thực tế của WSL2 là `3,689 GiB`, đã hạ `KAFKA_HEAP_OPTS="-Xmx512m -Xms256m"`, đặt `SPARK_MASTER="local[1]"`, `SPARK_DRIVER_MEMORY="512m"` cho `bronze`/`silver`, `"768m"` cho `spark`, và cấu hình toàn bộ 6 DAG dùng `pause_containers=("bronze", "silver")` để luôn chỉ chạy 1 JVM Spark khi thực thi batch.
  - Xử lý sự cố `failOnDataLoss` khi phân đoạn `3` và `4` của Kafka hết hạn retention 7 ngày bằng cách xóa checkpoint cũ `_checkpoints/raw/telemetry` qua S3 API, xả sạch 191.008 bản ghi từ Kafka qua Bronze → Silver → Airflow P5/P3/P4/P6.

## 5. Implementation / Verification

- **Kiểm tra cú pháp và cấu hình:** `python -m py_compile` và `docker compose config --quiet` đều trả mã thoát `0`.
- **Dựng container và Airflow DAG:** `docker compose up -d --build` chạy ổn định toàn bộ dịch vụ (`airflow` `healthy` cổng `8080`, `kafka` `healthy`); `airflow dags list` nhận đủ `6/6` DAG, `airflow dags list-import-errors` trả `No data found`.
- **Kiểm thử tự động trong `spark` (`docker compose exec spark python -m pytest -v tests`):** đạt **52/52 PASS** trong `241.06s` (`test_aqi.py`: 7, `test_bronze.py`: 8, `test_gold.py`: 11, `test_silver.py`: 11, `test_simulator.py`: 15).
- **Kiểm chứng luồng MVP đầu–cuối trên dữ liệu S0 26 giờ (chu kỳ gốc 5 giây):**
  - Xả Kafka → Bronze (`ingestion.bronze --available-now`): `191.008` bản ghi (tốc độ lên đến `8.665` dòng/giây, `1m27s`).
  - Xả Bronze → Silver (`silver.pipeline --available-now`): định tuyến đủ `191.008` bản ghi lịch sử sang `quarantine/telemetry_late` (`1m25s`).
  - Chạy qua Airflow `airflow dags test late_reprocess 2026-12-09`: `status = SUCCESS`, `late_inserted = 93.600` (khử trùng từ 2 lượt chạy), `q7_flagged = 521`, `q8_flagged = 8.421`, `station_hours_written = 133`, `station_days_written = 15` (`2m30s`).
  - Chạy tiếp qua Airflow `curated_hourly`, `curated_daily` và `table_maintenance`: cả 3 DAG đạt `SUCCESS`, `table_maintenance` tối ưu `9/9` bảng Delta (`raw/telemetry`: `105 -> 60` file, `quarantine/telemetry_late`: `3 -> 1` file, `ops/pipeline_run_log`: `6 -> 1` file).
- **Kiểm chứng tổng thể (`verify_gold.py` và `verify_silver.py`):**
  - `verify_gold.py` trả mã thoát `0` (`KIEM CHUNG GOLD THANH CONG`): `reference_ok = true` (`dim_station=5`, `dim_district=5`, `dim_time=24`, `dim_date=1095`, `dim_aqi_breakpoint=56`); `fact_aq_hourly = 143` dòng (`121` dòng có `VN_AQI` hợp lệ, `118 COMPLETE`, `3 PARTIAL`, `22 INSUFFICIENT`, xu hướng `27 INCREASING / 60 STABLE / 27 DECREASING / 29 NULL`, `0` trùng khóa, `0` lỗi nhất quán); `agg_district_hourly = 143`; `fact_aq_daily = 20` (`5` ngày `VALID` cho 5 trạm); `agg_district_daily = 20`; `ops.pipeline_run_log = 14` dòng.
  - `verify_silver.py` trả mã thoát `0` (`KIEM CHUNG SILVER THANH CONG`): `total_cleansed = 98.820`, `distinct_business_keys = 98.820`, `duplicate_business_keys = 0`, `out_of_range_leaks = 0`, `unknown_stations_in_cleansed = 0`, `aqi_eligible_rows = 85.393`.
  - Toàn bộ container (`silo`, `mosquitto`, `kafka`, `bridge`, `bronze`, `silver`, `spark`, `airflow`) được bật lại ở trạng thái `Up`.

## 6. Results

- Mã nguồn và cấu hình Tuần 9: `config/gold.yaml`, `src/gold/` (`__init__.py`, `config.py`, `reference.py`, `ops_log.py`, `hourly.py`, `daily.py`, `reprocess.py`, `maintenance.py`, `audit.py`), cập nhật `src/lakehouse/aqi.py`, `scripts/ops/init_reference.py`, `scripts/ops/verify_gold.py`, `docker/airflow/` (`Dockerfile`, `entrypoint.sh`), `airflow/dags/` (`.airflowignore`, `docker_runner.py`, 6 DAG), `docker-compose.yml`, `.env.example`.
- Bộ kiểm thử tự động đạt **52/52 PASS** (`tests/test_gold.py` gồm 11 ca kiểm thử mới).
- Kết quả kiểm chứng tầng Gold lưu tại `docs/result/tuan9/verify_gold_20261209.json` (sao chép từ `data/reconcile/verify_gold_latest.json`).
- Tài liệu và báo cáo: `docs/weekly/tuan09_tang_gold.md`, `README.md` (Tuần 9: Hoàn thành), `docs/report/tex/chuong3_trien_khai.tex`, và nhật ký phiên này.

## 7. Human Contribution and Evaluation

- Định hướng triển khai Tuần 9 bám sát kế hoạch tổng thể (`Ke_hoach_do_an_2.docx`) và thiết kế chi tiết ở Chương 2–3.
- Thực thi trực tiếp các bước kiểm chứng trên Docker Desktop, phát hiện lỗi chạy DAG Bước 5, đặt câu hỏi làm rõ tài khoản Airflow và tham số ngày chạy, từ đó giúp tìm ra hai vấn đề vận hành quan trọng (trần RAM WSL2 `3,689 GiB` và hết hạn retention 7 ngày trên phân đoạn Kafka không dùng tới) để tối ưu hệ thống chạy ổn định hoàn toàn.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 9).
- Thiết kế và triển khai: `docs/report/tex/chuong2_phan_tich_thiet_ke.tex` (`sec:curated`, `sec:van-hanh`, `tab:dim`, `tab:pipeline-con`, `tab:dag`), `docs/report/tex/chuong3_trien_khai.tex` (`sec:trien-khai-curated`).
- Kết quả kiểm chứng lưu trữ: `docs/result/tuan9/verify_gold_20261209.json`.
- Tài liệu hướng dẫn tuần 9: `docs/weekly/tuan09_tang_gold.md`.

## 9. Conclusion

Phiên làm việc đã hoàn thành trọn vẹn và kiểm chứng thực tế toàn bộ Tuần 9 (tầng Gold và điều phối Apache Airflow): 5 bảng Reference, 4 bảng Curated (`fact_aq_hourly`, `agg_district_hourly`, `fact_aq_daily`, `agg_district_daily`), `ops.pipeline_run_log`, 6 DAG Airflow tuân thủ quy tắc 1 writer S3 và giới hạn RAM WSL2, `52/52` bài kiểm thử đạt và `verify_gold.py` / `verify_silver.py` xác nhận toàn vẹn dữ liệu trên 98.820 bản ghi sạch với đầy đủ `VN_AQI` giờ (`121` dòng hợp lệ) và `VN_AQI` ngày (`5` trạm hợp lệ), kết quả lưu tại `docs/result/tuan9/verify_gold_20261209.json`. Đồ án sẵn sàng chuyển sang Tuần 10 (Serving, Trino, Grafana và cảnh báo).
