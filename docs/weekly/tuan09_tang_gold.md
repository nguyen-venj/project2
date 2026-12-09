# Tuần 9: Tầng Gold và Điều phối (Curated, Reference, Ops & Apache Airflow)

Mục tiêu theo kế hoạch (`docs/plan/Ke_hoach_do_an_2.docx`) và Chương 2–3: khởi tạo đầy đủ 5 bảng vùng Reference, tính `VN_AQI` giờ (Nowcast 12h) và `VN_AQI` ngày theo Quyết định 1459/QĐ-TCMT, tổng hợp theo trạm và theo quận (tính trung bình nồng độ trước khi quy đổi AQI), bổ sung các chỉ số xu hướng (`aqi_delta_1h`, `aqi_ma_3h`, `aqi_trend`, `aqi_delta_1d`, `aqi_ma_7d`), pipeline bù dữ liệu trễ (P5), compaction (P6), nhật ký chạy `ops.pipeline_run_log`, và điều phối tự động qua Apache Airflow.

## 1. Các thành phần mới và cập nhật

```
config/gold.yaml                    # cấu hình vùng Reference, Curated, Ops và bảo trì P6
src/lakehouse/aqi.py                # bổ sung AQI_STANDARD_KEY, round_sub_aqi, classify_aqi_trend
src/gold/
  __init__.py                       # export các thành phần gói gold
  config.py                         # đọc YAML cấu hình Gold, tính expected_count theo chu kỳ
  reference.py                      # quản lý 5 bảng ref.* (dim_station, dim_district, dim_time, dim_date, dim_aqi_breakpoint)
  ops_log.py                        # ghi nhật ký thực thi vào bảng Delta ops/pipeline_run_log
  hourly.py                         # pipeline P3: single-pass agg, Nowcast 12h, VN_AQI giờ, xu hướng, quận
  daily.py                          # pipeline P4: 24h bụi, 1h max khí, rolling 8h O3 xuyên đêm, VN_AQI ngày, quận
  reprocess.py                      # pipeline P5: bù gói trễ từ quarantine/telemetry_late và tái tính P3/P4
  maintenance.py                    # pipeline P6: Delta OPTIMIZE (compaction) và tùy chọn VACUUM
  audit.py                          # kiểm chứng chất lượng và tính nhất quán tầng Gold
scripts/ops/init_reference.py       # CLI khởi tạo 5 bảng Reference
scripts/ops/verify_gold.py          # CLI kiểm chứng tầng Gold và xuất báo cáo JSON
docker/airflow/
  Dockerfile                        # image apache/airflow:2.10.5-python3.11 + gosu + docker SDK
  entrypoint.sh                     # gắn quyền docker.sock, migrate SQLite DB, tạo tài khoản admin
airflow/dags/
  .airflowignore                    # bỏ qua docker_runner.py và __pycache__ khi quét DAG
  docker_runner.py                  # gọi container spark qua Docker SDK, tự động dừng/bật lại container ghi S3
  dag_dq_raw_reconcile.py           # DAG 1/6: đối soát Raw mỗi giờ
  dag_cleansed_validate_batch.py    # DAG 2/6: kiểm tra Q7/Q8 tầng Silver mỗi giờ
  dag_curated_hourly.py             # DAG 3/6: tổng hợp giờ P3 mỗi giờ (trễ 15 phút)
  dag_curated_daily.py              # DAG 4/6: tổng hợp ngày P4 hằng ngày (00:30 UTC+7)
  dag_late_reprocess.py             # DAG 5/6: bù gói trễ P5 hằng ngày (02:00 UTC+7)
  dag_table_maintenance.py          # DAG 6/6: compaction P6 hằng ngày (03:00 UTC+7)
tests/test_gold.py                  # 11 bài kiểm thử tự động (6 thuần Python + 5 Spark/Delta cục bộ)
docker-compose.yml                  # thêm dịch vụ "airflow" (cổng 8080) và tối ưu RAM 16 GB
.env.example                        # bổ sung AIRFLOW_ADMIN_USER, AIRFLOW_ADMIN_PASSWORD
```

## 2. Các bước thực hiện (Windows PowerShell)

**Bước 1. Khởi động Docker Desktop và dựng môi trường có dịch vụ `airflow`:**

```powershell
docker compose up -d --build
docker compose ps -a
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags list-import-errors
```

Kết quả mong đợi: các dịch vụ `silo`, `mosquitto`, `kafka` (`healthy`), `spark`, `bridge`, `bronze`, `silver` và `airflow` (`healthy`) ở trạng thái `Up`; Airflow nhận đủ 6 DAG và `list-import-errors` không báo lỗi. Giao diện Airflow UI truy cập tại `http://localhost:8080` (mặc định `admin` / `admin` theo `.env.example`).

**Bước 2. Chạy toàn bộ bộ kiểm thử tự động:**

> **Lưu ý giới hạn RAM (16 GB):** Trong lúc chạy toàn bộ `pytest`, hãy tạm dừng `bronze` và `silver` (và có thể tạm dừng thêm `airflow` nếu máy đang mở nhiều ứng dụng) để tránh nhiều JVM Spark và tiến trình Python tranh chấp RAM cùng lúc, sau đó bật lại:

```powershell
docker compose stop bronze silver
docker compose exec spark python -m pytest -v tests
docker compose start bronze silver
```

Trong `spark`, toàn bộ 52 bài kiểm thử (`test_aqi.py`, `test_bronze.py`, `test_gold.py`, `test_silver.py`, `test_simulator.py`) phải đạt 100%.

**Bước 3. Khởi tạo 5 bảng chiều vùng Reference:**

```powershell
docker compose exec spark python scripts/ops/init_reference.py --config config/gold.yaml
```

**Bước 4. Sinh dữ liệu S0 đủ > 24 giờ ở chu kỳ gốc 5 giây để có đủ dữ liệu giờ và ngày (`COMPLETE`):**

```powershell
docker compose run --rm simulator `
  --stations 5 --interval 5 --duration 93600 `
  --start-time 2026-12-04T15:00:00Z --speedup 600
```

Đợi `bronze` và `silver` xử lý hết các gói vừa gửi (`docker compose logs silver --tail 20`). Các gói lịch sử vượt watermark hiện tại sẽ tự động được tách vào `quarantine/telemetry_late` để P5 xử lý.

**Bước 5. Chạy và kiểm chứng điều phối qua Apache Airflow:**

> **Quy tắc một writer trên S3 (SILO) và giới hạn RAM WSL2 (~3,7 GiB):** Airflow chạy với `SequentialExecutor` (`PARALLELISM=1`) để chỉ thực thi tối đa một job batch Spark tại một thời điểm. Toàn bộ 6 DAG đều sử dụng `docker_runner.run_in_spark(..., pause_containers=("bronze", "silver"))` để tự động tạm dừng `bronze` và `silver` trước khi chạy Spark batch và tự động khởi động lại trong khối `finally` — vừa bảo vệ quy tắc 1 writer trên S3 vừa đảm bảo trên máy WSL2 ~3,7 GiB luôn chỉ có duy nhất 1 JVM Spark hoạt động.
>
> **Lưu ý về tham số ngày khi chạy `airflow dags test`:** ở chế độ thủ công (`airflow dags test` hoặc bấm **Trigger DAG** trên UI không truyền `--conf`), các DAG tự động quét toàn bộ dữ liệu hiện có trong Silver/Quarantine (không lọc theo ngày truyền vào; chỉ khi chạy theo lịch `scheduled` mới lọc theo cửa sổ `logical_date`). Bạn nên truyền ngày hiện tại (ví dụ `2026-12-09`) cho trực quan.

```powershell
docker compose exec airflow airflow dags test late_reprocess 2026-12-07
docker compose exec airflow airflow dags test curated_hourly 2026-12-07
docker compose exec airflow airflow dags test curated_daily 2026-12-07
docker compose exec airflow airflow dags test table_maintenance 2026-12-07
```

*(Hoặc bật `Unpause` và bấm nút `Trigger DAG` cho từng DAG trên giao diện Airflow UI `http://localhost:8080`.)*

**Bước 6. Kiểm chứng tầng Gold và tầng Silver sau xử lý:**

> Trên máy WSL2 giới hạn ~3,7 GiB RAM, tạm dừng `bronze` và `silver` khi chạy các script kiểm chứng rồi bật lại ngay sau khi xong:

```powershell
docker compose stop bronze silver
docker compose exec spark python scripts/ops/verify_gold.py `
  --config config/gold.yaml `
  --output-json data/reconcile/verify_gold_latest.json

docker compose exec spark python scripts/ops/verify_silver.py `
  --config config/silver.yaml `
  --output-json data/reconcile/verify_silver_latest.json
docker compose start bronze silver
```

> **Phân biệt cảnh báo bình thường và lỗi vận hành:** Các dòng `WARN` của Spark/SLF4J/S3A trên terminal (như `NativeCodeLoader`, `Truncated the string representation of a plan`, `Syncable API ... Unsupported`) là bình thường. Lỗi thật là khi mã thoát khác `0`, xuất hiện `OutOfMemoryError`, `KIEM CHUNG GOLD THAT BAI`, hoặc `failOnDataLoss` ở `bronze` khi các phân đoạn Kafka cũ hết hạn retention 7 ngày (khi gặp `failOnDataLoss` do Kafka quá 7 ngày không có dữ liệu trên một số phân đoạn trong khi dữ liệu cũ đã lưu ở `raw/telemetry`, xóa checkpoint cũ bằng `docker compose run --rm --entrypoint aws s3-init --endpoint-url http://silo:9000 s3 rm --recursive s3://lakehouse/_checkpoints/raw/telemetry` rồi xả lại dữ liệu). Cấu hình `docker-compose.yml` đã đặt `KAFKA_HEAP_OPTS=-Xmx512m -Xms256m`, `SPARK_MASTER=local[1]`, `SPARK_DRIVER_MEMORY=512m` (cho `bronze`, `silver`), `768m` (cho `spark`) và `AIRFLOW__SCHEDULER__PARSING_PROCESSES=1` để vận hành ổn định trên WSL2 ~3,7 GiB RAM.

## 3. Tham số dòng lệnh chính

- `scripts/ops/init_reference.py`: `--config`, `--extra-stations`, `--no-overwrite`, `--skip-ops-log`.
- `python -m gold.hourly`: `--config`, `--cleansed-path`, `--start-time`, `--end-time`, `--target-hour`, `--expected-count`, `--interval-s`, `--min-valid-ratio`, `--respect-watermark`, `--skip-ops-log`.
- `python -m gold.daily`: `--config`, `--target-date`, `--start-date`, `--end-date`, `--skip-ops-log`.
- `python -m gold.reprocess`: `--mode (late|recompute)`, `--config`, `--silver-config`, `--start-date`, `--end-date`, `--expected-count`, `--force`, `--skip-ops-log`.
- `python -m gold.maintenance`: `--config`, `--tables`, `--vacuum`, `--retention-hours`, `--skip-ops-log`.
- `scripts/ops/verify_gold.py`: `--config`, `--output-json`.

## 4. Tiêu chí hoàn thành tuần 9 và trạng thái kiểm chứng

- **Tiêu chí kỹ thuật:**
  - Bộ kiểm thử tự động `pytest -v tests` đạt 100%.
  - 5 bảng Reference (`dim_station`, `dim_district`, `dim_time`, `dim_date`, `dim_aqi_breakpoint`) được khởi tạo đúng schema và số dòng (24 khung giờ `01:00..00:00`, 56 dòng ngưỡng QĐ 1459/QĐ-TCMT).
  - Các bảng Curated (`fact_aq_hourly`, `agg_district_hourly`, `fact_aq_daily`, `agg_district_daily`) và `ops/pipeline_run_log` không trùng khóa, tính đúng Nowcast 12h, rolling 8h O3 xuyên đêm (bỏ O3 8h > 400 µg/m³), tổng hợp nồng độ quận trước khi tính AQI, và chạy lại idempotent.
  - 6 DAG Airflow hoạt động và tuân thủ quy tắc 1 writer trên S3.
- **Trạng thái kiểm chứng thực tế:** Đã hoàn tất kiểm chứng trọn vẹn luồng MVP trên Docker Desktop (`52/52` bài kiểm thử đạt trong `spark`; Airflow nạp đủ `6/6` DAG với `0` lỗi import và chạy thành công `late_reprocess`, `curated_hourly`, `curated_daily`, `table_maintenance` tối ưu `9/9` bảng Delta; `verify_gold.py` báo `KIEM CHUNG GOLD THANH CONG` với `143` dòng `fact_aq_hourly` gồm `121` dòng có `VN_AQI` hợp lệ, `118 COMPLETE`, `3 PARTIAL`, `0` trùng khóa, `0` lỗi nhất quán, `20` dòng `fact_aq_daily` gồm `5` ngày `VALID` cho 5 trạm, `143` dòng `agg_district_hourly`, `20` dòng `agg_district_daily`, `14` dòng `ops.pipeline_run_log`; `verify_silver.py` báo `KIEM CHUNG SILVER THANH CONG` trên `98.820` dòng sạch với `0` trùng khóa). Báo cáo kết quả lưu tại `docs/result/tuan9/verify_gold_20261209.json`.
