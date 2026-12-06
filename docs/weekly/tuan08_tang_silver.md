# Tuần 8: Tầng Silver — Làm sạch, khử trùng lặp, watermark và cách ly bản ghi lỗi

Mục tiêu theo kế hoạch (`docs/plan/Ke_hoach_do_an_2.docx`): dữ liệu sạch và nhất quán ở tầng Silver; chuẩn hóa kiểu dữ liệu và múi giờ (UTC); loại bỏ trùng lặp theo khóa `(station_id, event_time)`, xử lý giá trị thiếu và ngoại lệ theo quy tắc Q1–Q8; xử lý dữ liệu đến trễ bằng watermark; ghi nhận bản ghi lỗi và bản ghi quá trễ vào vùng Quarantine để truy vết; đồng thời bảo đảm điều kiện đầu vào sạch cho phép tính `VN_AQI` theo Quyết định 1459/QĐ-TCMT.

## 1. Các thành phần mới và cập nhật

```
config/silver.yaml                  # cấu hình P2 (bảng Delta, watermark 600s, Q4/Q5/Q7/Q8)
src/silver/
  __init__.py                       # export các thành phần gói silver
  config.py                         # đọc YAML cấu hình Silver, kiểm tra cột phân vùng
  reference.py                      # khởi tạo và truy vấn bảng tham chiếu ref.dim_station (SCD2)
  rules.py                          # logic Q1-Q8, chuẩn hóa UTC, khử trùng, watermark
  pipeline.py                       # job Spark Structured Streaming P2: raw -> cleansed + quarantine
  validate_batch.py                 # job batch cleansed_validate_batch: kiểm tra Q7 (spike) và Q8 (stuck)
  audit.py                          # thư viện kiểm chứng chất lượng bảng Silver và Quarantine
src/lakehouse/aqi.py                # hoàn thiện VN_AQI (o3_8h > 400 -> None, compute_daily_aqi, aqi_color)
scripts/ops/init_dim_station.py     # script CLI khởi tạo bảng ref.dim_station từ simulator.yaml
scripts/ops/verify_silver.py        # script CLI kiểm chứng chất lượng Silver và xuất báo cáo JSON
tests/test_aqi.py                   # mở rộng kiểm thử VN_AQI (ngày, o3_8h > 400, màu, đầy đủ)
tests/test_silver.py                # 11 bài kiểm thử tự động (4 thuần Python + 7 Spark/Delta cục bộ)
docker-compose.yml                  # thêm dịch vụ "silver" chạy liên tục pipeline P2 (cổng UI 4042)
```

## 2. Các bước thực hiện

**Bước 1. Bật Docker Desktop và dựng lại môi trường với dịch vụ `silver`.** Trong thư mục gốc dự án:

```powershell
docker compose up -d --build
docker compose ps -a
docker compose logs silver --tail 30
```

Kết quả mong đợi: `silo`, `mosquitto`, `kafka` (`healthy`), `spark`, `bridge`, `bronze` và `silver` ở trạng thái chạy (`Up`). Nếu bảng `raw/telemetry` chưa tồn tại, `silver` tự động chờ tới khi `bronze` tạo xong rồi mới chạy stream; đồng thời `silver` tự khởi tạo `ref/dim_station` nếu chưa có. Ở lần khởi động đầu tiên, `silver` đọc bù dần dữ liệu Bronze theo lô `max_files_per_trigger: 20` để tránh ngốn RAM.

**Bước 2. Chạy toàn bộ bộ kiểm thử tự động:**

> Trên máy cá nhân (16 GB RAM), nên tạm dừng `bronze` và `silver` trong lúc chạy `pytest` để tránh 3 JVM Spark tranh chấp RAM/CPU cùng lúc, sau đó bật lại:

```powershell
docker compose stop bronze silver
docker compose exec spark python -m pytest -v tests
docker compose start bronze silver
```

Trong `spark`, toàn bộ bộ kiểm thử (`test_simulator.py`, `test_aqi.py`, `test_bronze.py`, `test_silver.py`) phải đạt 100% không có lỗi.

**Bước 3. Khởi tạo hoặc mở rộng bảng tham chiếu `ref.dim_station` (khi cần đổi số trạm):**

```powershell
# Mặc định 5 trạm ST01..ST05 từ config/simulator.yaml
docker compose exec spark python scripts/ops/init_dim_station.py

# Nếu chạy kịch bản mở rộng S1 (20 trạm) hoặc S2 (50 trạm)
docker compose exec spark python scripts/ops/init_dim_station.py --extra-stations 20
```

**Bước 4. Chạy bộ giả lập một đợt ngắn để kiểm tra luồng Bronze → Silver:**

```powershell
docker compose run --rm simulator --stations 5 --interval 5 --duration 300 --speedup 10
docker compose logs silver --tail 20
```

Log của `silver` sẽ ghi từng micro-batch: `Silver Batch N: raw=..., cleansed_candidates=..., rejected=..., late=..., watermark=...`.

**Bước 5. Kiểm tra dữ liệu trên kho SILO (`http://localhost:9001`):**

Trong bucket `lakehouse`, kiểm tra các đường dẫn Delta:
- `ref/dim_station/`: bảng tham chiếu 5 trạm (SCD2).
- `cleansed/telemetry/`: dữ liệu sạch phân vùng theo `event_date=YYYY-MM-DD/station_id=ST01/` ... `ST05/`.
- `quarantine/telemetry_rejected/`: bản ghi lỗi Q1 (`PARSE_ERROR`), Q2 (`MISSING_KEY`), Q3 (`UNKNOWN_STATION`), phân vùng theo `detected_date`.
- `quarantine/telemetry_late/`: bản ghi đến trễ vượt watermark 10 phút, phân vùng theo `detected_date`.
- `_checkpoints/cleansed/telemetry/`: checkpoint của pipeline P2.

**Bước 6. Chạy tác vụ batch kiểm tra Q7 (spike) và Q8 (stuck):**

> **Quy tắc một writer trên S3 (SILO):** theo quyết định thiết kế ở Chương 3, không chạy đồng thời hai Spark driver ghi vào cùng bảng Delta `cleansed/telemetry` trên S3. Vì vậy hãy tạm dừng `silver` trước khi chạy `silver.validate_batch`, sau đó bật lại `silver`:

```powershell
docker compose stop silver
docker compose exec spark python -m silver.validate_batch --config config/silver.yaml
docker compose start silver
```

Khi chạy lại lần thứ hai trên cùng khoảng dữ liệu mà không có dữ liệu mới, `rows_updated` phải bằng `0` (idempotent). Lưu ý: các dòng `WARN` của Spark/SLF4J/S3A trên terminal (như `Truncated the string representation of a plan`, `Syncable API ... Unsupported`) là cảnh báo bình thường, chỉ cần kiểm tra khối JSON kết quả trả về. Quy tắc Q8 mặc định đòi hỏi tối thiểu 20 mẫu liên tiếp không đổi kéo dài ít nhất 140 giây (`stuck_min_duration_s: 140`) để không báo giả ở các đợt tần suất cao S1/S2.

**Bước 7. Kiểm chứng chất lượng tầng Silver:**

```powershell
docker compose exec spark python scripts/ops/verify_silver.py `
  --config config/silver.yaml `
  --output-json data/reconcile/verify_silver_latest.json
```

Kết quả mong đợi: mã thoát `0`, in dòng `KIEM CHUNG SILVER THANH CONG: du lieu sach, khong trung khoa, dat quy tac Q1-Q8.`, `duplicate_business_keys = 0`, `unknown_stations_in_cleansed = 0`, `out_of_range_leaks = 0`, kèm thống kê số dòng sẵn sàng tính `VN_AQI` (`quality_flag != 'SUSPECT'` và có ít nhất một thông số bụi).

## 3. Liên kết với quy tắc VN_AQI (Quyết định 1459/QĐ-TCMT)

- **Điều kiện dữ liệu sạch đầu vào:** Quyết định 1459/QĐ-TCMT quy định số liệu đưa vào tính AQI phải đã loại bỏ giá trị sai lệch và qua quy trình kiểm soát chất lượng. Tầng Silver tách dữ liệu thô qua 8 quy tắc Q1–Q8:
  - Q1–Q3 cách ly bản ghi hỏng/thiếu khóa/sai trạm vào `quarantine.telemetry_rejected`.
  - Q5 đặt riêng giá trị đo ngoài miền vật lý về `null` (thay vì xóa cả dòng) với cờ `INVALID_PARTIAL` để giữ các thông số khác còn hợp lệ và tránh làm lệch phép đếm `n_x` ở Gold.
  - Q6 giữ nguyên giá trị `null` (không nội suy/bịa số liệu) để tầng Gold kiểm tra đúng ngưỡng `n_x >= 0.75 * expected_count`.
  - Q4 (lệch đồng hồ), Q7 (spike), Q8 (kẹt) gắn cờ `SUSPECT` để pipeline P3 (tuần 9) loại trừ (`quality_flag != 'SUSPECT'`).
- **Đơn vị và múi giờ:** toàn bộ nồng độ giữ ở đơn vị `µg/m³` khớp Bảng 2 của QĐ 1459/QĐ-TCMT; `event_time` chuẩn hóa về UTC để tuần 9 đổi sang UTC+7 khi gán nhãn giờ kết thúc (01:00–00:00).
- **Cập nhật `src/lakehouse/aqi.py`:** bổ sung đầy đủ `compute_daily_aqi`, `aqi_color` (6 dải màu Bảng 1 QĐ 1459), xử lý quy tắc `O3 8h > 400 µg/m³` không tính theo 8h, và các hằng số ngưỡng đầy đủ của thiết kế.

## 4. Tham số dòng lệnh chính

`python -m silver.pipeline`: `--config`, `--bronze-path`, `--cleansed-path`, `--rejected-path`, `--late-path`, `--dim-station-path`, `--checkpoint-path`, `--partition-by`, `--trigger-interval`, `--available-now`, `--watermark-delay-s`, `--disable-clock-skew`.

`python -m silver.validate_batch`: `--config`, `--cleansed-path`, `--start-time`, `--end-time`, `--buffer-minutes`, `--stuck-min-consecutive`, `--stuck-min-duration-s`.

`scripts/ops/verify_silver.py`: `--config`, `--cleansed-path`, `--output-json`.

## 5. Tiêu chí hoàn thành tuần 8

- Toàn bộ bộ kiểm thử tự động trong `spark` (`pytest -v tests`) đạt 100%.
- Dịch vụ `silver` chạy ổn định, ghi dữ liệu sạch vào `s3a://lakehouse/cleansed/telemetry` phân vùng `(event_date, station_id)`, ghi lỗi vào `quarantine/telemetry_rejected` và gói quá trễ vào `quarantine/telemetry_late`.
- `cleansed_validate_batch` phát hiện đúng Q7/Q8 và chạy lại idempotent (`rows_updated = 0`).
- `scripts/ops/verify_silver.py` trả về mã thoát `0`, `duplicate_business_keys = 0`, `out_of_range_leaks = 0`, `unknown_stations_in_cleansed = 0`.
- **Trạng thái kiểm chứng hiện tại:** Đã hoàn tất kiểm chứng trên Docker Desktop (`41/41` bài kiểm thử đạt trong `spark`; `silver.validate_batch` đạt `q7_flagged = 20`, `q8_flagged = 30` và `rows_updated = 0` khi chạy lại; `verify_silver.py` báo `KIEM CHUNG SILVER THANH CONG` trên `5.220` dòng sạch, `0` trùng khóa, `688` dòng sẵn sàng tính `VN_AQI`). Báo cáo kết quả lưu tại `docs/result/tuan8/`.
