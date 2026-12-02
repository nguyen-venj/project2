# Session 05: Tầng Bronze — Thu nhận luồng từ Kafka và đối soát toàn vẹn (tuần 7)

## 1. Session Information

- **Date:** 2026-12-01
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Nguồn dữ liệu và ingestion (tuần 7)
- **Topic:** Job Spark Structured Streaming P1 đọc Kafka vào bảng Delta `raw.telemetry` (tầng Bronze), phân vùng theo ngày và trạm, và công cụ đối soát tính toàn vẹn
- **Objective:** Hoàn thiện công việc tuần 7 theo `docs/plan/Ke_hoach_do_an_2.docx` và cấu trúc thư mục hiện hành của đồ án: lưu đầy đủ dữ liệu thô kèm metadata, phân vùng theo ngày và trạm, đối soát số gói gửi so với số gói nhận ở Bronze, kèm kiểm thử tự động và tài liệu tuần 7.

## 2. Problem Description

Sau khi hoàn thành tuần 5 (dựng môi trường Docker Compose) và tuần 6 (bộ giả lập IoT, bridge MQTT $\to$ Kafka và kiểm thử thực tế với các kịch bản S0/S1/S2 trong `data/sent_log/`), tuần 7 theo kế hoạch cần:
1. Viết job streaming (pipeline P1) đọc topic `aq.telemetry.raw` từ Kafka và ghi nối thêm vào bảng Delta `raw.telemetry` (tầng Bronze trên kho S3 SILO), giữ nguyên `payload_raw` và bổ sung metadata tiếp nhận (`source_stream`, `source_partition`, `source_offset`, `source_key`, `source_timestamp`, `ingest_time`, `ingest_date`).
2. Thiết lập phân vùng theo ngày và trạm (`ingest_date`, `source_key`), đồng thời vẫn cho phép cấu hình để phục vụ so sánh với phân vùng chỉ theo `ingest_date` ở phần đánh giá.
3. Xây dựng công cụ đối soát toàn vẹn giữa nhật ký gửi JSONL của bộ giả lập và bảng Delta Bronze (theo từng trạm và tổng thể, kèm kiểm tra khóa tự nhiên).
4. Bổ sung dịch vụ Docker Compose, kiểm thử tự động, hướng dẫn tuần 7, cập nhật báo cáo Chương 3 và log phiên làm việc.

## 3. Prompt / User Input

(Kèm `docs/plan/Ke_hoach_do_an_2.docx` và `docs/ai-logs/`.)

> đọc kế hoạch tuần 7 ở `@[docs/plan/Ke_hoach_do_an_2.docx]` và thực hiện tuần 7 theo cấu trúc như các tuần tôi đã thực hiện (có thể đọc những thứ tôi đã hỏi và thực hiện ở `@[docs/ai-logs]` các file .md để hiểu bối cảnh và tiến độ). Sau khi thực hiện xong thì giải thích ngắn gọn những điều đã làm

## 4. AI Response Summary

- **Đối chiếu thiết kế và mã hiện có:** Đọc lại Chương 2, Chương 3 (`chuong2_phan_tich_thiet_ke.tex`, `chuong3_trien_khai.tex`), `docker-compose.yml`, `src/lakehouse/spark_session.py`, `scripts/smoke/smoke_2_kafka_to_delta.py` và `scripts/ops/reconcile_kafka.py` để bảo đảm khớp schema 8 cột của `raw.telemetry`, quy tắc 1 writer trên S3 (SILO), và cấu trúc `src/`, `config/`, `scripts/ops/`, `tests/`, `docs/weekly/`.
- **Cập nhật Spark session (`src/lakehouse/spark_session.py`):** Chuyển việc đọc `S3_ACCESS_KEY`/`S3_SECRET_KEY` vào trong `get_spark()` để import an toàn khi chạy kiểm thử không cần S3, đồng thời hỗ trợ tham số và biến môi trường `SPARK_MASTER`, `SPARK_DRIVER_MEMORY` (cho phép container `bronze` chạy với `1g` khi chạy liên tục).
- **Cấu hình và gói thu nhận (`config/bronze.yaml`, `src/ingestion/`):**
  - `config.py`: dataclass `BronzeConfig`, đọc YAML (`load_bronze_config`, lazy import `yaml`), ghi đè `KAFKA_BOOTSTRAP`, kiểm tra cột phân vùng hợp lệ (`ingest_date`, `source_key`), chuẩn hóa đường dẫn `resolve_storage_path`.
  - `bronze.py`: hàm `transform_kafka_to_bronze` giữ nguyên JSON thô và thêm metadata + `ingest_date`; `start_bronze_stream` đọc Kafka với `startingOffsets`, `failOnDataLoss`, `maxOffsetsPerTrigger`, ghi Delta mode `append` với `checkpointLocation` và `partitionBy(*cfg.partition_by)`; `run_bronze` xử lý tín hiệu `SIGTERM`/`SIGINT` an toàn bằng `threading.Event` và log tiến độ từng micro-batch.
  - `reconcile.py`: `load_sent_log`, `evaluate_reconciliation`, `format_report` (thuần Python) và `reconcile_bronze_table` (Spark + Delta: kiểm tra đủ 8 cột, `partitionColumns`, tổng số dòng, số khóa tự nhiên `(source_stream, source_partition, source_offset)` duy nhất, đếm giá trị `null` metadata, gom nhóm `packet_id` theo trạm bằng Spark trước khi đối soát).
- **Công cụ vận hành và Docker (`scripts/ops/reconcile_bronze.py`, `docker/spark/Dockerfile`, `docker-compose.yml`):**
  - Thêm CLI `reconcile_bronze.py` hỗ trợ `--sent-log`, `--table-path`, `--start-date`, `--end-date`, `--output-json`.
  - Thêm `pyyaml`, `pytest` và `PYTHONPATH=/workspace/src` vào `docker/spark/Dockerfile`; thêm dịch vụ `bronze` vào `docker-compose.yml` (cổng Spark UI `4041:4040`, `SPARK_DRIVER_MEMORY=1g`, phụ thuộc `silo`, `s3-init`, `kafka`, `kafka-init`) và mount `./config`, `./tests` cho dịch vụ `spark`.
- **Kiểm thử tự động (`tests/test_bronze.py`):** Viết 8 bài kiểm thử (5 bài thuần Python cho cấu hình, đường dẫn và logic đối soát; 3 bài Spark + Delta cục bộ kiểm tra giữ nguyên raw kể cả JSON lỗi, phân vùng vật lý `ingest_date=.../source_key=ST01`, và đối soát end-to-end trên bảng Delta cục bộ).
- **Tài liệu và báo cáo:** Tạo `docs/weekly/tuan07_tang_bronze.md` theo đúng mẫu `tuan06_gia_lap_iot.md`, cập nhật `README.md` và `docs/report/tex/chuong3_trien_khai.tex`.

## 5. Implementation / Verification

**Đã kiểm chứng trong phiên:**

- Kiểm tra cú pháp Docker Compose: `docker compose config --quiet` trả về mã thoát `0` (`COMPOSE_CONFIG_OK`).
- Kiểm tra biên dịch cú pháp Python (`python -m py_compile`) trên toàn bộ file mới và file đã sửa (`src/lakehouse/spark_session.py`, `src/ingestion/__init__.py`, `src/ingestion/config.py`, `src/ingestion/bronze.py`, `src/ingestion/reconcile.py`, `scripts/ops/reconcile_bronze.py`, `tests/test_bronze.py`): đạt, không lỗi.
- Kiểm chứng trực tiếp bằng Python trên máy host (vì Python host chưa cài `pytest`/`pyyaml`/`pyspark`): gọi trực tiếp `validate_partition_columns`, `resolve_storage_path`, `load_bronze_config(None)`, `load_sent_log`, `evaluate_reconciliation`, `format_report` qua tất cả tình huống (khớp chính xác, gửi lại at-least-once, phát hiện thiếu `packet_id`, phát hiện trùng khóa tự nhiên, phát hiện thiếu metadata, đếm lỗi đọc `packet_id`, tách dữ liệu lần chạy khác) và thử `load_sent_log` trên nhật ký thật `data/sent_log/sent_20261129T171938Z.jsonl` (kết quả: `unique_ids=6000`, `transmissions=6123`, `stations=20`) — đạt (`PURE_PYTHON_VERIFY_OK`).

**Đã kiểm chứng trên Docker (nhóm thực hiện cùng AI):**

- Dựng và khởi động môi trường Docker Compose (`docker compose up -d --build`): 6 dịch vụ `silo`, `mosquitto`, `kafka` (`healthy`), `spark`, `bridge`, `bronze` đều ở trạng thái `Up`; `s3-init` và `kafka-init` thoát `0`. Dịch vụ `bronze` đọc bù toàn bộ `36.748` bản ghi còn lưu trong Kafka từ tuần 6 qua 2 micro-batch (`Batch 0`: `19.998` dòng ~`2.796,9` dòng/giây; `Batch 1`: `16.750` dòng ~`2.789,3` dòng/giây).
- Chạy toàn bộ bộ kiểm thử trong container `spark` (`docker compose exec spark python -m pytest -v tests`): **28/28 bài đạt** trong `39.99s` (`tests/test_aqi.py`: 5, `tests/test_bronze.py`: 8 gồm cả 3 bài Spark/Delta cục bộ, `tests/test_simulator.py`: 15).
- Phát hiện và sửa lỗi đường dẫn trong hướng dẫn Bước 5 (`docs/weekly/tuan07_tang_bronze.md`): đổi `--output-json` từ `docs/result/tuan7/...` sang `data/reconcile/...` vì `docs/` không được mount vào container `spark`, còn `data/` được mount để xuất file ra máy host.
- Kiểm chứng luồng đầu--cuối và đối soát lần chạy 1 (`20261202T171110Z`: 5 trạm, 5s, 300s mô phỏng, speedup 10): bộ giả lập sinh `300` gói duy nhất (`305` lần gửi); `reconcile_bronze.py` trả về `ok: true` (`DOI SOAT BRONZE THANH CONG`), `missing_count: 0`, `duplicate_natural_keys: 0`, toàn bộ cột metadata không có `null`, cột phân vùng `["ingest_date", "source_key"]`, tổng số dòng Bronze tăng từ `36.748` lên `37.053` (đúng `+305` bản ghi; `120` file, `3.804.328` byte).
- Kiểm chứng độ bền checkpoint khi dừng/bật lại `bronze` (`20261202T173312Z`: 5 trạm, 5s, 120s mô phỏng, speedup 10 khi `bronze` đang tắt): bộ giả lập sinh `120` gói duy nhất (`123` lần gửi); sau khi `docker compose start bronze`, `reconcile_bronze.py` trả về `ok: true`, `missing_count: 0`, `duplicate_natural_keys: 0`, tổng số dòng Bronze tăng từ `37.053` lên `37.176` (đúng `+123` bản ghi; `125` file, `3.832.580` byte).
- Lưu ý về `diff_transmissions > 0` trong hai báo cáo (`bronze_rows_for_run = 915 = 3 × 305` và `492 = 4 × 123`): do chạy nhiều lần với cùng hạt giống mặc định `--seed 42`, bộ giả lập tái tạo cùng các `packet_id` nên trong bảng Bronze có bản ghi từ các lần chạy trùng seed trước đó, trong khi khóa tự nhiên `(source_stream, source_partition, source_offset)` duy nhất 100% (`duplicate_natural_keys = 0`) và số dòng bảng tăng khớp tuyệt đối với số lần gửi (`+305`, `+123`).

## 6. Results

- Mã nguồn và cấu hình tuần 7 hoàn chỉnh: `config/bronze.yaml`, `src/ingestion/` (`__init__.py`, `config.py`, `bronze.py`, `reconcile.py`), `scripts/ops/reconcile_bronze.py`, cập nhật `src/lakehouse/spark_session.py`, `docker/spark/Dockerfile`, `docker-compose.yml`.
- Bộ kiểm thử đạt **28/28** (`tests/test_aqi.py`, `tests/test_bronze.py`, `tests/test_simulator.py`).
- Kết quả đối soát thực tế lưu tại `docs/result/tuan7/`: `summary_20261202T171110Z.json`, `reconcile_20261202T171110Z.json`, `summary_20261202T173312Z.json`, `reconcile_20261202T173312Z.json`.
- Tài liệu và báo cáo: `docs/weekly/tuan07_tang_bronze.md`, cập nhật `README.md` (Tuần 7: Hoàn thành), `docs/report/tex/chuong3_trien_khai.tex`, và nhật ký phiên này.

## 7. Human Contribution and Evaluation

- Yêu cầu đối chiếu trực tiếp kế hoạch tuần 7 (`docs/plan/Ke_hoach_do_an_2.docx`) và bối cảnh các tuần trước trong `docs/ai-logs/` để giữ đồng nhất cấu trúc đồ án; đồng thời chốt quy ước viết `.tex` và giữ ưu tiên thiết kế mới nhất.
- Bật Docker Desktop, chạy kiểm chứng đủ 7 bước hướng dẫn trong `docs/weekly/tuan07_tang_bronze.md`, kiểm tra trực tiếp trên giao diện SILO và phát hiện lỗi đường dẫn `--output-json` ở Bước 5 để AI cập nhật kịp thời.
- Xác nhận toàn bộ 7 bước đáp ứng đúng kết quả mong đợi.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 7).
- Báo cáo thiết kế và triển khai: `docs/report/tex/chuong2_phan_tich_thiet_ke.tex` (Bảng `tab:bronze`, mục `sec:raw`), `docs/report/tex/chuong3_trien_khai.tex` (mục `sec:trien-khai-raw`).
- Phiên trước: `docs/ai-logs/03-deployment/Session_04_Moi_truong_va_Gia_lap.md`.
- Mã nguồn và cấu hình tuần 7: `config/bronze.yaml`, `src/ingestion/`, `src/lakehouse/spark_session.py`, `scripts/ops/reconcile_bronze.py`, `tests/test_bronze.py`, `docker/spark/Dockerfile`, `docker-compose.yml`.
- Kết quả kiểm chứng lưu trữ: `docs/result/tuan7/` (`summary_20261202T171110Z.json`, `reconcile_20261202T171110Z.json`, `summary_20261202T173312Z.json`, `reconcile_20261202T173312Z.json`).
- Tài liệu hướng dẫn tuần 7: `docs/weekly/tuan07_tang_bronze.md`.

## 9. Conclusion

Phiên làm việc đã hoàn thành trọn vẹn Tuần 7 (tầng Bronze): pipeline P1 Structured Streaming đọc Kafka ghi vào Delta `raw.telemetry` phân vùng theo `ingest_date` và `source_key`, công cụ đối soát `reconcile_bronze.py`, dịch vụ `bronze` trong Docker Compose, 28/28 bài kiểm thử tự động đạt, đối soát đầu--cuối và phép thử dừng/bật lại `bronze` đạt `missing_count = 0` và `duplicate_natural_keys = 0`, cùng tài liệu và kết quả lưu tại `docs/result/tuan7/`. Đồ án sẵn sàng chuyển sang Tuần 8 (tầng Silver: làm sạch, khử trùng lặp và watermark).
