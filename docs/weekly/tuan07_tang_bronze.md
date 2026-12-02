# Tuần 7: Tầng Bronze — Thu nhận luồng từ Kafka và đối soát toàn vẹn

Mục tiêu theo kế hoạch (`docs/plan/Ke_hoach_do_an_2.docx`): dữ liệu thô được lưu đầy đủ, không mất mát ở tầng Bronze; viết job streaming đọc từ broker Kafka và ghi vào bảng Bronze (giữ nguyên dữ liệu thô, thêm metadata như thời điểm nhận); thiết lập phân vùng theo ngày và trạm; kiểm tra tính toàn vẹn giữa số gói gửi và số gói nhận. Kết quả đầu ra: bảng Bronze lưu đủ dữ liệu thô; số gói gửi và nhận khớp nhau.

## 1. Các thành phần mới

```
config/bronze.yaml                # cấu hình pipeline P1 (Kafka, bảng raw.telemetry, phân vùng, chu kỳ)
src/ingestion/
  config.py                       # đọc YAML cấu hình, kiểm tra cột phân vùng, chuẩn hóa đường dẫn S3A
  bronze.py                       # job Spark Structured Streaming P1: Kafka -> Delta raw.telemetry
  reconcile.py                    # thư viện đối soát nhật ký gửi với bảng Bronze (tổng thể & theo trạm)
src/lakehouse/spark_session.py    # bổ sung cấu hình SPARK_MASTER / SPARK_DRIVER_MEMORY và đọc credentials khi khởi tạo
scripts/ops/reconcile_bronze.py   # script CLI đối soát và xuất báo cáo JSON
tests/test_bronze.py              # 8 bài kiểm thử tự động (5 thuần Python + 3 Spark/Delta cục bộ)
docker/spark/Dockerfile           # bổ sung pyyaml, pytest và PYTHONPATH=/workspace/src
docker-compose.yml                # thêm dịch vụ "bronze" chạy liên tục pipeline P1
```

## 2. Các bước thực hiện

**Bước 1. Bật Docker Desktop và dựng lại môi trường với dịch vụ `bronze`.** Trong thư mục gốc dự án:

```powershell
docker compose up -d --build
docker compose ps -a
docker compose logs bronze --tail 30
```

Kết quả mong đợi: `silo`, `mosquitto`, `kafka` (healthy), `spark`, `bridge` và `bronze` ở trạng thái chạy (`Up`). Ở lần chạy đầu, hãy đợi `bronze` hoàn tất tải cache Ivy JAR (xem log tới khi thấy dòng `Khoi dong P1 Bronze:` hoặc `Batch 0:`) trước khi chạy lệnh trong `spark` để tránh tranh chấp thư mục cache `/root/.ivy2`.

**Bước 2. Chạy bài kiểm thử tự động:**

```powershell
# Chạy toàn bộ bộ kiểm thử (gồm simulator, aqi và 8 bài Bronze Spark/Delta)
docker compose exec spark python -m pytest -q tests

# Nếu chỉ kiểm tra các bài thuần Python trong container nhẹ simulator (bài Spark tự động skip)
docker compose run --rm --entrypoint python simulator -m pytest -q tests
```

Trong `spark`, toàn bộ kiểm thử (`test_simulator.py`, `test_aqi.py`, `test_bronze.py`) phải đạt không có lỗi.

**Bước 3. Chạy bộ giả lập một đợt ngắn để kiểm tra luồng đầu--cuối:**

```powershell
docker compose run --rm simulator --stations 5 --interval 5 --duration 300 --speedup 10
docker compose logs bronze --tail 20
```

Bộ giả lập sinh 300 gói duy nhất trong khoảng 30 giây thực và ghi nhật ký đối chứng `data/sent_log/sent_<mã lần chạy>.jsonl`. Sau 10--20 giây, log của `bronze` sẽ ghi các dòng `Batch N: inputRows=..., batchDurationMs=..., processedRowsPerSec=...`.

**Bước 4. Kiểm tra dữ liệu và phân vùng trên kho SILO:**

Mở `http://localhost:9001`, đăng nhập bằng tài khoản trong `.env` và kiểm tra bucket `lakehouse`:
- Bảng Delta: `raw/telemetry/` có `_delta_log/` và các thư mục phân vùng dạng `ingest_date=YYYY-MM-DD/source_key=ST01/` ... `source_key=ST05/`.
- Checkpoint: `_checkpoints/raw/telemetry/`.

**Bước 5. Đối soát tính toàn vẹn (số gói gửi so với số gói nhận ở Bronze):**

```powershell
docker compose exec spark python scripts/ops/reconcile_bronze.py `
  --sent-log data/sent_log/sent_<mã lần chạy>.jsonl `
  --output-json data/reconcile/reconcile_<mã lần chạy>.json
```

Tham số `--output-json` là tùy chọn (script tự tạo thư mục `data/reconcile/` và lưu file JSON ra máy host nhờ volume `./data:/workspace/data`; bạn có thể bỏ tham số này nếu chỉ cần xem trên màn hình, hoặc sau đó copy các file kết quả ưng ý từ `data/reconcile/` sang `docs/result/tuan7/` như tuần 6).

Kết quả mong đợi: mã thoát `0`, in dòng `DOI SOAT BRONZE THANH CONG: khong mat goi nao tu bo gia lap den tang Bronze.`, `missing=0`, `duplicate_natural_keys=0`, cột phân vùng `['ingest_date', 'source_key']`, và cả 5 trạm (`ST01`--`ST05`) đều có `thieu=0`. Nếu `chenh_lech > 0`, nghĩa là có gói gửi lại theo ngữ nghĩa at-least-once (khử trùng lặp thực hiện ở tầng Silver tuần 8), không phải mất dữ liệu.

**Bước 6. Thử độ bền checkpoint (dừng và bật lại `bronze`):**

```powershell
docker compose stop bronze
docker compose run --rm simulator --stations 5 --interval 5 --duration 120 --speedup 10
docker compose start bronze
```

Đợi khoảng 20--30 giây để `bronze` đọc bù các offset mới từ Kafka, xem `docker compose logs bronze --tail 20`, rồi chạy lại Bước 5 với file `sent_<mã mới>.jsonl`. Toàn bộ gói gửi khi `bronze` tạm dừng vẫn phải có mặt ở Bronze (`thieu=0`) và `trung khoa tu nhien` trên toàn bảng phải bằng `0`.

**Bước 7. Chạy một lần (`--available-now`) hoặc thử nghiệm so sánh phân vùng (tùy chọn):**

> Không chạy thêm tiến trình ghi khác vào `raw/telemetry` khi dịch vụ `bronze` đang chạy (quy tắc 1 writer trên S3). Nếu muốn chạy thử nghiệm so sánh phân vùng chỉ theo `ingest_date` như nêu ở Chương 3, hãy trỏ sang đường dẫn bảng và checkpoint riêng:

```powershell
docker compose exec spark python -m ingestion.bronze `
  --config config/bronze.yaml `
  --table-path raw/telemetry_by_date_test `
  --checkpoint-path _checkpoints/raw/telemetry_by_date_test `
  --partition-by ingest_date `
  --available-now
```

## 3. Tham số dòng lệnh và cấu hình

File mặc định là `config/bronze.yaml`. Các tham số dòng lệnh của `python -m ingestion.bronze`:

| Tham số | Mặc định (`config/bronze.yaml`) | Ý nghĩa |
| --- | --- | --- |
| `--config` | `config/bronze.yaml` | Đường dẫn file YAML cấu hình |
| `--bootstrap` | `kafka:9092` (`KAFKA_BOOTSTRAP`) | Địa chỉ Kafka broker |
| `--topic` | `aq.telemetry.raw` | Topic Kafka đầu vào |
| `--table-path` | `raw/telemetry` | Đường dẫn bảng Delta đích (tương đối trong `S3_BUCKET` hoặc `s3a://...`) |
| `--checkpoint-path` | `_checkpoints/raw/telemetry` | Đường dẫn thư mục checkpoint của Structured Streaming |
| `--partition-by` | `ingest_date,source_key` | Cột phân vùng (`ingest_date`, `source_key`, hoặc chỉ một cột) |
| `--trigger-interval` | `10 seconds` | Chu kỳ kích hoạt micro-batch |
| `--available-now` | `false` | Đọc hết dữ liệu hiện có tới thời điểm chạy rồi tự dừng |
| `--starting-offsets` | `earliest` | Vị trí đọc khi chưa có checkpoint (`earliest` / `latest`) |
| `--max-offsets-per-trigger` | `20000` | Giới hạn số offset mỗi micro-batch để tránh quá tải khi đọc bù |
| `--allow-data-loss` | `false` | Tắt `failOnDataLoss` (mặc định bật để phát hiện mất dữ liệu ở Kafka) |

Các tham số của `scripts/ops/reconcile_bronze.py`:

| Tham số | Ý nghĩa |
| --- | --- |
| `--sent-log` | Đường dẫn file `sent_<run>.jsonl` cần đối soát (bắt buộc) |
| `--table-path` | Đường dẫn bảng Delta Bronze (mặc định `raw/telemetry`) |
| `--start-date`, `--end-date` | Lọc theo `ingest_date` (`YYYY-MM-DD`) khi bảng lớn |
| `--output-json` | Đường dẫn ghi báo cáo đối soát chi tiết dạng JSON |

## 4. Schema bảng `raw.telemetry` và phân vùng

Bảng `raw.telemetry` lưu nguyên văn thông điệp từ Kafka, không phân tích ép kiểu hay lọc bỏ gói lỗi:

- `payload_raw` (`string`): nội dung JSON nguyên văn của gói tin (`value` từ Kafka).
- `source_stream` (`string`), `source_partition` (`int`), `source_offset` (`bigint`): bộ ba khóa tự nhiên xác định vị trí duy nhất trong Kafka.
- `source_key` (`string`): khóa thông điệp Kafka (mã trạm `ST01`, `ST02`...).
- `source_timestamp` (`timestamp`): dấu thời gian bản ghi trên Kafka.
- `ingest_time` (`timestamp`): thời điểm job P1 tiếp nhận (UTC).
- `ingest_date` (`date`): ngày tiếp nhận tính từ `ingest_time` (UTC).

Mặc định bảng phân vùng theo `("ingest_date", "source_key")` đúng theo yêu cầu tuần 7 (phân vùng theo ngày và trạm). Khóa tự nhiên `(source_stream, source_partition, source_offset)` được kiểm tra duy nhất qua checkpoint của Structured Streaming.

## 5. Lưu ý

- **Quy tắc một writer trên S3:** Như đã phân tích ở Chương 3, trên SILO/S3 chỉ duy nhất dịch vụ `bronze` (P1) được ghi vào `raw/telemetry`. Các script đối soát chỉ đọc; mọi thử nghiệm phân vùng hoặc chạy bù phải dùng đường dẫn riêng hoặc dừng `bronze` trước khi ghi.
- **Dữ liệu cũ trong Kafka:** Do `starting_offsets: earliest`, lần khởi động đầu tiên `bronze` sẽ đọc toàn bộ bản ghi còn lưu trong topic `aq.telemetry.raw` từ tuần 6 (ví dụ các lần chạy thử S0/S1/S2 trước đó) chia theo từng đợt `20000` offset. Script `reconcile_bronze.py` tự tách riêng các bản ghi thuộc `sent_<run>.jsonl` cần đối soát và đếm phần còn lại vào mục `Ban ghi thuoc lan chay khac`.
- **File nhỏ trên S3:** Kích hoạt mỗi 10 giây tạo tối đa 8.640 micro-batch mỗi ngày, nhân thêm với số trạm khi phân vùng theo `source_key`, nên ở tuần sau hoặc bài thực nghiệm tuần 12--13 cần chạy compaction (P6) để gộp file nhỏ và so sánh chi phí giữa phân vùng `(ingest_date)` và `(ingest_date, source_key)`.
- **Trạng thái kiểm chứng hiện tại:** Đã hoàn tất toàn bộ 7 bước kiểm chứng trên Docker Desktop (28/28 bài kiểm thử tự động đạt trong `spark`; đối soát `reconcile_bronze.py` đạt `DOI SOAT BRONZE THANH CONG` ở cả lần chạy thường lẫn phép thử dừng/bật lại `bronze`, không thiếu gói và không trùng khóa tự nhiên). Báo cáo kết quả lưu tại `docs/result/tuan7/`.

## 6. Tiêu chí hoàn thành tuần 7

- Toàn bộ bài kiểm thử tự động trong `spark` (`pytest -q tests`) đạt.
- Dịch vụ `bronze` chạy ổn định, ghi dữ liệu từ Kafka `aq.telemetry.raw` vào `s3a://lakehouse/raw/telemetry` với phân vùng `ingest_date` và `source_key`.
- Đối soát `reconcile_bronze.py` báo `DOI SOAT BRONZE THANH CONG`, số gói thiếu bằng `0`, số khóa tự nhiên trùng bằng `0`, mọi trạm khớp số gói duy nhất.
- Thử dừng và bật lại `bronze` trong khi simulator tiếp tục gửi: không mất gói và không trùng bản ghi tại checkpoint.
