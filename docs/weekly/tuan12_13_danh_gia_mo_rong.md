# Tuần 12–13: Đánh giá Khả năng Mở rộng, Compaction/Phân vùng và Schema Evolution

Mục tiêu theo kế hoạch (`docs/plan/Ke_hoach_do_an_2.docx`) và Chương 2–3: chứng minh bằng số liệu thực nghiệm các lựa chọn kiến trúc Lakehouse (Delta Lake + Spark + Trino trên SILO S3) qua 3 nhóm thí nghiệm: (1) mở rộng tải theo ba kịch bản **S0** (5 trạm, `5s`, `1 rec/s`), **S1** (20 trạm, `1s`, `20 rec/s`) và **S2** (50 trạm, `0,5s`, `100 rec/s`); (2) tối ưu lưu trữ và hiệu năng truy vấn bằng **Compaction (`OPTIMIZE`, `ZORDER`, `VACUUM`)** và **chiến lược phân vùng** (`event_date` vs `event_date, station_id`); và (3) **Schema Evolution** (`v1.0` → `v2.0` thêm cảm biến `pm1`, `voc`, backfill lịch sử từ Raw và Delta Time Travel).

## 1. Các thành phần mới và cập nhật

```
config/benchmark.yaml                              # cấu hình cô lập cho 3 bộ thực nghiệm Tuần 12 - 13
src/bridge/bridge.py                               # thêm biến MQTT_TOPIC_PREFIX (mặc định "aq") để cô lập luồng "bench/"
src/simulator/
  config.py, model.py, runner.py, main.py          # thêm --schema-ver, --extra-sensors (pm1, voc, co2 cô lập RNG), --topic-template
src/silver/
  config.py, rules.py, pipeline.py                 # thêm detect_unknown_json_fields, extra_measurement_columns, merge_schema & backfill_extra_cols
src/benchmark/
  __init__.py, config.py, common.py                # KafkaPublisher O(1), quản trị topic, thống kê Delta/S3, phân vị & ngoại suy
  scalability.py                                   # Thí nghiệm 1A (Streaming 90s) & 1B (Volume 1h S0/S1/S2)
  compaction.py                                    # Thí nghiệm 2 (OPTIMIZE, ZORDER, VACUUM, event_date vs event_date+station_id)
  schema_evolution.py                              # Thí nghiệm 3 (4 pha v1.0 -> v2.0, backfill từ Raw & Time Travel)
  trino_bench.py                                   # Benchmark truy vấn SQL trên Trino 476 (schema delta.bench)
  charts.py                                        # Sinh 6 biểu đồ PNG 300 DPI và summary_tables.md
scripts/ops/
  run_scalability_bench.py                         # CLI chạy Thí nghiệm 1A & 1B
  run_compaction_bench.py                          # CLI chạy Thí nghiệm 2
  run_schema_evolution_bench.py                    # CLI chạy Thí nghiệm 3
  run_trino_bench.py                               # CLI chạy benchmark truy vấn Trino
  generate_benchmark_charts.py                     # CLI sinh 6 biểu đồ và bảng tổng hợp trên host
tests/test_benchmark.py                            # 5 bài kiểm thử mới (tổng 69 bài kiểm thử toàn repo)
docs/result/tuan12_13/
  scalability_results.json                         # kết quả đo Streaming 90s, Volume 1h & Trino cho S0/S1/S2
  compaction_partition_results.json                # kết quả đo Compaction, Partitioning, VACUUM & Trino cho S2/S0
  schema_evolution_results.json                    # kết quả đo Schema Evolution 4 pha & Trino
  summary_tables.md                                # bảng số liệu tổng hợp Markdown
  charts/fig1_*.png .. fig6_*.png                  # 6 biểu đồ 300 DPI cho Chương 4 báo cáo
```

## 2. Cơ chế cô lập dữ liệu thực nghiệm

Toàn bộ thí nghiệm Tuần 12–13 được tách biệt hoàn toàn khỏi luồng sản xuất:
- **Kho S3 SILO:** mọi bảng thực nghiệm nằm dưới tiền tố riêng `s3a://lakehouse/experiments/week12_13/...`.
- **MQTT & Bridge:** các thí nghiệm streaming dùng tiền tố topic `bench/{district_code}/{station_id}/telemetry` và một container `bench-bridge` tạm thời (`MQTT_CLIENT_ID=aq-bridge-bench-*`), tuyệt đối không phát gói tải cao vào `aq/+/+/telemetry` để không làm tràn phiên bền vững (`clean_session=False`) của `aq-bridge` sản xuất.
- **Kafka:** sử dụng các topic riêng (`aq.telemetry.bench_live_s0/s1/s2`, `aq.telemetry.bench_vol_s0/s1/s2`).
- **Trino:** đăng ký riêng trong schema `delta.bench`.

## 3. Các bước chạy thực nghiệm (Windows PowerShell)

> **Lưu ý giới hạn RAM WSL2 (~3,69 GiB) và quy tắc 1 writer trên S3:** Trước khi chạy `pytest` hoặc các job Spark benchmark (đặc biệt kịch bản S2 `360.000` gói với `SPARK_DRIVER_MEMORY=1g`), phải tạm dừng `trino`, `grafana`, `bronze`, `silver` để tránh Docker Desktop WSL2 hết RAM. Chỉ bật `trino` sau khi các job Spark đã thoát hẳn để chạy `run_trino_bench.py`. Sau cùng khởi động lại `grafana`, `bronze`, `silver`.

**Bước 1. Dừng các dịch vụ nền, khởi động `spark` và chạy toàn bộ bộ kiểm thử:**

```powershell
docker stop trino grafana bronze silver
docker start spark
docker exec spark python -m pytest -v tests
```

**Bước 2. Chạy Thí nghiệm 1A (Streaming thời gian thực S0, S1, S2 qua `bench-bridge` cô lập):**

```powershell
# Tạo topic và chạy lần lượt S0 (5 partition), S1 (10 partition), S2 (10 partition)
foreach ($item in @(
  @{Code="S0"; Topic="aq.telemetry.bench_live_s0"; Parts=5},
  @{Code="S1"; Topic="aq.telemetry.bench_live_s1"; Parts=10},
  @{Code="S2"; Topic="aq.telemetry.bench_live_s2"; Parts=10}
)) {
  docker exec spark python -c "import sys; sys.path.insert(0, 'src'); from benchmark.common import recreate_kafka_topic; recreate_kafka_topic('kafka:9092', '$($item.Topic)', $($item.Parts))"
  docker compose run -d --name bench-bridge --no-deps `
    -e MQTT_TOPIC_PREFIX=bench -e MQTT_TOPIC_FILTER="bench/+/+/telemetry" `
    -e KAFKA_TOPIC="$($item.Topic)" -e MQTT_CLIENT_ID="aq-bridge-bench-$($item.Code.ToLower())" bridge
  docker exec -e SPARK_MASTER="local[2]" -e SPARK_DRIVER_MEMORY=1g spark `
    python scripts/ops/run_scalability_bench.py --config config/benchmark.yaml `
    --mode streaming --scenarios $($item.Code) --kafka-topic $($item.Topic) `
    --skip-topic-recreate --output-json data/reconcile/bench_scalability_stream.json
  docker rm -f bench-bridge
}
```

**Bước 3. Chạy Thí nghiệm 1B (Volume 1h), Thí nghiệm 2 (Compaction & Partitioning) và Thí nghiệm 3 (Schema Evolution):**

```powershell
docker exec -e SPARK_MASTER="local[2]" -e SPARK_DRIVER_MEMORY=1g spark `
  python scripts/ops/run_scalability_bench.py --config config/benchmark.yaml `
  --mode volume --merge-from data/reconcile/bench_scalability_stream.json `
  --output-json data/reconcile/scalability_results.json

docker exec -e SPARK_MASTER="local[2]" -e SPARK_DRIVER_MEMORY=1g spark `
  python scripts/ops/run_compaction_bench.py --config config/benchmark.yaml `
  --output-json data/reconcile/compaction_partition_results.json

docker exec -e SPARK_MASTER="local[2]" -e SPARK_DRIVER_MEMORY=1g spark `
  python scripts/ops/run_schema_evolution_bench.py --config config/benchmark.yaml `
  --output-json data/reconcile/schema_evolution_results.json
```

**Bước 4. Bật Trino đo hiệu năng truy vấn SQL, sao chép kết quả và sinh biểu đồ trên host:**

```powershell
docker start trino
docker exec spark python scripts/ops/run_trino_bench.py `
  --config config/benchmark.yaml `
  --scalability-json data/reconcile/scalability_results.json `
  --compaction-json data/reconcile/compaction_partition_results.json `
  --schema-json data/reconcile/schema_evolution_results.json

Copy-Item data\reconcile\scalability_results.json, data\reconcile\compaction_partition_results.json, data\reconcile\schema_evolution_results.json docs\result\tuan12_13\ -Force
python scripts\ops\generate_benchmark_charts.py --result-dir docs\result\tuan12_13
```

**Bước 5. Khôi phục toàn bộ dịch vụ sản xuất:**

```powershell
docker start grafana bronze silver
docker compose ps
```

**Bước 6. Lưu ý vận hành và phát hiện thực tế:**
- Các cảnh báo `WARN NativeCodeLoader`, `WARN MetricsConfig`, `WARN SparkStringUtils`, `WARN S3ABlockOutputStream: ... Syncable API ... This is Unsupported`, `WARN ProcessingTimeExecutor` (khi một micro-batch 10s của S1/S2 chạm mốc `10,3s`–`12,1s` rồi tự bắt kịp) là hành vi bình thường trong quá trình chạy benchmark cục bộ.
- **Tác hại của phân vùng quá mịn kết hợp `spark.sql.shuffle.partitions=200`:** Khi chạy thử Thí nghiệm 2 không `.coalesce(1)` cho bảng `(event_date, station_id)` ở quy mô S2 (50 trạm, 15 micro-batch), Spark sinh ra tới `59.125` tệp nhỏ (`421,47 MB`), khiến Trino `-Xmx512m` bị `OutOfMemoryError` khi quét toàn bảng (`Q1_full_scan`). Sau khi chuẩn hóa mỗi micro-batch ghi 1 tệp/phân vùng (`15` tệp với `event_date` và `750` tệp với `event_date, station_id`), Trino đo trọn vẹn cả 5 biến thể mà vẫn cho thấy rõ chênh lệch `393,55 ms` vs `103,98 ms`. Điều này chứng minh bằng thực nghiệm việc ưu tiên phân vùng theo `event_date` (hoặc compaction hằng ngày kết hợp `ZORDER`) thay vì chia phân vùng theo `station_id` khi số trạm tăng lên 50+.

## 4. Kết quả kiểm chứng thực tế

- **Kiểm thử tự động:** Toàn bộ **69/69 bài kiểm thử PASS** (`tests/test_benchmark.py` đạt `5/5 PASS` sau chỉnh sửa cuối cùng của gói `compaction.py`).
- **Thí nghiệm 1A (Streaming thời gian thực 90s):**
  - **S0 (`1,0 rec/s`):** đạt `1,02 rec/s`, `90/90` gói duy nhất (`missing = 0`, `dup = 0`), `mqtt_to_kafka p50 = 108,0 ms`, `bronze_ingest p50/p95 = 7,68s / 7,69s`, `e2e_stream p50/p95/p99 = 21,39s / 23,77s / 23,79s`.
  - **S1 (`20,0 rec/s`):** đạt `20,18 rec/s`, `1.800/1.800` gói duy nhất (`missing = 0`, `dup = 0`), `mqtt_to_kafka p50 = 98,0 ms`, `bronze_ingest p50/p95 = 5,85s / 9,86s`, `e2e_stream p50/p95/p99 = 20,35s / 31,03s / 35,03s`.
  - **S2 (`100,0 rec/s`):** đạt `100,94 rec/s`, `9.000/9.000` gói duy nhất (`missing = 0`, `dup = 0`), `mqtt_to_kafka p50 = 144,0 ms`, `bronze_ingest p50/p95 = 5,56s / 9,56s`, `e2e_stream p50/p95/p99 = 19,84s / 28,42s / 30,42s` (vẫn nằm gọn trong ngân sách NFR2 Raw `<= 30s`, Silver `<= 30s`).
- **Thí nghiệm 1B (Khối lượng 1 giờ đầy đủ `3.600 / 72.000 / 360.000` gói duy nhất):**
  - Kích thước gói JSON trung bình thực đo là **`313,63` – `314,86 byte`** (khớp ước lượng ~300 byte ở Chương 2).
  - Ở **S2** (`367.343` truyền, `110,30 MB` JSON thô): Bronze xử lý **`60.798,25 rec/s`** (`6,042s`), Silver **`8.916,96 rec/s`** (`41,196s`, `0` trùng khóa), Q7/Q8 **`5.567,76 rec/s`** (`q8_flagged = 2,195%` chứng minh bất biến ở `0,5s`), Gold giờ **`6,880s`**. Tỉ số nén JSON thô → Bronze Parquet là **`3,25x`** (`33,96 MB`), JSON thô → Silver Parquet là **`4,19x`** (`26,35 MB`); ngoại suy 30 ngày toàn bộ Lakehouse S2 là **`42,45 GB`** so với `77,56 GB` JSON thô.
  - Trên Trino 476 ở S2 (`360.000` dòng): truy vấn trên Silver (`80,20 ms`) nhanh gấp **`7,72x`** so với parse JSON trên Raw (`618,78 ms`), và Gold (`fact_aq_hourly`) đạt **`67,38 ms`**.
- **Thí nghiệm 2 (Compaction & Partitioning):**
  - Ở **S2** (`75.000` dòng, 15 micro-batch): `OPTIMIZE` giảm **`93,33%`** số tệp (`15 -> 1` tệp ở `event_date`, kích thước TB `293,88 KB -> 4.228,47 KB`; và `750 -> 50` tệp ở `event_date, station_id`, dung lượng logic giảm `51,18%` từ `11,59 MB -> 5,66 MB`). `VACUUM` thu hồi **`15` tệp Parquet cũ** (`4,51 MB`, tương đương **`51,04%`** dung lượng vật lý).
  - Trên Trino 476 ở S2: truy vấn quét toàn bảng (`Q1_full_scan`) ở `event_date, station_id` giảm từ **`393,55 ms`** xuống **`103,98 ms`** (nhanh hơn **`3,78x`**); `by_date_after` đạt `66,13 ms` (`Q1`), `64,02 ms` (`Q2`), `81,50 ms` (`Q3`), `62,73 ms` (`Q4`); còn `by_date_station_after` đạt **`44,76 ms`** ở `Q2` (lọc 1 trạm nhờ partition pruning).
- **Thí nghiệm 3 (Schema Evolution):**
  - Pha 1 (`v1.0`): `25` cột, `500` dòng. Pha 2 (nguồn `v2.0`, Silver `v1.0`): `detect_unknown_json_fields` phát hiện `["pm1", "voc"]`, Bronze giữ nguyên `500` gói `v2.0`, `0` lỗi rớt dòng. Pha 3 (`mergeSchema=True`): bảng tự động mở rộng lên **`27` cột** (`2,992s`), quy tắc Q5 chặn `1` gói `pm1 = -10,0`. Pha 4 (backfill từ Raw trong `5,431s`): nâng độ phủ `v2.0` lên `999/1.000` `pm1` và `1.000/1.000` `voc` với `0` trùng khóa; Delta Time Travel `versionAsOf=0` đọc đúng `25` cột / `500` dòng; Trino đọc xuyên phiên bản `v1.0` & `v2.0` trong `44,35 ms`.
- **Sản phẩm trực quan và báo cáo kết quả:** `docs/result/tuan12_13/summary_tables.md` và 6 biểu đồ PNG 300 DPI trong `docs/result/tuan12_13/charts/`.
