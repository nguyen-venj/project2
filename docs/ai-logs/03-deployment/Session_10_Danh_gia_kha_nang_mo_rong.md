# Session 10: Đánh giá Khả năng Mở rộng, Compaction và Schema Evolution (Tuần 12–13)

## 1. Session Information

- **Date:** 2026-12-12
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Chất lượng và đánh giá — Đánh giá khả năng mở rộng (Tuần 12–13)
- **Topic:** Thực nghiệm mở rộng tải S0/S1/S2 (streaming thời gian thực & khối lượng 1 giờ), tối ưu Compaction (`OPTIMIZE`, `ZORDER`, `VACUUM`) và chiến lược phân vùng, Schema Evolution (`v1.0 -> v2.0`, backfill từ Raw & Delta Time Travel), đo truy vấn SQL trên Trino 476 và tổng hợp 6 biểu đồ 300 DPI.
- **Objective:** Chứng minh bằng số liệu định lượng các quyết định thiết kế Lakehouse (Delta Lake + Spark + Trino trên SILO S3) theo kế hoạch Tuần 12–13 trong `docs/plan/Ke_hoach_do_an_2.docx`.

## 2. Problem Description

Sau khi hoàn thiện pipeline đầu-cuối, phục vụ Trino/Grafana và hệ thống kiểm soát chất lượng ở Tuần 11, đồ án cần thực hiện bộ thực nghiệm đánh giá ở Tuần 12–13:
1. Đo thông lượng, độ trễ đầu-cuối (`p50/p95/p99`), tỉ lệ nén/dung lượng lưu trữ và thời gian truy vấn khi tăng tải từ **S0** (5 trạm, `5s`, `1 rec/s`) → **S1** (20 trạm, `1s`, `20 rec/s`) → **S2** (50 trạm, `0,5s`, `100 rec/s`).
2. Định lượng tác động của **Compaction (`OPTIMIZE`, `ZORDER`, `VACUUM`)** và so sánh hai chiến lược phân vùng (`event_date` vs `event_date, station_id`) ở quy mô S0 và S2.
3. Chứng minh khả năng **Schema Evolution** (thêm cảm biến `pm1`, `voc` từ `v1.0` lên `v2.0`) mà không mất dữ liệu tại Bronze, phát hiện trường lạ tại Silver, mở rộng schema bằng `mergeSchema`, nạp bù lịch sử từ Raw, đọc lại bằng Delta Time Travel và truy vấn xuyên phiên bản trên Trino.
4. Cô lập tuyệt đối mọi dữ liệu benchmark khỏi hệ thống sản xuất đang chạy trên Docker Desktop WSL2 (`~3,69 GiB` RAM).

## 3. Prompt / User Input

Các chỉ dẫn của người dùng trong phiên:

1. **Yêu cầu triển khai kế hoạch Tuần 12 và 13:**
   > Triển khai kế hoạch tuần 12 và 13 để đánh giá khả năng mở rộng

## 4. AI Response Summary

- **Thiết kế cô lập và mở rộng tương thích ngược:**
  - Cập nhật `src/bridge/bridge.py` (`MQTT_TOPIC_PREFIX` mặc định `aq`), `src/simulator/` (`--schema-ver`, `--extra-sensors` dùng RNG riêng `_extra_rng` để không làm lệch 12 thông số gốc, `--topic-template`), và `src/silver/` (`detect_unknown_json_fields` bằng `from_json(..., "map<string,string>")` an toàn với Spark 4.0 ANSI, `extra_measurement_columns`, `merge_schema` + `backfill_extra_cols` trong `merge_cleansed`, giữ Q6 chỉ kiểm tra 12 cột lõi để không báo lỗi giả cho gói `v1.0`).
  - Tạo `config/benchmark.yaml` và gói `src/benchmark/` gồm: `config.py`, `common.py` (`KafkaPublisher` O(1), `AdminClient` tạo/xóa topic benchmark, `delta_table_stats`, `s3_physical_stats`, `compute_percentiles`, `extrapolate_storage_from_1h`), `scalability.py`, `compaction.py`, `schema_evolution.py`, `trino_bench.py`, `charts.py`, cùng 5 CLI scripts trong `scripts/ops/` và 5 bài kiểm thử trong `tests/test_benchmark.py`.
- **Phát hiện kỹ thuật quan trọng trong quá trình thực nghiệm và cách xử lý:**
  - Khi chạy Thí nghiệm 2 lần đầu ở quy mô S2 mà không giới hạn số phân vùng ghi micro-batch (`spark.sql.shuffle.partitions=200`), bảng phân vùng `(event_date, station_id)` phát sinh **59.125 tệp nhỏ** (`421,47 MB`), khiến Trino `-Xmx512m` gặp `OutOfMemoryError` khi `Q1_full_scan`. Việc chuyển sang `.coalesce(1)` trong `_write_micro_batches` giúp tái tạo đúng `15` tệp (`event_date`) và `750` tệp (`event_date, station_id`) để Trino đo trọn vẹn độ trễ cả 5 biến thể, đồng thời ghi nhận bài học vận hành quan trọng này vào tài liệu tuần.
  - Khi chạy `generate_benchmark_charts.py` trên Python host không cài `PyYAML`, đã chuyển `import yaml` vào bên trong `load_benchmark_config` (đồng bộ với `silver/config.py` và `ingestion/config.py`), giúp sinh biểu đồ trực tiếp trên host sạch sẽ.

## 5. Implementation / Verification

- **Kiểm thử tự động (`pytest`):**
  - Toàn bộ **69/69 bài kiểm thử PASS** (`580,64s` ở lần chạy trọn bộ sau chỉnh sửa `tests/test_benchmark.py`); sau chỉnh sửa `coalesce(1)` ở `src/benchmark/compaction.py`, chạy lại `tests/test_benchmark.py` đạt **5/5 PASS** (`134,73s`).
- **Thí nghiệm 1A (Streaming thời gian thực 90s qua `bench-bridge` cô lập):**
  - `S0`: `1,02 rec/s`, `90/90` gói duy nhất (`missing = 0`, `dup = 0`), `bronze p50/p95 = 7,68s / 7,69s`, `e2e p50/p95/p99 = 21,39s / 23,77s / 23,79s`.
  - `S1`: `20,18 rec/s`, `1.800/1.800` gói duy nhất (`missing = 0`, `dup = 0`), `bronze p50/p95 = 5,85s / 9,86s`, `e2e p50/p95/p99 = 20,35s / 31,03s / 35,03s`.
  - `S2`: `100,94 rec/s`, `9.000/9.000` gói duy nhất (`missing = 0`, `dup = 0`), `bronze p50/p95 = 5,56s / 9,56s`, `e2e p50/p95/p99 = 19,84s / 28,42s / 30,42s`.
- **Thí nghiệm 1B (Volume 1 giờ: `3.600 / 72.000 / 360.000` gói duy nhất) + Trino:**
  - `S0`: TB `313,63 B/gói`, Bronze `1.086,81 rec/s`, Silver `197,01 rec/s`, Q7/Q8 `208,19 rec/s` (`q8 = 17,556%`), Gold `6,959s`, tổng Lakehouse `2,227 MB/1h` (`1,566 GB/30d`).
  - `S1`: TB `314,55 B/gói`, Bronze `18.338,41 rec/s`, Silver `3.615,71 rec/s`, Q7/Q8 `3.412,48 rec/s` (`q8 = 1,272%`), Gold `7,014s`, nén `2,96x` ở Silver, tổng Lakehouse `14,259 MB/1h` (`10,026 GB/30d`).
  - `S2`: TB `314,86 B/gói`, Bronze `60.798,25 rec/s`, Silver `8.916,96 rec/s`, Q7/Q8 `5.567,76 rec/s` (`q8 = 2,195%`), Gold `6,880s`, nén **`3,25x`** ở Bronze và **`4,19x`** ở Silver (`26,35 MB` vs `110,30 MB`), tổng Lakehouse `60,379 MB/1h` (`42,454 GB/30d`, `516,52 GB/1y`).
  - Trino 476 (`median` 5 lần): ở S2 (`360.000` dòng), `Q_A (Silver) = 80,20 ms`, `Q_C (Gold) = 67,38 ms`, nhanh hơn **`7,72x`** so với `Q_D (Raw parse JSON) = 618,78 ms`.
- **Thí nghiệm 2 (Compaction, Partitioning & Trino):**
  - Ở `S2` (`75.000` dòng): `OPTIMIZE` giảm `93,33%` số tệp (`15 -> 1` với `event_date` trong `2,80s`; `750 -> 50` với `event_date, station_id` trong `8,24s`, giảm `51,18%` dung lượng logic); `VACUUM` thu hồi `15` tệp (`4,51 MB` = `51,04%` dung lượng vật lý). Trino `Q1_full_scan` giảm từ `393,55 ms -> 103,98 ms` (`3,78x`) trên `event_date, station_id`, và `by_date_after` đạt `66,13 ms`.
  - Ở `S0` (`7.500` dòng): `15 -> 1` tệp (`event_date`) và `75 -> 5` tệp (`event_date, station_id`); Trino `Q1` giảm `52,44 -> 45,81 ms` (`ZORDER`: `42,64 ms`).
- **Thí nghiệm 3 (Schema Evolution):**
  - `25 -> 27` cột (`pm1`, `voc`) với `merge_wall_s = 2,992s`, Q5 chặn `1` gói `pm1 = -10,0`, backfill từ Raw `5,431s` khôi phục `999/1.000` `pm1` & `1.000/1.000` `voc` với `0` trùng khóa, `versionAsOf=0` đọc đúng `25` cột / `500` dòng, Trino truy vấn xuyên phiên bản đạt `44,35 ms`.
- **Trạng thái dịch vụ sau thực nghiệm:** Đã khởi động lại `grafana`, `bronze`, `silver`; toàn bộ 9 container vận hành (`bridge`, `bronze`, `grafana`, `kafka`, `mosquitto`, `silo`, `silver`, `spark`, `trino`) đều `Up` (`healthy`).

## 6. Results

- Cấu hình và mã nguồn: `config/benchmark.yaml`, `src/benchmark/` (`__init__.py`, `config.py`, `common.py`, `scalability.py`, `compaction.py`, `schema_evolution.py`, `trino_bench.py`, `charts.py`), `scripts/ops/run_*_bench.py`, `scripts/ops/generate_benchmark_charts.py`, `tests/test_benchmark.py`.
- Kết quả JSON và bảng biểu: `docs/result/tuan12_13/scalability_results.json`, `docs/result/tuan12_13/compaction_partition_results.json`, `docs/result/tuan12_13/schema_evolution_results.json`, `docs/result/tuan12_13/summary_tables.md`.
- 6 biểu đồ PNG 300 DPI: `docs/result/tuan12_13/charts/fig1_throughput_by_scenario.png` đến `fig6_schema_evolution_summary.png`.
- Tài liệu: `docs/weekly/tuan12_13_danh_gia_mo_rong.md`, `README.md`, và nhật ký phiên này.

## 7. Human Contribution and Evaluation

- Định hướng mục tiêu đánh giá toàn diện theo kế hoạch Tuần 12–13 (mở rộng tải, compaction/phân vùng, schema evolution).
- Quyết định chọn phương án cô lập micro-batch (`coalesce(1)`) để tái hiện đúng số tệp mục tiêu và thu được số liệu Trino đầy đủ trên toàn bộ 5 biến thể trước/sau tối ưu mà vẫn ghi nhận được hiện tượng quá tải bộ nhớ khi tệp nhỏ bùng nổ lên 59.125 tệp.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 12–13).
- Kết quả thực nghiệm: `docs/result/tuan12_13/` (`scalability_results.json`, `compaction_partition_results.json`, `schema_evolution_results.json`, `summary_tables.md`, `charts/`).
- Hướng dẫn tuần: `docs/weekly/tuan12_13_danh_gia_mo_rong.md`.

## 9. Conclusion

Phiên làm việc đã hoàn tất toàn bộ thực nghiệm và kiểm chứng định lượng cho Tuần 12–13: chứng minh hệ thống mở rộng tuyến tính từ 1 đến 100 bản ghi/giây mà không mất gói hay sinh bản ghi trùng, đạt tỉ số nén 4,19x tại Silver ở S2, giảm 93,33% số tệp nhỏ và tăng tốc truy vấn Trino tới 3,78x nhờ Compaction + chọn phân vùng hợp lý, đồng thời hỗ trợ tiến hóa schema và phục hồi dữ liệu cảm biến mới từ Raw không mất mát, tạo đủ bảng số liệu và 6 biểu đồ chuẩn 300 DPI phục vụ viết Chương 4 báo cáo.
