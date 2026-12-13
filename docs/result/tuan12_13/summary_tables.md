# Tổng hợp số liệu thực nghiệm Tuần 12 - 13

## 1. Khả năng mở rộng: Streaming & Volume 1 giờ (S0, S1, S2)

| Kịch bản | Trạm / Chu kỳ | Tải mục tiêu | Streaming thực tế | Bronze batch (rec/s) | Silver batch (rec/s) | E2E p50 / p95 / p99 (s) | Mất gói / Trùng |
| --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| S0 | 5 trạm / 5.0s | 1.0 rec/s | 1.02 rec/s | 1,086.8 | 197.0 | 21.389 / 23.766 / 23.789 | 0 / 0 |
| S1 | 20 trạm / 1.0s | 20.0 rec/s | 20.18 rec/s | 18,338.4 | 3,615.7 | 20.353 / 31.025 / 35.025 | 0 / 0 |
| S2 | 50 trạm / 0.5s | 100.0 rec/s | 100.94 rec/s | 60,798.2 | 8,917.0 | 19.839 / 28.424 / 30.424 | 0 / 0 |

## 2. Dung lượng lưu trữ thực đo (1 giờ) và ngoại suy

| Kịch bản | TB gói JSON | JSON thô 1h (MB) | Bronze 1h (MB) | Silver 1h (MB) | Tỉ số nén Raw/Silver | Tổng Lakehouse 30 ngày (GB) | Tổng Lakehouse 1 năm (GB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| S0 | 313.63 B | 1.097 | 0.355 | 1.818 | 0.6x | 1.566 | 19.05 |
| S1 | 314.55 B | 22.043 | 6.758 | 7.443 | 2.96x | 10.026 | 121.98 |
| S2 | 314.86 B | 110.303 | 33.961 | 26.353 | 4.19x | 42.454 | 516.52 |

## 3. Compaction, phân vùng và hiệu năng truy vấn Trino (Quy mô S2: 75.000 dòng)

| Biến thể bảng | Số file | TB file (KB) | Giảm file (%) | Q1 Full Scan (ms) | Q2 1 Trạm (ms) | Q3 10 Trạm (ms) | Q4 Khoảng giờ (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `by_date_before` | 15 | 293.88 | - | 88.44 | 73.86 | 92.0 | 65.9 |
| `by_date_after` | 1 | 4228.47 | 93.33% | 66.13 | 64.02 | 81.5 | 62.73 |
| `by_date_zorder_after` | 1 | 4228.47 | 93.33% | 70.03 | 84.44 | 78.07 | 62.56 |
| `by_date_station_before` | 750 | 15.1 | - | 393.55 | 50.63 | 115.11 | 133.34 |
| `by_date_station_after` | 50 | 110.55 | 93.33% | 103.98 | 44.76 | 70.21 | 91.58 |

## 4. Schema Evolution (v1.0 -> v2.0 thêm `pm1`, `voc`)

- Pha 1 (`v1.0` baseline): `25` cột, `500` dòng.
- Pha 2 (nguồn `v2.0`, Silver `v1.0`): phát hiện trường lạ `['pm1', 'voc']`, 0 lỗi rớt dòng, Bronze bảo toàn `500` gói.
- Pha 3 (`mergeSchema=True`): tiến hóa thành `27` cột (thêm `['pm1', 'voc']`), quy tắc Q5 chặn `1` gói `pm1 = -10.0`.
- Pha 4 (backfill & time travel): tổng `1500` dòng (`0` trùng khóa), `versionAsOf=0` đọc lại đúng `25` cột / `500` dòng.
