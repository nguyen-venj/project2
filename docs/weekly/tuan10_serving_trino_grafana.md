# Tuần 10: Lớp Phục vụ SQL (Trino), Dashboard (Grafana) và Cảnh báo

Mục tiêu theo kế hoạch (`docs/plan/Ke_hoach_do_an_2.docx`) và Chương 2–3: triển khai query engine **Trino** kết nối trực tiếp các bảng Delta Lake trên kho S3 (SILO) không qua sao chép trung gian, đăng ký đầy đủ 14 bảng vùng Raw/Cleansed/Quarantine/Reference/Curated/Ops và 8 view phục vụ trong `serving.aq`, xây dựng dashboard tự động provisioning trên **Grafana** (bản đồ 5 quận Hà Nội theo 6 mức màu chuẩn `VN_AQI` của Quyết định 1459/QĐ-TCMT, diễn biến AQI giờ/ngày và nồng độ bụi đối chiếu thời tiết, bảng so sánh/xếp hạng trạm và quận, bảng chất lượng dữ liệu Q1–Q8 & vận hành pipeline) cùng 3 quy tắc cảnh báo hoạt động thực tế.

## 1. Các thành phần mới và cập nhật

```
config/serving.yaml                              # cấu hình Trino, Grafana, 14 bảng Delta và ngưỡng 3 cảnh báo
docker/trino/etc/
  node.properties                                # node.environment=lakehouse
  jvm.config                                     # cấu hình Java 24 của Trino 476, giới hạn -Xmx512m
  config.properties                              # coordinator đơn nút, giới hạn query.max-memory=192MB
  catalog/delta.properties                       # connector delta_lake + file metastore trên S3 (_trino_metastore/delta)
  catalog/serving.properties                     # connector hive + file metastore trên S3 (_trino_metastore/serving) cho các VIEW
docker/grafana/
  Dockerfile                                     # grafana/grafana:11.6.0 + cài sẵn plugin trino-datasource (v1.5.1)
  provisioning/datasources/trino.yaml            # tự động cấu hình datasource Trino Lakehouse (uid: trino-lakehouse)
  provisioning/dashboards/dashboards.yaml        # provider nạp dashboard từ /var/lib/grafana/dashboards
  provisioning/alerting/
    contact_points.yaml                          # điểm nhận cảnh báo cục bộ (webhook)
    notification_policies.yaml                   # chính sách định tuyến cảnh báo theo label system=lakehouse-aq
    alert_rules.yaml                             # 3 quy tắc cảnh báo (VN_AQI >= 101, offline > 5m, latency > 20m)
  dashboards/air_quality_lakehouse.json          # dashboard 4 bộ lọc, 5 KPI cards & 4 nhóm (21 panel)
src/serving/
  __init__.py                                    # export các thành phần gói serving
  config.py                                      # đọc YAML cấu hình Serving và biến môi trường
  trino_client.py                                # client REST API /v1/statement và /v1/info (thuần stdlib)
  sql_catalog.py                                 # sinh DDL schema, CALL register_table và 8 view serving.aq.*
  bootstrap.py                                   # đăng ký idempotent 14 bảng Delta và tạo 8 view
  audit.py                                       # kiểm chứng đầu-cuối Trino (bảng, view, độ trễ) & Grafana (API, ds/query, alerts)
scripts/ops/
  init_serving.py                                # CLI đăng ký bảng Delta và tạo view trên Trino
  verify_serving.py                              # CLI kiểm chứng Trino & Grafana, xuất báo cáo JSON
tests/test_serving.py                            # 5 bài kiểm thử tự động cho lớp Serving
docker-compose.yml                               # thêm dịch vụ "trino" (cổng 8081) và "grafana" (cổng 3000)
.env.example                                     # bổ sung TRINO_IMAGE, GRAFANA_IMAGE, GRAFANA_ADMIN_USER, GRAFANA_ADMIN_PASSWORD
```

## 2. Các bước thực hiện (Windows PowerShell)

**Bước 1. Kiểm tra và khởi động dịch vụ Trino và Grafana:**

> **Lưu ý giới hạn RAM WSL2 (~3,69 GiB):** Máy Docker Desktop mặc định trên WSL2 có trần ~`3,689 GiB` RAM. Khi cần chạy **Trino + Grafana** mượt mà cùng luồng streaming (`bronze`, `silver`), hãy tạm dừng `airflow` (`docker stop airflow`) khi không kích hoạt DAG batch (hoặc tăng trần RAM WSL2 trong `%USERPROFILE%\.wslconfig` lên `6GB`–`8GB` nếu máy có 16 GB RAM). Riêng lúc chạy toàn bộ `pytest`, luôn tạm dừng `bronze` và `silver` rồi bật lại sau khi xong.

```powershell
docker compose up -d --build trino grafana
docker compose ps -a
docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}"
```

Kết quả mong đợi: `trino` (cổng `8081`) và `grafana` (cổng `3000`) đều đạt trạng thái `Up ... (healthy)`. Giao diện Trino Web UI truy cập tại `http://localhost:8081`, Grafana truy cập tại `http://localhost:3000` (tài khoản mặc định `admin` / `admin` theo `.env.example`, trang chủ tự mở dashboard **VN_AQI Lakehouse Air Quality**).

**Bước 2. Đăng ký 14 bảng Delta Lake và khởi tạo 8 view phục vụ trong Trino:**

```powershell
docker exec spark python scripts/ops/init_serving.py --config config/serving.yaml
```

> **Lưu ý thiết kế hai catalog Trino:** Connector `delta_lake` của Trino không hỗ trợ lệnh `CREATE VIEW`, vì vậy hệ thống tách `delta` (`connector.name=delta_lake`) để đọc 14 bảng Delta Lake và `serving` (`connector.name=hive`, file-based metastore trên `s3://lakehouse/_trino_metastore/serving`) để lưu bền vững 8 view trong `serving.aq.*`: `v_station_latest_aqi`, `v_district_latest_aqi`, `v_hourly_aqi_trend`, `v_daily_aqi_trend`, `v_station_ranking`, `v_data_quality_summary`, `v_pipeline_health`, `v_ops_run_summary`.
>
> **Quy tắc một writer trên S3 (SILO):** Trino chỉ đọc dữ liệu ở các bảng Delta dưới `delta.*`; mọi metadata riêng của file-based metastore được tách sang prefix độc lập `s3://lakehouse/_trino_metastore/` nên không tranh chấp ghi vào `_delta_log` với Spark streaming/batch.

**Bước 3. Kiểm chứng đầu-cuối lớp Serving (Trino + Grafana + 3 quy tắc cảnh báo):**

```powershell
docker exec spark python scripts/ops/verify_serving.py `
  --config config/serving.yaml `
  --output-json data/reconcile/verify_serving_latest.json
```

**Bước 4. Chạy toàn bộ bộ kiểm thử tự động (tạm dừng `bronze`, `silver` trước khi chạy):**

```powershell
docker stop bronze silver
docker exec spark python -m pytest -v tests
docker start bronze silver
```

Trong `spark`, toàn bộ **57 bài kiểm thử** (`test_aqi.py`, `test_bronze.py`, `test_gold.py`, `test_serving.py`, `test_silver.py`, `test_simulator.py`) phải đạt 100%.

**Bước 5. Lưu ý vận hành và phân biệt cảnh báo bình thường với lỗi thật:**

- **Khoảng thời gian mặc định trên Grafana:** Dashboard đặt mặc định `now-14d` đến `now` (múi giờ `Asia/Ho_Chi_Minh`) để hiển thị được cả dữ liệu mô phỏng lịch sử lẫn dữ liệu thời gian thực. Nếu chạy simulator ở ngày quá khứ sâu hơn 14 ngày, chỉ cần chọn lại khoảng thời gian ở góc trên bên phải Grafana.
- **Phân biệt `WARN`/log bình thường với lỗi thật:**
  - Trong Trino: các dòng `WARNING: Using incubator modules: jdk.incubator.vector`, `Unable to attach Serviceability Agent`, `Did not find udev library`, `Restricted methods will be blocked` khi khởi động JVM Java 24 là bình thường. Lỗi thật là khi Trino thoát với `ApplicationConfigurationException` hoặc `OutOfMemoryError`.
  - Trong Grafana: dòng `Failed to read plugin provisioning files from directory path=/etc/grafana/provisioning/plugins` là bình thường khi không dùng plugin provisioning YAML (plugin `trino-datasource` đã được cài trực tiếp trong image). Lỗi thật là khi `ds_health` khác `OK`, `ds_query_error` khác `null`, hoặc rule đánh giá ở `/api/prometheus/grafana/api/v1/rules` có `health = "error"`.
  - Lưu ý kỹ thuật Trino 476: dùng thuộc tính `fs.native-s3.enabled=true` (thay cho `fs.s3.enabled`) và không dùng thuộc tính đã loại bỏ `query.max-total-memory-per-node`.

## 3. Tham số dòng lệnh chính

- `scripts/ops/init_serving.py`: `--config`, `--trino-host`, `--trino-port`, `--wait-timeout`.
- `scripts/ops/verify_serving.py`: `--config`, `--output-json`, `--skip-grafana`.

## 4. Tiêu chí hoàn thành tuần 10 và trạng thái kiểm chứng

- **Tiêu chí kỹ thuật:**
  - Trino 476 khởi động `healthy`, đăng ký đủ 14 bảng Delta trên SILO S3 và tạo đủ 8 view `serving.aq.*` truy vấn nhanh dưới 1 giây.
  - Grafana 11.6.0 cài sẵn `trino-datasource` v1.5.1, tự động provisioning datasource, dashboard gồm 4 bộ lọc (`Trạm`, `Quận`, `Mức đầy đủ`, `Mức VN_AQI`), 5 thẻ KPI tổng quan và 4 nhóm nội dung (bản đồ 5 quận tô 6 màu chuẩn `VN_AQI` trên nền Carto tự động tối/sáng, diễn biến giờ/ngày & đối chiếu Thời tiết với `VN_AQI` giờ trục kép, bảng xếp hạng & so sánh trạm/quận, chất lượng dữ liệu & vận hành) cùng 3 quy tắc cảnh báo (`VN_AQI >= 101`, trạm mất kết nối `> 5` phút, độ trễ AQI giờ `> 20` phút).
  - Toàn bộ `pytest -v tests` đạt 100%.
- **Trạng thái kiểm chứng thực tế:**
  - `verify_serving.py` trả mã thoát `0` (`KIEM CHUNG SERVING THANH CONG`):
    - **Trino 476:** `starting = false`, đăng ký đủ `14/14` bảng Delta (`raw.telemetry = 228.489`, `cleansed.telemetry = 98.820`, `quarantine.telemetry_rejected = 32.166`, `quarantine.telemetry_late = 191.008`, 5 bảng `ref.*`, 4 bảng `curated.*`, `ops.pipeline_run_log = 14`), toàn bộ `8/8` view có dữ liệu (`105,91 ms`–`324,59 ms`), `5/5` trạm đủ tọa độ Hà Nội và `VN_AQI` hợp lệ (`ST01 = 96`, `ST02 = 88`, `ST03 = 123`, `ST04 = 109`, `ST05 = 90`).
    - **Grafana 11.6.0:** `database = ok`, datasource `trino-lakehouse` trả `status = OK`, dashboard `lakehouse-aq-overview` gồm `16` panel (12 biểu đồ/bảng + 4 tiêu đề nhóm), kiểm tra trực tiếp `/api/ds/query` toàn bộ 12 panel đều trả `HTTP 200` không lỗi; cả `3/3` quy tắc cảnh báo (`aq-high-hourly-aqi`, `aq-station-offline-5m`, `aq-hourly-latency-high`) đánh giá định kỳ với `health = ok`, `lastError = null` (trong đó `aq-high-hourly-aqi` ghi nhận đúng `ST03 = 123` và `ST04 = 109` ở trạng thái `Alerting`, còn `ST01`, `ST02`, `ST05` ở trạng thái `Normal`).
  - Bộ kiểm thử tự động trong `spark` đạt **57/57 PASS** trong `277,44s` (52 bài kiểm thử cũ + 5 bài kiểm thử mới trong `tests/test_serving.py`).
  - Báo cáo kiểm chứng JSON chi tiết lưu tại `docs/result/tuan10/verify_serving_20261210.json`.
