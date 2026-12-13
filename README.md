# Đồ án: Xây dựng lakehouse và đường ống dữ liệu theo dõi chất lượng không khí và thời tiết

Hệ thống giả lập 5 trạm quan trắc IoT tại 5 quận ở Hà Nội, thu nhận dữ liệu qua MQTT và Kafka, lưu trữ theo kiến trúc lakehouse (Delta Lake, ba lớp Bronze, Silver, Gold), tính chỉ số VN_AQI, truy vấn và trực quan hóa, và đánh giá khả năng mở rộng.

Thư mục này chứa toàn bộ đồ án: mã nguồn, môi trường chạy, báo cáo LaTeX, kế hoạch và nhật ký làm việc. Mỗi tuần chỉ cần bổ sung thêm file vào đúng chỗ (xem mục 4).

## 1. Tiến độ theo tuần

| Tuần | Nội dung | Trạng thái | Nơi lưu |
| --- | --- | --- | --- |
| 3–4 | Cơ sở lý thuyết (Chương 2) | Hoàn thành | `docs/report/chuong2_co_so_ly_thuyet.tex` |
| 5 | Phân tích, thiết kế (Chương 3) và dựng môi trường | Hoàn thành | `docs/report/chuong3_phan_tich_thiet_ke.tex`, `docker-compose.yml`, `docs/weekly/tuan05_moi_truong.md` |
| 6 | Bộ giả lập IoT, luồng MQTT sang Kafka | Hoàn thành | `src/simulator/`, `src/bridge/`, `docs/weekly/tuan06_gia_lap_iot.md` |
| 7 | Bronze: thu nhận từ Kafka, đối soát gói gửi và nhận | Hoàn thành | `src/ingestion/`, `config/bronze.yaml`, `scripts/ops/reconcile_bronze.py`, `docs/weekly/tuan07_tang_bronze.md`, `docs/result/tuan7/` |
| 8 | Silver: làm sạch, khử trùng lặp, watermark | Hoàn thành | `src/silver/`, `config/silver.yaml`, `scripts/ops/verify_silver.py`, `docs/weekly/tuan08_tang_silver.md`, `docs/result/tuan8/` |
| 9 | Gold: AQI, fact và dim, điều phối (MVP) | Hoàn thành | `src/gold/`, `config/gold.yaml`, `airflow/dags/`, `docker/airflow/`, `docs/weekly/tuan09_tang_gold.md`, `docs/result/tuan9/` |
| 10 | Serving, dashboard, cảnh báo | Hoàn thành | `src/serving/`, `config/serving.yaml`, `docker/trino/`, `docker/grafana/`, `scripts/ops/init_serving.py`, `scripts/ops/verify_serving.py`, `docs/weekly/tuan10_serving_trino_grafana.md`, `docs/result/tuan10/` |
| 11 | Chất lượng dữ liệu, giám sát, kiểm thử | Hoàn thành | `src/quality/`, `config/dq.yaml`, `tests/test_quality.py`, `tests/test_bridge.py`, `tests/test_pipeline_e2e.py`, `docs/weekly/tuan11_chat_luong_giam_sat_kiem_thu.md`, `docs/result/tuan11/` |
| 12–13 | Đánh giá khả năng mở rộng | Hoàn thành | `src/benchmark/`, `config/benchmark.yaml`, `scripts/ops/run_*_bench.py`, `tests/test_benchmark.py`, `docs/weekly/tuan12_13_danh_gia_mo_rong.md`, `docs/result/tuan12_13/` |
| 14–15 | Hoàn thiện báo cáo | Hoàn thành (chờ rà soát cuối) | `docs/report/DA2_VAN_NGUYEN/`, `docs/ai-logs/04-report/Session_11_Hoan_thien_bao_cao.md` |
| 16 | Slide, demo, đóng gói | Chưa bắt đầu | |

Kế hoạch chi tiết: `docs/plan/Ke_hoach_do_an_2.docx`.

## 2. Cấu trúc thư mục

```
Project2/
  README.md                  # file này
  docker-compose.yml         # mọi dịch vụ của hệ thống (thêm dịch vụ mới vào đây)
  .env.example               # mẫu biến môi trường; sao chép thành .env (không đưa .env lên Git)
  docker/                    # Dockerfile và cấu hình của từng dịch vụ
    spark/  app/  mosquitto/  airflow/  trino/  grafana/
  config/                    # file cấu hình (simulator.yaml, bronze.yaml, silver.yaml, gold.yaml, serving.yaml, dq.yaml, benchmark.yaml)
  src/                       # mã nguồn, mỗi thành phần một thư mục con
    simulator/  bridge/      # tuần 6
    ingestion/  lakehouse/   # tuần 7
    silver/                  # tuần 8
    gold/                    # tuần 9
    serving/                 # tuần 10
    quality/                 # tuần 11
    benchmark/               # tuần 12–13
  airflow/dags/              # 7 DAG điều phối batch, kiểm tra DQ & giám sát (tuần 9, 11)
  scripts/
    smoke/                   # kiểm tra tích hợp môi trường (tuần 5)
    ops/                     # công cụ vận hành, đối soát (reconcile_kafka.py, reconcile_bronze.py, ...)
  tests/                     # kiểm thử tự động (pytest)
  data/                      # dữ liệu sinh ra khi chạy (không đưa lên Git)
  docs/
    plan/                    # kế hoạch làm việc
    report/                  # báo cáo LaTeX (mẫu HUST): DA2_VAN_NGUYEN/ (DoAn.tex, Chuong/, images/, Danh_sach_tai_lieu_tham_khao.bib)
    weekly/                  # hướng dẫn và ghi chú từng tuần (tuanNN_*.md)
    ai-logs/                 # nhật ký phiên làm việc có dùng AI (Session_NN_*.md, assets/)
    review/                  # nhận xét, phản hồi cần xử lý
```

## 3. Bắt đầu nhanh (Windows PowerShell)

Yêu cầu: Docker Desktop đang chạy (Compose v2), nên có 16 GB RAM.

```powershell
copy .env.example .env                  # lần đầu; đổi mật khẩu trong .env nếu muốn
docker compose up -d --build
docker compose ps -a                    # kiểm tra các dịch vụ
docker compose exec spark python scripts/smoke/smoke_1_delta_s3.py
docker compose exec spark python scripts/smoke/smoke_2_kafka_to_delta.py
docker compose exec spark python scripts/smoke/smoke_3_mqtt.py
docker compose run --rm --entrypoint python simulator -m pytest -q tests
```

Truy cập: giao diện kho S3 `http://localhost:9001`, Spark UI `http://localhost:4040` (khi có job chạy), Airflow UI `http://localhost:8080`, Trino Web UI `http://localhost:8081`, Grafana Dashboard `http://localhost:3000`.

## 4. Cách bổ sung công việc của một tuần mới

1. **Mã nguồn:** tạo thư mục `src/<thành_phần>/`; kiểm thử trong `tests/`; công cụ vận hành đặt trong `scripts/ops/`.
2. **Dịch vụ mới:** thêm vào `docker-compose.yml`; nếu cần image riêng, đặt Dockerfile ở `docker/<tên>/`; cấu hình ở `config/`; biến môi trường mới thêm vào `.env.example`.
3. **Tài liệu tuần:** tạo `docs/weekly/tuanNN_<tên>.md` gồm: mục tiêu, thành phần mới, các bước chạy, tiêu chí hoàn thành, lưu ý. Lấy `tuan06_gia_lap_iot.md` làm mẫu.
4. **Báo cáo:** viết chương mới thành `docs/report/chuongN_<tên>.tex`, thêm một dòng `\input{...}` vào `main.tex`; tài liệu tham khảo thêm vào `tai_lieu_tham_khao.tex`.
5. **Nhật ký AI:** nếu tuần đó có dùng AI, tạo `docs/ai-logs/Session_NN_<tên>.md` theo `MAU_cau_truc_session.txt`; ảnh chụp màn hình cho vào `docs/ai-logs/assets/`.
6. **Cập nhật bảng tiến độ ở mục 1** và commit.

## 5. Quy ước

- Tên file tuần dùng hai chữ số (`tuan07_...`); mã Python trong `src/` import theo tên gói (ví dụ `from simulator.model import ...`).
- Không đưa lên Git: `.env`, `data/`, file biên dịch LaTeX (`.aux`, `.log`, `.pdf`...). Đã khai báo trong `.gitignore`.
- Cặp phiên bản Spark 4.0.1, Delta Lake 4.0.1 và hadoop-aws 3.4.1 phải đổi cùng nhau (xem `docker/spark/Dockerfile` và `scripts/smoke/common.py`).
- Kho S3 dùng SILO (bản fork cộng đồng của MinIO) vì MinIO đã ngừng phát hành image cộng đồng; cần nêu lý do này trong báo cáo (Chương 4).

## 6. Git (gợi ý)

```powershell
git init
git add .
git commit -m "Tuan 6: bo gia lap IoT va bridge MQTT-Kafka"
git tag tuan06
```

Mỗi tuần commit một lần và gắn tag `tuanNN` để có thể quay lại mốc cũ khi cần.
