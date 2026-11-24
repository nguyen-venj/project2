# Môi trường tuần 5: Lakehouse theo dõi chất lượng không khí

Môi trường chạy bằng Docker Compose gồm: kho S3 (SILO), broker MQTT (Mosquitto), Kafka (KRaft, một node) và container Spark + Delta Lake. Đây là phần "dựng môi trường" của tuần 5 trong kế hoạch.

## 1. Yêu cầu

- Docker Desktop (Windows: bật WSL2; macOS; hoặc Docker Engine trên Linux) có Docker Compose v2. Kiểm tra: `docker --version` và `docker compose version`.
- RAM: nên có 16 GB; cấp cho Docker ít nhất 6 GB. Ổ đĩa trống: khoảng 5 GB (image và cache JAR của Spark).
- Cổng trống trên máy: 9000, 9001 (kho S3), 1883 (MQTT), 29092 (Kafka), 4040 (Spark UI).
- Kết nối mạng ở lần chạy đầu để kéo image và tải JAR.

## 2. Các file của tuần này

Cấu trúc đầy đủ của đồ án nằm trong `README.md` ở thư mục gốc. Các file thuộc môi trường tuần 5:

```
docker-compose.yml                # khai báo các dịch vụ (dùng chung cho cả đồ án)
.env                              # tạo từ .env.example; tài khoản S3, tên image (KHÔNG đưa lên Git)
docker/spark/Dockerfile           # PySpark 4.0.1 + Delta Lake 4.0.1 + Java 17
docker/mosquitto/mosquitto.conf   # cấu hình broker MQTT
scripts/smoke/                    # ba script kiểm tra tích hợp (chạy trong container spark)
```

Trước lần chạy đầu: sao chép `.env.example` thành `.env` (`copy .env.example .env` trong PowerShell) và đổi mật khẩu S3 nếu muốn.

## 3. Các bước thực hiện

**Bước 1. Vào thư mục dự án và kiểm tra cấu hình**

```bash
cd do-an-lakehouse-aq
docker compose config > /dev/null && echo "Cau hinh hop le"
```

**Bước 2. Dựng image Spark và khởi động toàn bộ dịch vụ**

```bash
docker compose up -d --build
```

Lần đầu mất vài phút (kéo image, cài PySpark).

**Bước 3. Kiểm tra trạng thái**

```bash
docker compose ps -a
```

Kết quả mong đợi: `silo`, `mosquitto`, `kafka`, `spark` ở trạng thái chạy (kafka hiển thị `healthy`); `s3-init` và `kafka-init` ở trạng thái `Exited (0)` (hai container này chỉ chạy một lần để tạo bucket và topic).

Xem nhật ký khi cần: `docker compose logs -f kafka` (hoặc `silo`, `mosquitto`).

**Bước 4. Kiểm tra từng thành phần**

- Kho S3: mở `http://localhost:9001`, đăng nhập bằng `S3_USER` và `S3_PASSWORD` trong `.env`; phải thấy bucket `lakehouse`.
- Topic Kafka: `docker compose logs kafka-init` phải liệt kê topic `aq.telemetry.raw`.
- MQTT (không cần Python):

```bash
docker compose exec mosquitto mosquitto_sub -t "test/#" -C 1 &
docker compose exec mosquitto mosquitto_pub -t "test/hello" -m "xin chao"
```

**Bước 5. Chạy ba script kiểm tra tích hợp**

```bash
docker compose exec spark python scripts/smoke/smoke_1_delta_s3.py
docker compose exec spark python scripts/smoke/smoke_2_kafka_to_delta.py
docker compose exec spark python scripts/smoke/smoke_3_mqtt.py
```

- `smoke_1`: Spark ghi và đọc bảng Delta trên S3. Lần đầu sẽ tải JAR (vài trăm MB), nên chậm; các lần sau dùng cache.
- `smoke_2`: gửi 20 gói vào Kafka, Spark Structured Streaming ghi vào Delta rồi chạy lại từ checkpoint để kiểm tra không sinh bản ghi trùng (mô phỏng pipeline P1 ở Chương 3).
- `smoke_3`: gửi và nhận một gói qua MQTT với QoS 1.

Mỗi script kết thúc bằng dòng `KIEM TRA ... THANH CONG`. Nếu cả ba thành công thì môi trường đã sẵn sàng cho tuần 6.

**Bước 6. Dừng và dọn dẹp**

```bash
docker compose down        # dừng, giữ dữ liệu
docker compose down -v     # dừng và XÓA toàn bộ dữ liệu trong các volume
```

## 4. Địa chỉ kết nối

| Từ đâu | Kho S3 | Kafka | MQTT |
| --- | --- | --- | --- |
| Bên trong các container | `http://silo:9000` | `kafka:9092` | `mosquitto:1883` |
| Từ máy host | `http://localhost:9000` | `localhost:29092` | `localhost:1883` |

Spark đọc và ghi S3 bằng đường dẫn `s3a://lakehouse/...` với `path.style.access=true`.

## 5. Lỗi thường gặp

| Hiện tượng | Nguyên nhân và cách xử lý |
| --- | --- |
| `pull access denied for minio/minio` | MinIO đã gỡ image khỏi Docker Hub. Bộ này dùng `pgsty/silo` (fork cộng đồng); không đổi lại thành `minio/minio`. |
| Không kéo được `apache/kafka:4.3.0` | Đổi `KAFKA_IMAGE` trong `.env` sang `apache/kafka:4.0.0` rồi chạy lại. |
| `s3-init` hoặc `kafka-init` thoát với lỗi | Xem `docker compose logs s3-init` hoặc `kafka-init`. Thường do dịch vụ chưa sẵn sàng; chạy `docker compose up -d` lại. |
| Script Spark báo `NoClassDefFoundError`, `ClassNotFoundException` hoặc lỗi phiên bản | Sai cặp phiên bản Spark, Delta, Hadoop. Giữ nguyên cặp PySpark 4.0.1, Delta 4.0.1, hadoop-aws 3.4.1 (xem `spark/Dockerfile` và `scripts/common.py`). |
| Spark lỗi `Unable to load AWS credentials` hoặc `403` | Kiểm tra `S3_USER` và `S3_PASSWORD` trong `.env` rồi `docker compose up -d` lại. |
| Spark lỗi `The specified bucket does not exist` | Chạy `docker compose up -d s3-init` rồi xem log để bảo đảm bucket đã được tạo. |
| Client trên máy host không nối được Kafka | Dùng `localhost:29092`, không dùng `kafka:9092` (địa chỉ này chỉ có trong mạng Docker). |
| Spark hết bộ nhớ hoặc container bị tắt | Tăng bộ nhớ cho Docker; hoặc giảm `spark.driver.memory` trong `scripts/common.py`. |
| Cổng đã bị chiếm | Đổi cổng bên trái dấu hai chấm trong `docker-compose.yml` (ví dụ `"19000:9000"`). |

## 6. Ghi chú cho báo cáo (Chương 4)

- **Thay MinIO bằng SILO.** Kế hoạch ghi MinIO, nhưng MinIO không còn phát hành image cộng đồng (repo đã lưu trữ; image `minio/minio` đã bị gỡ khỏi Docker Hub vào tháng 9/2026). Bộ này dùng SILO của dự án Pigsty, một fork cộng đồng giữ nguyên giao diện S3 và các biến cấu hình. Nên ghi rõ trong báo cáo lý do thay đổi và rằng đây là fork do cộng đồng duy trì (giấy phép AGPLv3). Các phương án thay thế khác cùng loại gồm RustFS, SeaweedFS và Garage.
- **Cặp phiên bản.** Delta Lake 4.0.x đi cùng Spark 4.0.x, và Spark 4.0.x dùng Hadoop 3.4.1. Các phiên bản mới hơn đã có (ví dụ Delta 4.1 yêu cầu Spark 4.0.1 hoặc 4.1.0 và Java 17), nhưng khi nâng cấp phải đổi cả cặp.
- **Ghi đồng thời vào bảng Delta trên S3.** Tài liệu Delta Lake (các bản đã tra: 2.0 đến 3.3) cho biết ở chế độ mặc định, ghi đồng thời vào cùng một bảng trên S3 chỉ an toàn khi đến từ một Spark driver duy nhất; nhiều driver cùng ghi có thể mất dữ liệu vì S3 thiếu cơ chế "put-if-absent". Thiết kế ở Chương 3 có nhiều tiến trình tác động lên cùng bảng (streaming P1, P2; batch P3 đến P6, gồm cả compaction). Ở Chương 4 cần quyết định cách tránh xung đột, ví dụ chạy mọi tác vụ ghi trong một ứng dụng Spark duy nhất, hoặc lên lịch bảo trì khi không có luồng ghi; và cần kiểm tra xem phiên bản Delta 4.x và kho SILO có hỗ trợ cách ghi an toàn hơn hay không. Điều này chưa được kiểm chứng cho Delta 4.x.
- **Giới hạn của môi trường này.** Spark chạy ở chế độ local trong một container, đủ cho kịch bản S0 và S1; kịch bản S2 (50 trạm, 0,5 giây) có thể cần thêm tài nguyên và sẽ được đo ở Chương 4.
