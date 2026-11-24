# Tuần 6: Bộ giả lập IoT và luồng MQTT sang Kafka

Mục tiêu theo kế hoạch: có luồng dữ liệu giả lập đủ thực tế, gồm bộ giả lập 5 trạm ở 5 quận, tần suất cấu hình được (mặc định 5 giây), dữ liệu có quy luật theo giờ và mùa kèm nhiễu, chủ động chèn lỗi (thiếu, ngoại lệ, trùng, đến trễ, sai thứ tự), đẩy vào MQTT rồi sang Kafka. Kết quả đầu ra: simulator chạy ổn định, có tham số tần suất và số trạm.

## 1. Các thành phần mới

```
config/simulator.yaml             # trạm, mô hình, tỉ lệ lỗi (sửa danh sách 5 quận ở đây)
src/simulator/                    # bộ giả lập (model.py, faults.py, runner.py, publisher.py, main.py)
src/bridge/bridge.py              # bridge MQTT -> Kafka (chạy liên tục, dịch vụ "bridge")
scripts/ops/reconcile_kafka.py    # đối soát: gói đã gửi (nhật ký) so với gói có trong Kafka
tests/test_simulator.py           # 15 bài kiểm thử tự động
docker/app/Dockerfile             # image nhẹ cho simulator và bridge
data/sent_log/                    # nhật ký đối chứng do simulator ghi ra (JSONL + tóm tắt JSON)
```

## 2. Các bước thực hiện

**Bước 1. Điền danh sách trạm.** Mở `config/simulator.yaml`, mục `stations`. File đang tạm dùng 5 quận (Hoàn Kiếm, Ba Đình, Đống Đa, Cầu Giấy, Hà Đông) với tọa độ gần đúng; hãy thay bằng 5 quận bạn đã chọn và điền cùng thông tin vào Bảng 3.1 của Chương 3. Trường `scale` là hệ số mức nền ô nhiễm của từng trạm.

**Bước 2. Dựng lại với dịch vụ mới.** Trong thư mục `do-an-lakehouse-aq`:

```bash
docker compose up -d --build
docker compose ps -a
docker compose logs bridge --tail 20
```

`bridge` phải ở trạng thái chạy và log có dòng "Da noi MQTT ... dang ky aq/+/+/telemetry". Bộ giả lập (`simulator`) không tự khởi động; bạn chạy theo yêu cầu ở các bước dưới.

**Bước 3. Chạy bài kiểm thử tự động** (không cần Kafka hay MQTT):

```bash
docker compose run --rm --entrypoint python simulator -m pytest -q tests
```

Kết quả mong đợi: `15 passed`. Các bài kiểm tra gồm: schema gói tin, tính tái lập theo hạt giống, quy luật theo giờ và mùa, tính chất nhiễu không đổi khi đổi tần suất, tỉ lệ từng loại lỗi đúng cấu hình, gói trễ giữ nguyên `event_time`, không mất gói nào sau khi gửi bù, tách biệt giữa tín hiệu gốc và lỗi.

**Bước 4. Chạy thử không gửi đi (dry-run):**

```bash
docker compose run --rm simulator --dry-run --duration 30 --speedup 0
```

In ra các dòng `topic<TAB>JSON` và bản tóm tắt. Dùng để xem dữ liệu và kiểm tra cấu hình.

**Bước 5. Chạy thật ngắn** (10 phút mô phỏng trong khoảng 1 phút thực):

```bash
docker compose run --rm simulator --stations 5 --interval 5 --duration 600 --speedup 10
```

Cuối lần chạy có `TOM TAT` (số gói khác nhau, số lần gửi, số gói theo từng loại lỗi) và đường dẫn nhật ký `data/sent_log/sent_<mã lần chạy>.jsonl`.

**Bước 6. Kiểm tra bridge và Kafka:**

```bash
docker compose logs bridge --tail 5
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic aq.telemetry.raw --from-beginning \
  --max-messages 5 --property print.key=true
```

Log của bridge in "nhan N, da ghi Kafka va xac nhan N". Khóa thông điệp là mã trạm (ST01, ST02...).

**Bước 7. Đối soát (không mất gói):**

```bash
docker compose exec spark python scripts/ops/reconcile_kafka.py --sent-log data/sent_log/sent_<mã lần chạy>.jsonl
```

Kết quả mong đợi: `DOI SOAT THANH CONG`. Số bản ghi trong Kafka lớn hơn hoặc bằng số lần gửi; chênh lệch dương nghĩa là có gửi lại (at-least-once), không phải lỗi.

**Bước 8. Thử độ bền của bridge** (kiểm tra at-least-once):

```bash
docker compose stop bridge
docker compose run --rm simulator --duration 300 --speedup 10
docker compose start bridge
```

Đợi bridge xử lý hết rồi chạy bước 7 với nhật ký mới: vẫn phải không thiếu gói nào, vì Mosquitto giữ các gói chưa được xác nhận cho phiên của bridge.

**Bước 9. Thử các kịch bản mở rộng:**

```bash
# S1: 20 trạm, mỗi 1 giây
docker compose run --rm simulator --stations 20 --interval 1 --duration 300 --speedup 5
# S2: 50 trạm, mỗi 0,5 giây
docker compose run --rm simulator --stations 50 --interval 0.5 --duration 300 --speedup 2
```

Trạm thứ 6 trở đi được sinh thêm tự động (mã ST06...), mượn quận của các trạm đã khai báo. Quan sát `max_lag_s` trong bản tóm tắt: nếu lớn hơn 0 đáng kể, bộ giả lập không theo kịp nhịp yêu cầu.

## 3. Tham số dòng lệnh

| Tham số | Ý nghĩa |
| --- | --- |
| `--stations N` | số trạm |
| `--interval S` | chu kỳ gửi gói (giây, mô phỏng) |
| `--speedup X` | 1 = thời gian thực; 10 = nhanh gấp 10; 0 = nhanh nhất có thể |
| `--duration S` | thời lượng mô phỏng (giây); bỏ trống thì chạy đến khi nhấn Ctrl+C |
| `--start-time ISO` | thời điểm mô phỏng bắt đầu (UTC), dùng để sinh dữ liệu của một ngày hoặc mùa khác |
| `--seed N` | hạt giống ngẫu nhiên; cùng hạt giống cho cùng dữ liệu gốc |
| `--no-faults` | tắt chèn lỗi |
| `--dry-run` | in ra màn hình, không gửi MQTT |
| `--qos 0/1/2` | mức giao MQTT (mặc định 1) |

## 4. Mô hình dữ liệu và lỗi (tóm tắt)

- **Gói tin** theo schema ở Chương 3: `packet_id`, `station_id`, `seq_no`, `schema_ver`, `event_time` (UTC) cùng 12 đại lượng đo (`pm25`, `pm10`, `co`, `no2`, `so2`, `o3`, `temperature`, `humidity`, `pressure`, `wind_speed`, `wind_dir`, `rainfall`). Nồng độ tính bằng ug/m3.
- **Quy luật:** hồ sơ theo giờ (hai đỉnh giao thông, ozone đỉnh buổi chiều), theo mùa (bụi cao vào mùa đông, ozone cao vào mùa hè), nhiễu tự tương quan. Nhiễu cập nhật với `phi = exp(-dt/tau)` nên tính chất thống kê không đổi khi đổi chu kỳ gửi.
- **Lỗi:** giá trị thiếu, ngoại lệ, kẹt, gói trùng, gói trễ (kèm một phần vượt watermark), mất kết nối rồi gửi bù, giá trị ngoài miền vật lý, đồng hồ lệch. Bộ sinh lỗi tách riêng bộ sinh tín hiệu: bật hoặc tắt lỗi không làm đổi dữ liệu gốc. Lỗi kẹt và mất kết nối tính theo số lần mỗi ngày, các lỗi còn lại tính theo xác suất mỗi gói.
- **Nhật ký đối chứng:** mỗi lần truyền một dòng JSONL (mã gói, trạm, `seq_no`, `event_time`, thời điểm gửi, loại lỗi). Dùng để đối soát ở tuần 7 (số gói gửi so với số gói nhận ở Bronze).

## 5. Lưu ý

- **Tham số mô hình là giả định.** Mức nền, hệ số theo giờ, theo mùa, tỉ lệ lỗi là giá trị đề xuất để dữ liệu có quy luật; không phải số liệu đo thật. Nên nêu rõ trong báo cáo.
- **Hai lỗi bổ sung so với bảng ở Chương 3:** giá trị ngoài miền vật lý (`invalid`) và đồng hồ lệch (`clock_skew`), để có dữ liệu thử các quy tắc Q5 và Q4. Nên bổ sung vào Bảng lỗi ở Chương 3 cho khớp.
- **Phía gửi của MQTT:** nếu tiến trình simulator bị dừng đột ngột, các gói đang chờ xác nhận ở phía client có thể mất. Dừng bằng Ctrl+C hoặc `docker stop` thì simulator gửi nốt các gói còn chờ và ghi nhật ký đầy đủ.
- **Độ phân giải thời điểm gửi** của gói trễ và gói trùng là một chu kỳ mô phỏng.
- **Bridge dùng `manual_ack`** của paho-mqtt: gói chỉ được xác nhận sau khi Kafka ghi nhận. Việc gọi xác nhận từ luồng của producer Kafka chưa được kiểm chứng kỹ trong tài liệu của thư viện, nên bước 8 (thử dừng bridge) là phép thử quan trọng.
- **Giới hạn hàng đợi:** `mosquitto.conf` đặt `max_queued_messages 200000` cho phiên của bridge. Nếu bridge dừng lâu và vượt giới hạn này thì broker bỏ bớt gói.
- **Môi trường đã kiểm tra:** các bài kiểm thử và chế độ dry-run đã chạy ở môi trường của người soạn (15 bài đạt; bộ sinh dữ liệu đạt khoảng 18.700 gói mỗi giây ở kịch bản S2, khi không gửi MQTT). Phần gửi MQTT, bridge và Kafka cần được kiểm chứng trên máy của bạn theo các bước trên.

## 6. Tiêu chí hoàn thành tuần 6

- Bài kiểm thử: `15 passed`.
- Chạy simulator với 5 trạm, 5 giây, vài phút: bridge nhận và ghi Kafka đủ số gói; đối soát báo `DOI SOAT THANH CONG`.
- Thử dừng và bật lại bridge: vẫn không thiếu gói nào.
- Chạy được kịch bản S1 và S2 bằng cách đổi tham số, không sửa mã.
