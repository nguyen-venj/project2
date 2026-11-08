# Session 02: Viết, chỉnh sửa Chương 2 (cơ sở lý thuyết) và hoàn thiện mã LaTeX

## 1. Session Information

- **Date:** 2026-11-03
- **AI Tool:** Claude (Anthropic, claude.ai)
- **Phase:** Nền tảng và thiết kế (viết báo cáo, Chương 2)
- **Topic:** Viết bản nháp Chương 2, chỉnh sửa theo phản hồi, kiểm chứng nguồn, xuất mã LaTeX
- **Objective:** Có Chương 2 chỉ giữ khái niệm và nguyên lý (không lan sang chọn công nghệ và triển khai), bổ sung lý thuyết còn thiếu về data pipeline, sửa các điểm kỹ thuật chưa chính xác và có mã LaTeX biên dịch được.

Phiên này tiếp nối Session 02 (chốt lakehouse, kế hoạch 14 tuần, nghiên cứu cơ sở, dàn ý chương lý thuyết).

## 2. Problem Description

Sau khi có dàn ý, nhóm cần một bản viết chi tiết của Chương 2. Bản nháp đầu tiên bị nhận xét ở hai điểm: thiếu phần lý thuyết về data pipeline, và nội dung lan man sang việc chọn công nghệ và triển khai cụ thể vốn thuộc Chương 3 (phân tích, thiết kế). Ngoài ra, nhóm đã tham khảo thêm và tổng hợp một danh sách các điểm kỹ thuật cần sửa (ngữ nghĩa exactly-once, cách tính VN_AQI, mô tả nhật ký Delta Lake, giới hạn của MQTT QoS 2, tính cộng của các đại lượng đo, các nội dung lý thuyết còn thiếu, cách trình bày, tài liệu tham khảo). Cần sửa lại chương theo danh sách đó và hoàn thiện thành mã LaTeX.

## 3. Prompt / User Input

> Hãy dựa vào các nguồn tài liệu trên, giúp tôi viết chi tiết chương cơ sở lý thuyết theo cấu trúc đã gợi ý để tôi tham khảo

> Tôi thấy đang bị thiếu chỗ lý thuyết nói về data pipeline và cũng đang bị lan man quá đà sang việc dùng công nghệ gì ở đây, triển khai cụ thể thế nào (nhiệm vụ của phần phân tích thiết kế, triển khai). Tôi đã tham khảo và tổng hợp thành một file các lưu ý cần chỉnh, hãy sửa lại giúp tôi các điểm cần lưu ý này. Cuối cùng, hoàn thiện thành đoạn mã latex phần chương này sau khi đã chỉnh sửa.

(Kèm file `Tong_hop_diem_can_sua_chuong_2.pdf` do nhóm tổng hợp.)

> Lưu phiên làm việc, tính từ sau phiên trước đó đến hiện tại

## 4. AI Response Summary

- **Bản nháp Chương 2:** AI viết các mục 2.1 đến 2.9 theo dàn ý đã gợi ý, đặt trong một Claude Doc, có trích dẫn [1]–[12] và các dòng đánh dấu chỗ cần chốt.
- **Chỉnh sửa theo phản hồi:** AI viết lại toàn bộ chương theo bố cục đề xuất trong file phản hồi (11 mục), gồm các thay đổi chính:
  - Thêm mục mới về data pipeline và điều phối (các lớp chức năng, batch/streaming, Lambda/Kappa, idempotency, ngữ nghĩa giao nhận, DAG).
  - Sửa mục Spark và Delta: không khẳng định tự động exactly-once; nêu điều kiện (nguồn phát lại được, checkpoint, đích idempotent) và lưu ý `foreachBatch`.
  - Sửa mô tả Delta Lake: nhật ký `_delta_log` ghi các hành động giao dịch, checkpoint định kỳ (có thể là Parquet) giúp giảm thời gian đọc lại log.
  - Bổ sung giới hạn của MQTT QoS 2 (chỉ trong một chặng giao thức) và bảng bảo đảm theo từng chặng.
  - Viết lại phần VN_AQI theo Quyết định 1459/QĐ-TCMT: các thông số, quy tắc dữ liệu, Nowcast, AQI giờ, AQI ngày, bảng ngưỡng, thang đánh giá; bỏ phần tính theo công thức chung và bảng ngưỡng US AQI chưa kiểm chứng.
  - Thêm mục chuỗi thời gian, dữ liệu thời tiết, chất lượng dữ liệu và observability.
  - Làm mềm các khẳng định tuyệt đối khi so sánh warehouse, lake và lakehouse.
  - Chuyển chi tiết triển khai (số trạm, tốc độ dữ liệu, thiết kế Bronze/Silver/Gold, fact/dimension cụ thể, bảng quy tắc, lựa chọn công nghệ) sang Chương 3; xóa các dòng giữ chỗ.
- **Kiểm chứng nguồn:** AI đọc toàn văn Quyết định 1459/QĐ-TCMT và các trang nguồn của các tài liệu [Jain 2023], [Miletić 2023], [Jesi 2025], [Vũ Vân Thanh 2021]; tra thêm đặc tả nhật ký Delta, tài liệu Spark Structured Streaming và đặc tả MQTT.
- **Xuất LaTeX:** AI tạo mã LaTeX cho chương, file tài liệu tham khảo và file mẫu để biên dịch thử, biên dịch bằng XeLaTeX (22 trang gồm mục lục), không có lỗi và không còn dòng tràn lề.

## 5. Implementation / Verification

**Áp dụng:**

- Chương 2 được viết lại theo bố cục mới và xuất thành mã LaTeX.
- Hai hình minh họa (luồng Medallion, các lớp của data pipeline) được vẽ bằng TikZ; các bảng dùng `tabularx` và `booktabs`.

**Đã kiểm chứng trong phiên này:**

- Nội dung phần VN_AQI được đối chiếu trực tiếp với văn bản Quyết định 1459/QĐ-TCMT; công thức Nowcast và bảng ngưỡng cũng khớp với bài báo của Đại học Đà Nẵng.
- Thông tin thư mục của bốn tài liệu: Jain và cộng sự (CIDR 2023), Miletić và cộng sự (2023), Jesi, Odorizzi, Mazzini (2025), Vũ Vân Thanh và cộng sự (2021).
- Mã LaTeX biên dịch được bằng XeLaTeX và đã xem trực quan các trang chính (hình, công thức, bảng, danh mục tài liệu tham khảo).

**Chưa kiểm chứng, cần nhóm kiểm tra:**

- Các khẳng định về Delta log, Spark và MQTT dựa trên kết quả tìm kiếm và tóm tắt, chưa đọc toàn văn đặc tả; đường dẫn `PROTOCOL.md` của Delta chưa được mở trực tiếp.
- Thông tin thư mục của Kersting và cộng sự (2017), ESTemd (tác giả), và các trang của một số bài báo; ba tài liệu nền (Kimball và Ross, Akidau và cộng sự, Kleppmann) chưa được mở trong phiên này.
- Bản Quyết định 1459 đọc được từ trang cem.gov.vn có phần đầu để trống số và ngày; số hiệu và ngày ban hành được lấy theo tên file và các tài liệu trích dẫn khác.
- Văn bản không nêu tỉ lệ dữ liệu tối thiểu để tính trung bình giờ hay ngày (chỉ có quy tắc cho Nowcast); điểm này được ghi rõ là cần quy ước ở Chương 3.
- Bản Claude Doc của Chương 2 là bản nháp cũ, chưa được cập nhật theo bản chỉnh sửa.


## 6. Results

- Bản nháp Chương 2 (Claude Doc), nay đã lỗi thời so với bản chỉnh sửa.
- Bản Chương 2 đã chỉnh sửa dưới dạng LaTeX: `chuong2_co_so_ly_thuyet.tex`.
- Danh mục tài liệu tham khảo của chương: `tai_lieu_tham_khao_chuong2.tex` (18 mục).
- File mẫu biên dịch thử: `main_bien_dich_thu.tex` và bản PDF xem thử `Chuong2_ban_xem_thu.pdf`.
- Chi tiết triển khai được tách khỏi Chương 2 để làm nội dung cho Chương 3.
- Log phiên làm việc theo mẫu (file này).

## 7. Human Contribution and Evaluation

Các quyết định và công việc do nhóm thực hiện, theo những gì ghi nhận trong cuộc trò chuyện:

- Yêu cầu viết chi tiết Chương 2 dựa trên các nguồn đã khảo sát và dàn ý đã thống nhất.
- Tự đánh giá bản nháp và chỉ ra hai vấn đề: thiếu lý thuyết về data pipeline và nội dung lan sang chọn công nghệ, triển khai.
- Tham khảo thêm và tổng hợp danh sách các điểm kỹ thuật cần sửa, kèm thứ tự ưu tiên chỉnh sửa, thành một file riêng.
- Quyết định phạm vi: Chương 2 chỉ giữ khái niệm và nguyên lý, chi tiết triển khai thuộc Chương 3.
- Yêu cầu hoàn thiện chương dưới dạng mã LaTeX và yêu cầu lưu lại phiên làm việc.

## 8. References / Evidence

- Conversation reference: [Liên kết hoặc ID cuộc trò chuyện: nhóm tự bổ sung]
- Claude Doc (bản nháp Chương 2, chưa cập nhật): https://claude.ai/artifact/UxgZAnX9ckRzDnhkwznwVk
- File phản hồi của nhóm: `Tong_hop_diem_can_sua_chuong_2.pdf`
- Related source code (LaTeX): `chuong2_co_so_ly_thuyet.tex`, `tai_lieu_tham_khao_chuong2.tex`, `main_bien_dich_thu.tex`
- Screenshots: `docs/ai-logs/assets/` (không có cho phiên này); bản PDF xem thử: `Chuong2_ban_xem_thu.pdf`
- Các nguồn AI đã tra hoặc đọc trong phiên:
  - Quyết định 1459/QĐ-TCMT: https://cem.gov.vn/storage/news_file_attach/QD%201459%20TCMT%20ngay%2012.11.2019%20AQI.pdf
  - Hệ thống IoT quan trắc dựa trên VN_AQI (Đại học Đà Nẵng, 2021): https://jst-ud.vn/jst-ud/article/download/7541/5391/6939
  - Analyzing and Comparing Lakehouse Storage Systems (CIDR 2023): https://vldb.org/cidrdb/2023/analyzing-and-comparing-lakehouse-storage-systems.html
  - A Data Streaming Architecture for Air Quality Monitoring in Smart Cities (2023): https://rfos.fon.bg.ac.rs/handle/123456789/2723
  - Regional IoT Data Integration in a Big-Data Framework (2025): https://sfera.unife.it/handle/11392/2624514
  - Đặc tả MQTT 5.0 (OASIS): https://docs.oasis-open.org/mqtt/mqtt/v5.0/cs01/mqtt-v5.0-cs01.html
  - Các nguồn đã dùng ở Session 02 (Lakehouse CIDR 2021, Delta Lake VLDB 2020, tài liệu medallion, EPA AQI 2024)

## 9. Conclusion

Phiên này biến dàn ý thành Chương 2 đầy đủ, sửa theo phản hồi của nhóm và xuất ra mã LaTeX biên dịch được. Đóng góp chính là chương có phạm vi đúng (khái niệm và nguyên lý), có phần lý thuyết về data pipeline, mô tả VN_AQI bám sát văn bản gốc và các khẳng định về exactly-once, Delta log, MQTT QoS 2 được viết thận trọng hơn. Các việc còn lại: kiểm chứng các nguồn nêu ở mục 5, rà soát và viết lại theo giọng văn của nhóm, rồi chuyển các nội dung triển khai đã tách ra sang Chương 3 (cấu hình nguồn dữ liệu, thiết kế Bronze/Silver/Gold, mô hình fact và dimension, quy tắc kiểm tra, chỉ số giám sát, chọn công nghệ và chuẩn AQI chính thức).
