# Session 01: Chọn kiến trúc lakehouse, kế hoạch 14 tuần và nghiên cứu cơ sở

## 1. Session Information

- **Date:** 2026-10-31
- **AI Tool:** Claude (Anthropic, claude.ai)
- **Phase:** Nền tảng và thiết kế (giai đoạn lập kế hoạch, chưa triển khai)
- **Topic:** Chọn lakehouse thay vì data warehouse, kế hoạch làm việc 14 tuần, nghiên cứu cơ sở, dàn ý chương cơ sở lý thuyết
- **Objective:** Quyết định kiến trúc lưu trữ cho đồ án theo dõi chất lượng không khí và thời tiết, lập kế hoạch làm việc từ tuần 3 đến tuần 16 và thu thập nền tảng lý thuyết cho đồ án.

## 2. Problem Description

Đồ án có tên "Xây dựng lakehouse và đường ống dữ liệu theo dõi chất lượng không khí và thời tiết". Hệ thống giả lập 5 trạm quan trắc IoT tại 5 quận ở Hà Nội, mỗi cảm biến gửi gói tin định kỳ (mặc định 5 giây, có thể thay đổi tần suất). Mục đích:

- quyết định dùng data warehouse hay lakehouse cho bài toán này,
- có kế hoạch làm việc 14 tuần (tuần 3–16) với mục tiêu và công việc rõ ràng cho từng tuần,
- tìm hiểu các nghiên cứu cơ sở về lakehouse và phương pháp thiết kế,
- có dàn ý cho chương cơ sở lý thuyết của đồ án.

## 3. Prompt / User Input

> Hãy phân tích xem nên dùng data warehouse hay lake house cho bài toán này, giải thích ngắn gọn lý do

(Ngữ cảnh đi kèm: giả lập 5 trạm IoT ở 5 quận Hà Nội, cảm biến bắn gói tin 5 giây một lần.)

> Tôi mong muốn có thể mở rộng, vậy thì chốt sẽ dùng lakehouse, tôi có thể thay đổi tần suất bắn gói tin cho phù hợp. Hãy tạo cho tôi bản kế hoạch làm việc hiệu quả trong 14 tuần từ tuần 3 đến tuần 16, trong đó cần nêu rõ mục tiêu của từng tuần và các công việc cần làm, không nhất thiết là một tuần 1 có 1 công việc

> Hãy tạo thành dạng bảng trên word

> Tôi chốt lại chủ đề: "Xây dựng lakehouse và đường ống dữ liệu theo dõi chất lượng không khí và thời tiết". Bây giờ hãy giúp tôi tìm hiểu chi tiết về các các nghiên cứu cơ sở (lakehouse & liên quan, phương pháp thiết kế...)

> Gợi ý cho tôi dàn ý chương cơ sở lý thuyết của đồ án

> Với những phiên quan trọng, tạo Markdown cho dễ đọc theo cấu trúc mẫu này để thống nhất


## 4. AI Response Summary

- **Chọn kiến trúc:** Với khoảng 1 bản ghi mỗi giây (xấp xỉ 86.400 bản ghi mỗi ngày, 31 triệu mỗi năm), dữ liệu nhỏ và một warehouse đã đủ về mặt kỹ thuật. Lakehouse được lựa chọn nhờ giữ được dữ liệu thô, schema linh hoạt, thống nhất streaming và batch, và mở đường cho ML, chứ không vì khối lượng dữ liệu. Khi bảo vệ cần nêu đúng lý do này.
- **Kế hoạch 14 tuần:** Chia 5 giai đoạn: nền tảng và thiết kế (tuần 3–5), nguồn dữ liệu và ingestion (6–7), xử lý và tổng hợp (8–10), chất lượng và đánh giá (11–13), hoàn thiện (14–16). MVP cần chạy được trước hết tuần 9, và báo cáo được viết song song với làm hệ thống.
- **Sản phẩm của kế hoạch:** một Claude Doc và một file Word trình bày kế hoạch dạng bảng.
- **Nghiên cứu cơ sở:** tóm tắt bài báo lakehouse (CIDR 2021), bài Delta Lake (VLDB 2020), bài so sánh Delta Lake, Hudi và Iceberg (CIDR 2023), tài liệu kiến trúc medallion, kiến trúc Lambda và Kappa, chỉ số VN_AQI (Quyết định 1459/QĐ-TCMT) và bản cập nhật AQI 2024 của US EPA, cùng các pipeline IoT chất lượng không khí liên quan.
- **Dàn ý chương lý thuyết:** 9 mục, từ warehouse, lake và lakehouse, qua medallion, streaming, mô hình hóa chiều, AQI, chất lượng dữ liệu, đến nghiên cứu liên quan và tóm tắt chương.

## 5. Implementation / Verification

**Triển khai:** Phiên này chưa có mã nguồn nào được triển khai. Các đề xuất của AI được dùng làm quyết định và tài liệu làm việc của dự án:

- lakehouse là kiến trúc lưu trữ,
- tên đề tài đã chốt,
- cấu trúc kế hoạch 14 tuần (bản Word dạng bảng),
- dàn ý chương lý thuyết làm khung để viết.

**Tình trạng kiểm chứng:**

- AI mới đọc phần tóm tắt và đoạn trích của các nguồn, chưa đọc toàn văn các bài báo.
- Các điểm cần đối chiếu với văn bản gốc: chi tiết cách tính VN_AQI (trung bình giờ và ngày) trong Quyết định 1459/QĐ-TCMT, bảng so sánh Delta Lake, Iceberg và Hudi, và nhận định chưa có công trình trong nước đánh giá khả năng mở rộng của lakehouse cho dữ liệu chất lượng không khí.
- Các nội dung về mô hình hóa chiều, event time và watermark, công cụ kiểm tra chất lượng dữ liệu trong dàn ý được viết từ kiến thức nền, chưa kiểm tra với nguồn trong phiên này.

*[Đã đọc tổng quát các kiến thức liên quan, chốt cách tính chỉ số AQI theo VN_AQI]*

## 6. Results

- Đã ghi nhận quyết định kiến trúc: lakehouse.
- Đã chốt tên đề tài.
- Đã có kế hoạch 14 tuần dưới dạng Claude Doc và file Word `Ke_hoach_14_tuan.docx` (dạng bảng, khổ ngang).
- Đã có bản tổng hợp nghiên cứu cơ sở và thứ tự đọc đề xuất.
- Đã có dàn ý chương cơ sở lý thuyết.
- Đã tạo log phiên làm việc theo cấu trúc mẫu (file này).

## 7. Human Contribution and Evaluation

Các quyết định và công việc do nhóm thực hiện, theo những gì ghi nhận trong cuộc trò chuyện:

- Xác định phạm vi đồ án: 5 trạm ở 5 quận Hà Nội, gói tin 5 giây, tần suất có thể thay đổi.
- Quyết định dùng lakehouse để đảm bảo khả năng mở rộng.
- Chốt tên đề tài chính thức.
- Đặt yêu cầu cho kế hoạch (tuần 3–16, mục tiêu và công việc từng tuần) và chọn định dạng đầu ra (Claude Doc, bảng Word).
- Định hướng phạm vi nghiên cứu (lakehouse, công trình liên quan, phương pháp thiết kế) và yêu cầu dàn ý chương lý thuyết.
- Xác định cấu trúc mẫu cho log phiên làm việc có dùng AI.

## 8. References / Evidence

- Conversation reference: [Liên kết hoặc ID cuộc trò chuyện: nhóm tự bổ sung]
- Claude Doc (kế hoạch 14 tuần): https://claude.ai/artifact/8ysBm8e8fz8vKLbhifvDkr
- File Word: `Ke_hoach_14_tuan.docx`
- Related source code: chưa có (giai đoạn lập kế hoạch)
- Screenshots: `docs/ai-logs/assets/` (phiên này không có)
- Các nguồn AI đã tham khảo:
  - Lakehouse (CIDR 2021): https://mail.vldb.org/cidrdb/papers/2021/cidr2021_paper17.pdf
  - Delta Lake (VLDB 2020): https://vldb.org/pvldb/vol13/p3411-armbrust.pdf
  - Analyzing and Comparing Lakehouse Storage Systems (CIDR 2023): https://mail.vldb.org/cidrdb/papers/2023/p92-jain.pdf
  - Tài liệu kiến trúc medallion: https://docs.databricks.com/aws/lakehouse/medallion
  - VN_AQI, Quyết định 1459/QĐ-TCMT: https://cem.gov.vn/storage/news_file_attach/QD%201459%20TCMT%20ngay%2012.11.2019%20AQI.pdf
  - Cập nhật AQI 2024 của US EPA: https://www.epa.gov/system/files/documents/2024-02/pm-naaqs-air-quality-index-fact-sheet.pdf
  - Pipeline IoT chất lượng không khí liên quan: https://sfera.unife.it/handle/11392/2624514 (Emilia Romagna, Kafka, Spark và Iceberg), https://rfos.fon.bg.ac.rs/handle/123456789/2723 (MQTT sang Kafka), https://jst-ud.vn/jst-ud/article/download/7541/5391/6939 (trạm tính VN_AQI, Đại học Đà Nẵng)

## 9. Conclusion

Phiên này chốt được kiến trúc (lakehouse), tên đề tài và kế hoạch làm việc, đồng thời cho đồ án một nền tảng lý thuyết có nguồn và một dàn ý chương. Đóng góp chính là điểm xuất phát rõ ràng cho tuần 3–5: danh sách công nghệ cần chọn, khung để viết Chương 1–2 và danh sách nguồn cần đọc toàn văn. Các việc còn lại là kiểm chứng các nguồn nêu ở mục 5, chốt lựa chọn công nghệ (Kafka hay MQTT, Delta hay Iceberg, Trino hay DuckDB, Grafana hay Superset) và chốt chuẩn AQI chính thức.
