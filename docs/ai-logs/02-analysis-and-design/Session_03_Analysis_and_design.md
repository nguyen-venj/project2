# Session 03: Viết Chương 3 (phân tích và thiết kế hệ thống)

## 1. Session Information

- **Date:** 2026-11-08
- **AI Tool:** Claude (Anthropic, claude.ai)
- **Phase:** Phân tích và thiết kế (viết báo cáo, Chương 3)
- **Topic:** Chương 3: phát biểu bài toán, phân tích yêu cầu, áp dụng phương pháp thiết kế đã chọn; điều chỉnh phạm vi chương; bổ sung phân tích và thiết kế data pipeline
- **Objective:** Có Chương 3 viết ở mức phân tích và thiết kế logic, đúng phạm vi (không chứa phần lựa chọn công nghệ và triển khai), có phần phân tích và thiết kế data pipeline, xuất dưới dạng mã LaTeX biên dịch được.

Phiên này tiếp nối Session 02 (viết và chỉnh sửa Chương 2).

## 2. Problem Description

Sau khi hoàn thiện Chương 2 (cơ sở lý thuyết), nhóm cần viết Chương 3 gồm bài toán và việc áp dụng phương pháp thiết kế đã chọn để thiết kế hệ thống. Trong quá trình làm, nhóm điều chỉnh phạm vi chương ở hai điểm: phần lựa chọn công nghệ phải chuyển sang Chương 4 (triển khai, thử nghiệm, đánh giá) và chương còn thiếu phần phân tích và thiết kế pipeline. Chương 2 được giữ nguyên, không viết lại.

## 3. Prompt / User Input

> Tiếp theo, tôi muốn viết phần Phân tích thiết kế. Trong đó cần có bài toán và áp dụng phương pháp thiết kế đã chọn để thiết kế.

Trả lời các câu hỏi chốt lựa chọn:
- Phương pháp thiết kế đã chọn: Medallion + Kimball (như Chương 2)
- Message broker cho tầng thu nhận: MQTT rồi chuyển sang Kafka
- Định dạng bảng lakehouse: Delta Lake

> Theo tôi, phần lựa chọn công nghệ sẽ nên để ở phần Triển khai: lựa chọn giải pháp kỹ thuật cụ thể và thực hiện triển khai, thử nghiệm, đánh giá. Chỉ làm lại phần phân tích thiết kế này, không cần viết lại phần cơ sở lý thuyết

> Chương này tôi thấy thiếu phần phân tích và thiết kế pipeline, cần bổ sung

> Lưu phiên làm việc

## 4. AI Response Summary

- **Đề xuất dàn ý Chương 3** và xin chốt ba lựa chọn nền (phương pháp thiết kế, chuỗi MQTT sang Kafka, Delta Lake).
- **Bản viết đầu tiên của Chương 3** (12 mục) gồm: phát biểu bài toán, phân tích yêu cầu (chức năng, phi chức năng, ước lượng khối lượng với ba kịch bản S0 đến S2), quy trình thiết kế bảy bước, lựa chọn công nghệ, kiến trúc tổng thể, bộ giả lập, Bronze, Silver, Gold theo bốn bước Kimball, phục vụ, điều phối và giám sát, thiết kế thực nghiệm.
- **Đọc lại Quyết định 1459/QĐ-TCMT** trước khi viết Gold và phát hiện một câu ở Chương 2 diễn giải quá mức (khẳng định ngày VN_AQI không trùng ngày dương lịch); AI sửa hai chỗ trong Chương 2. Phát hiện thêm một ví dụ mẫu của văn bản có giá trị AQI của NO₂ giờ không khớp công thức (59,35 so với 60), được ghi nhận trong phần kiểm thử của chương.
- **Làm lại Chương 3 theo yêu cầu điều chỉnh:** bỏ mục lựa chọn công nghệ và thay bằng mục thành phần logic kèm yêu cầu đối với giải pháp kỹ thuật (làm tiêu chí chọn ở Chương 4); gỡ mọi tên công nghệ cụ thể; đổi các cột metadata `kafka_*` thành `source_*`; bỏ mục thiết kế thực nghiệm (chuyển sang Chương 4).
- **Bổ sung mục 3.6 Phân tích và thiết kế data pipeline:** phân tích đặc trưng luồng dữ liệu, sáu pipeline con P1 đến P6 và sơ đồ luồng, ngữ nghĩa giao nhận theo chặng, khóa và idempotency, hợp đồng dữ liệu và tiến hóa schema, sự cố và chạy bù ba mức, điều kiện kích hoạt và phụ thuộc, ngân sách độ trễ, truy vết và nhật ký chạy `ops.pipeline_run_log`. Cập nhật các chỗ liên quan (gói tin thêm `schema_ver`, bảng fact thêm `run_id`, phần giới thiệu, bảng quy trình, phần tổng kết).

## 5. Implementation / Verification

**Áp dụng:**

- Chương 3 được viết thành mã LaTeX (`chuong3_phan_tich_thiet_ke.tex`), dùng lại tài liệu tham khảo của Chương 2.
- Các hình minh họa (kiến trúc logic, luồng dữ liệu giữa các pipeline con) vẽ bằng TikZ.
- File mẫu `main_bien_dich_thu.tex` được cập nhật để biên dịch cả hai chương.

**Đã kiểm chứng trong phiên này:**

- Đọc lại văn bản Quyết định 1459/QĐ-TCMT để đối chiếu định nghĩa trung bình 24 giờ, quy tắc AQI ngày và ví dụ mẫu.
- Biên dịch bằng XeLaTeX nhiều lần: bản cuối 45 trang (gồm mục lục), không còn lỗi hay cảnh báo tham chiếu; đã xem trực quan các trang có hình và bảng chính.

**Chưa kiểm chứng, cần nhóm xác nhận:**

- Các tham số mặc định (chu kỳ kích hoạt 10 giây, watermark 10 phút, trễ 15 phút, ngưỡng đầy đủ 75%, 6/8 và 18/24 giờ, tỉ lệ lỗi chèn, các mục tiêu độ trễ) đều là đề xuất của AI, không phải quy định của văn bản.
- Quy ước gán nhãn giờ theo thời điểm kết thúc cửa sổ là quyết định thiết kế; văn bản VN_AQI không định nghĩa tường minh nhãn giờ.
- Giả định mỗi gói JSON khoảng 300 byte để ước lượng dung lượng cần đo lại.
- Nhận định ghi theo giao dịch có điểm kiểm thì chạy lại không sinh trùng cần kiểm chứng khi triển khai.
- Bảng danh sách trạm (tên 5 quận, tọa độ) còn để trống; các điểm chưa kiểm chứng của Session 03 về tài liệu tham khảo vẫn còn hiệu lực.
- Bản Claude Doc của Chương 2 vẫn là bản nháp cũ.


## 6. Results

- Chương 3 hoàn chỉnh ở mức phân tích và thiết kế logic gồm 13 mục: phát biểu bài toán; phân tích yêu cầu; phương pháp thiết kế áp dụng; thành phần logic và yêu cầu đối với giải pháp; kiến trúc tổng thể; phân tích và thiết kế data pipeline; bộ giả lập IoT; thu nhận và Bronze; Silver; Gold theo mô hình chiều; phục vụ, dashboard và cảnh báo; điều phối, kiểm tra chất lượng và giám sát; tổng kết.
- Chương 2 được sửa hai câu về định nghĩa ngày trong VN_AQI.
- Các file đầu ra: `chuong3_phan_tich_thiet_ke.tex`, `chuong2_co_so_ly_thuyet.tex` (đã sửa), `main_bien_dich_thu.tex`, bản xem thử `Chuong2_Chuong3_ban_xem_thu.pdf`.
- Phạm vi các chương được phân định lại: Chương 3 chỉ phân tích và thiết kế; Chương 4 sẽ chứa lựa chọn giải pháp kỹ thuật, triển khai, thử nghiệm và đánh giá.
- Log phiên làm việc theo mẫu (file này).

## 7. Human Contribution and Evaluation

Các quyết định và công việc do nhóm thực hiện, theo những gì ghi nhận trong cuộc trò chuyện:

- Yêu cầu viết Chương 3 gồm bài toán và áp dụng phương pháp thiết kế đã chọn.
- Chốt phương pháp thiết kế (Medallion kết hợp Kimball), chuỗi thu nhận (MQTT rồi Kafka) và định dạng bảng (Delta Lake).
- Quyết định phạm vi: lựa chọn công nghệ, triển khai, thử nghiệm và đánh giá thuộc Chương 4.
- Nhận xét chương còn thiếu phần phân tích và thiết kế pipeline và yêu cầu bổ sung.
- Yêu cầu lưu phiên làm việc theo mẫu đã thống nhất.


## 8. References / Evidence

- Conversation reference: [Liên kết hoặc ID cuộc trò chuyện: nhóm tự bổ sung]
- Related source code (LaTeX): `chuong3_phan_tich_thiet_ke.tex`, `chuong2_co_so_ly_thuyet.tex`, `tai_lieu_tham_khao_chuong2.tex`, `main_bien_dich_thu.tex`
- Screenshots: `docs/ai-logs/assets/` (không có cho phiên này); bản PDF xem thử: `Chuong2_Chuong3_ban_xem_thu.pdf`
- Nguồn AI đã đọc lại trong phiên: Quyết định 1459/QĐ-TCMT, https://cem.gov.vn/storage/news_file_attach/QD%201459%20TCMT%20ngay%2012.11.2019%20AQI.pdf
- Chương 3 dùng lại các tài liệu tham khảo đã nêu ở Session 02 và Session 03, không thêm mục mới.

## 9. Conclusion

Phiên này tạo ra Chương 2 với phạm vi đúng: từ bài toán và yêu cầu, qua phương pháp thiết kế (Medallion và Kimball), đến kiến trúc logic, thiết kế pipeline, thiết kế các lớp dữ liệu, phục vụ, điều phối và giám sát. Đóng góp chính là phần thiết kế pipeline có đủ phân tích luồng, ngữ nghĩa giao nhận theo chặng, idempotency, hợp đồng dữ liệu, xử lý sự cố, điều kiện kích hoạt và truy vết, cùng việc sửa một diễn giải chưa chính xác ở Chương 2. Các việc còn lại: điền danh sách trạm, rà soát các tham số đề xuất và quy ước nhãn giờ, viết Chương 3 (chọn giải pháp kỹ thuật theo các tiêu chí ở mục 2.4, triển khai, thử nghiệm mở rộng và đánh giá), và kiểm chứng các nguồn còn tồn đọng từ Session 02.
