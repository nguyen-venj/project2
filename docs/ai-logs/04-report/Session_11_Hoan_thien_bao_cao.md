# Session 11: Hoàn thiện báo cáo Đồ án 2 theo mẫu HUST và góp ý kiến trúc (Tuần 14–15)

## 1. Session Information

- **Date:** 2026-12-13
- **AI Tool:** Antigravity (Google Deepmind)
- **Phase:** Hoàn thiện báo cáo (tuần 14–15)
- **Topic:** Bổ sung kiến trúc nền tảng dữ liệu (Data Platform), hoàn thiện Chương 4–5 từ dữ liệu thực nghiệm Tuần 11–13, tích hợp vào mẫu báo cáo HUST (`DA2_VAN_NGUYEN`), sửa lỗi biên dịch `XeLaTeX + Biber` và tinh chỉnh bố cục/typography
- **Objective:** Hoàn chỉnh toàn bộ bản báo cáo Đồ án 2 theo kế hoạch Tuần 14–15 trong `docs/plan/Ke_hoach_do_an_2.docx` và góp ý của giảng viên hướng dẫn, bảo đảm biên dịch sạch trên cả CLI lẫn TeXstudio.

## 2. Problem Description

Bước vào giai đoạn hoàn thiện báo cáo (Tuần 14–15), báo cáo cần giải quyết bốn nhóm vấn đề:
1. **Góp ý từ giảng viên hướng dẫn:** Chương 1 (Cơ sở lý thuyết) mới trình bày rời rạc lakehouse và pipeline mà chưa đặt trong khung kiến trúc tổng thể của một **nền tảng dữ liệu cho phân tích dữ liệu lớn (Big Data Analytics Platform)** phát triển tiếp từ DW/BI truyền thống, và Chương 2 chưa ánh xạ các vùng/thành phần đã thiết kế vào các lớp của nền tảng đó.
2. **Hoàn thiện các chương còn lại:** Báo cáo mới có Chương 1–3; cần viết đầy đủ Chương Kiểm thử, thực nghiệm và đánh giá (tổng hợp toàn bộ số liệu, bảng biểu và 6 biểu đồ 300 DPI từ Tuần 11–13 kèm ảnh chụp SILO/Grafana), Chương Kết luận và hướng phát triển, phần Mở đầu, Lời cảm ơn, Tóm tắt, Danh mục từ viết tắt và bổ sung tài liệu tham khảo công nghệ.
3. **Tích hợp vào mẫu báo cáo HUST (`DA2_VAN_NGUYEN.zip`):** Khi đưa nội dung vào khung `DoAn.tex` của trường, quá trình biên dịch phát sinh lỗi thiếu macro (`\vnaqi`), thiếu kiểu cột `L`/`Y`, lỗi đường dẫn ảnh `fig3`, tham chiếu chéo `\ref{chap:ket-luan}`, lặp đoạn ở Mở đầu, trùng danh mục từ viết tắt mẫu, chạy nhầm `BibTeX` thay cho `Biber` trên TeXstudio và đánh số trang La Mã `i, ii, iii` không phù hợp quy cách mẫu đồ án.
4. **Tinh chỉnh trình bày:** Các dòng chứa chuỗi mã/tham số dài (như mục `3.7.1`) bị kéo giãn khoảng trắng bất thường do cơ chế căn đều hai bên khi chuỗi `\col{...}` không cho phép ngắt dòng.

## 3. Prompt / User Input

Các chỉ dẫn, góp ý và phát hiện lỗi của người dùng trong suốt phiên:

1. **Chuyển góp ý của giảng viên hướng dẫn về kiến trúc nền tảng dữ liệu:**
   > Sau khi làm đến đây, tôi được thầy góp ý: "ít nhất mình thấy chưa có kiến trúc của data platform, cụ thể hơn thì cho phân tích dữ liệu lớn (tương tự DWBI nhưng phát triển tiếp) => ở chương 1. Các mục như lưu trữ lakehouse, pipeline => là 1 phần của platform"
2. **Xác nhận phạm vi chỉnh sửa với Chương 1–2:**
   > Tôi cần sửa chương 1 và kèm thêm đoạn ánh xạ ngắn ở chương 2. Như vậy thì, bổ sung data platform thì mình chỉ đặt các phần đã làm tương ứng vào các lớp của platform, chứ các việc đã làm không cần đổi nhỉ?
3. **Yêu cầu hoàn thiện toàn bộ báo cáo Tuần 14–15:**
   > Tôi thấy cấu trúc rất ok đó. Bây giờ hãy giúp tôi hoàn thiện báo cáo theo kế hoạch tuần 14, 15. Nếu cần bổ sung dữ liệu hay gì đó, hãy nhắc tôi
4. **Định hướng quy trình Git và lưu nhật ký:**
   > Tôi nghĩ ok rồi đấy, giờ có thể tạo một nhánh mới để commit cho tuần 14, 15 rồi đợi sửa cuối cùng rồi gộp cho hoàn chỉnh nhỉ
   > Ok thông điệp là "Hoàn thiện báo cáo đồ án 2" và cập nhật session

## 4. AI Response Summary

- **Bổ sung kiến trúc Data Platform (Chương 1 & Chương 2):**
  - Thêm mục `1.1 Kiến trúc nền tảng dữ liệu cho phân tích dữ liệu lớn` gồm: `1.1.1` phân tích quá trình tiến hóa từ DW/BI truyền thống sang nền tảng phân tích dữ liệu lớn qua 3 thế hệ (kèm bảng đối chiếu và tài liệu học thuật `nist2019`, `harby2022`), và `1.1.2` trình bày kiến trúc tham chiếu theo lớp (trục vòng đời dữ liệu 5 lớp và trục quản trị - vận hành xuyên suốt, kèm sơ đồ TikZ `fig:kien-truc-platform`). Tổ chức lại phần Lakehouse/vùng (`1.2`), Data Pipeline (`1.3`) và Phục vụ - Chất lượng dữ liệu (`1.4`) thành các lớp bên trong nền tảng.
  - Bổ sung tiểu mục `2.4.1 Ánh xạ kiến trúc nền tảng dữ liệu` ở Chương Thiết kế để ánh xạ trực tiếp bộ giả lập IoT, vùng Ingestion/Landing, các vùng lưu trữ lakehouse, P1–P6, vùng Serving và vùng Ops vào các lớp của kiến trúc tham chiếu.
- **Hoàn thiện Chương 4, Chương 5, phần Mở đầu và Tài liệu tham khảo:**
  - Chuyển đổi toàn bộ số liệu thực đo từ `docs/result/tuan7/` đến `docs/result/tuan12_13/` thành 7 bảng tổng hợp và chèn đủ 6 biểu đồ 300 DPI (`fig1`–`fig6`) + 5 ảnh chụp SILO/Grafana (`silo_partition_raw.png`, `grafana_*.png`), bổ sung 4 tài liệu chính thức (`kafka-docs`, `airflow-docs`, `trino-docs`, `grafana-docs`).
- **Tích hợp và sửa lỗi mẫu HUST (`docs/report/DA2_VAN_NGUYEN/`):**
  - Đưa khai báo kiểu cột (`Y`, `L`), macro dùng chung (`\vnaqi`, `\pmhai`, `\pmmuoi`, `\noxd`, `\sox`, `\ozone`, `\ugm`, `\col`) và `{images/}` vào `DoAn.tex`; bỏ block `\printnoidxglossaries` mẫu cũ; sửa đường dẫn `images/fig3_storage_compression.png`; sửa các tham chiếu `\ref{chap:ket-luan}` và đổi mục trong `6_Ket_luan.tex` sang `\section*{...}`; xóa đoạn lặp ở `1_Gioi_thieu.tex`; bọc `\resizebox{\textwidth}{!}{...}` cho `fig:kien-truc-platform`.
- **Sửa quy cách, TeXstudio và tinh chỉnh typography:**
  - Xóa `\pagenumbering{roman}` trong `0_2_Loi_cam_on_Tom_tat_noi_dung.tex` và xóa `\addcontentsline` cho `DANH MỤC TỪ VIẾT TẮT` trong `0_5_Danh_muc_viet_tat.tex` để chỉ đánh số từ trang `1` tại `Mở đầu`.
  - Bật `microtype`, đặt `\setmonofont{lmmono10-regular.otf}[Scale=0.88, ...]`, chuyển `\col{...}` sang `\nolinkurl{#1}` (cùng `xurl`) để ngắt dòng thông minh trong tên tham số/cột dài, Việt hóa `Hình`/`Bảng`, thêm magic comment `XeLaTeX + Biber` vào đầu `DoAn.tex` và cập nhật `.gitignore` bỏ qua các tệp phụ LaTeX dưới `docs/report/**`.

## 5. Implementation / Verification

- **Biên dịch kiểm chứng toàn bộ báo cáo (`xelatex -> biber -> xelatex -> xelatex`):**
  - Tất cả 4 bước trả mã thoát `0`, `0` lỗi biên dịch, `29/29` trích dẫn Biber không cảnh báo (`DoAn.blg`), `0` tham chiếu chéo `Undefined`, xuất ra **`DoAn.pdf` gồm 69 trang**, xóa sạch toàn bộ 13 cảnh báo `Overfull \hbox` trước đây trong thân bài.
- **Đối chiếu số liệu báo cáo với các tệp kết quả đã kiểm chứng:**
  - Kiểm thử tự động: `69/69 PASS` (`tests/test_*.py`: 10 tệp).
  - Kiểm tra chất lượng dữ liệu (`docs/result/tuan11/verify_week11_20261211.json`): `28/28` quy tắc đạt (`228.489` Raw, `98.820` Cleansed, `143` giờ / `20` ngày Curated, `135` chỉ số giám sát, `kafka_lag = 0`); Serving (`docs/result/tuan10/verify_serving_20261210.json` + Tuần 11): `16` bảng, `10` view Trino, `23` panel Grafana, `5` cảnh báo tự động, mức RAM ~`2,41 GiB / 3,69 GiB` WSL2.
  - Đánh giá mở rộng (`docs/result/tuan12_13/scalability_results.json`, `compaction_partition_results.json`, `schema_evolution_results.json`): `S0/S1/S2` đạt `1,02 / 20,18 / 100,94 rec/s` (`0` mất gói, `0` trùng), nén `4,19x` ở Silver S2, Trino nhanh hơn `7,72x` so với JSON Raw; `OPTIMIZE` giảm `93,33%` tệp nhỏ và tăng tốc `Q1` tới `3,78x`; Schema Evolution `25 -> 27` cột (`pm1`, `voc`) kèm backfill từ Raw (`5,431s`, `0` trùng) và Time Travel (`44,35 ms`).
- **Kiểm tra trực quan PDF (`read_file` trên các trang trích xuất):**
  - Đã kiểm tra trực quan Trang bìa, Lời cảm ơn/Tóm tắt (không số trang La Mã), Mục lục (bắt đầu từ `Mở đầu` trang 1), Danh mục hình vẽ, Danh mục từ viết tắt, Hình 1.1, mục `3.7.1` (hết giãn chữ ở dòng `mà không`), `Hình 3.2`, `Bảng 4.4`, `Hình 4.3`, `Bảng 4.5`, Kết luận và Tài liệu tham khảo.
- **Dọn dẹp thư mục và chuẩn hóa Git:**
  - Xóa `docs/report/tex/`, `docs/report/Bao_cao_Do_an_2.pdf`, `DA2_VAN_NGUYEN_fixed.zip` và các tệp phụ biên dịch trong `docs/report/DA2_VAN_NGUYEN/`.

## 6. Results

- Báo cáo hoàn chỉnh theo mẫu HUST: `docs/report/DA2_VAN_NGUYEN/` (`DoAn.tex`, `Bia.tex`, `Danh_sach_tai_lieu_tham_khao.bib`, `Chuong/*`, `images/*`, `DoAn.pdf`).
- Cập nhật `.gitignore`, `README.md`, `docs/ai-logs/README.md` và nhật ký phiên này (`docs/ai-logs/04-report/Session_11_Hoan_thien_bao_cao.md`).
- Nhánh Git mới: `report/tuan14-15-hoan-thien-bao-cao` với commit `"Hoàn thiện báo cáo đồ án 2"`.

## 7. Human Contribution and Evaluation

- Tiếp nhận phản hồi chuyên môn của giảng viên hướng dẫn và định hướng cấu trúc lại Chương 1–2 theo kiến trúc Data Platform mà không làm xáo trộn phần triển khai đã kiểm chứng.
- Cung cấp khung mẫu LaTeX chuẩn HUST (`DA2_VAN_NGUYEN.zip`), phát hiện trực tiếp lỗi đánh số trang La Mã (`i, ii, iii`), mục `Danh mục từ viết tắt` thừa trong Mục lục, tệp phụ sinh ra từ TeXstudio và lỗi giãn khoảng trắng chữ ở mục `3.7.1`.
- Quyết định quy trình quản lý mã nguồn theo nhánh riêng cho giai đoạn Tuần 14–15 trước khi rà soát lần cuối và gộp về `main`.

## 8. References / Evidence

- Kế hoạch đồ án: `docs/plan/Ke_hoach_do_an_2.docx` (mục Tuần 14–15).
- Bộ mã nguồn báo cáo HUST: `docs/report/DA2_VAN_NGUYEN/DoAn.tex` và các tệp trong `docs/report/DA2_VAN_NGUYEN/Chuong/`.
- Dữ liệu thực nghiệm dẫn chứng trong Chương 4: `docs/result/tuan7/`, `docs/result/tuan8/`, `docs/result/tuan9/`, `docs/result/tuan10/`, `docs/result/tuan11/`, `docs/result/tuan12_13/`.

## 9. Conclusion

Phiên làm việc đã hoàn thiện bản báo cáo Đồ án 2 theo cả nội dung chuyên môn (kiến trúc Data Platform tổng thể, đầy đủ Chương 4 đánh giá định lượng và Chương 5 kết luận) lẫn quy cách trình bày trên mẫu LaTeX của HUST, khắc phục triệt để các lỗi biên dịch và lỗi giãn chữ trên TeXstudio (`XeLaTeX + Biber`). Báo cáo sẵn sàng gửi giảng viên hướng dẫn góp ý trước khi chỉnh sửa lần cuối và gộp nhánh về `main`.
