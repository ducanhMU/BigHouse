# 06 — Danh mục nguồn dữ liệu

Dữ liệu gốc **không commit vào git**. Script tải đặt ở `data_flow/sources/download/`, tải về rồi đẩy lên bucket `landing` (hoặc nạp vào DB nguồn). Số liệu dưới đây lấy từ trang của từng bộ dữ liệu; kiểm lại khi viết script.

## 1. Tổng hợp

| # | Nguồn | Nhóm | Thị trường / vai trò | Định dạng gốc | Quy mô | Vào nguồn của lakehouse bằng | Pha |
|---|---|---|---|---|---|---|---|
| 1 | [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) | batch | BR | 9 CSV | ~126 MB, ~1,5 triệu dòng | Đã nạp vào `src-olist-db` | P0 |
| 2 | [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) | batch | UK | Excel 2 sheet | 1.067.371 dòng | Script tách CSV theo tháng → `landing/uci_retail/` | P1 |
| 3 | [ECB tỷ giá tham chiếu](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html) | batch (API) | tham chiếu | XML/CSV | vài nghìn dòng | NiFi gọi trực tiếp | P1 |
| 4 | Generator `shop` | batch + streaming + text | VN, US | — | tuỳ cấu hình | Ghi `src-shop-db`, Kafka, `landing/support/` | P1–P2 |
| 5 | [Amazon Reviews 2023](https://amazon-reviews-2023.github.io) | text + bán cấu trúc | catalog VN/US + review ngoài sàn | JSONL.gz theo danh mục | chọn 2–3 danh mục, ~1–3 triệu review | Script tải → `landing/amazon/` | P2 |
| 6 | [Bitext customer support](https://huggingface.co/datasets/bitext/Bitext-customer-support-llm-chatbot-training-dataset) | text | CSKH | CSV/Parquet | ~27 nghìn dòng, 27 intent | Script tải → `landing/bitext/corpus/` | P2 |
| 7 | Schema tham khảo: [GA4 e-commerce demo dataset](https://developers.google.com/analytics/bigquery/web-ecommerce-demo-dataset) | streaming | khuôn dạng sự kiện | BigQuery | — | Chỉ tham khảo schema, không tải | P1 |
| 8 | [REES46 multi-category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) | streaming (phát lại) | thử tải, so phân bố | CSV theo tháng | hàng chục triệu sự kiện/tháng (lấy mẫu) | Script phát lại vào Kafka | P3 |

## 2. Ghi chú từng nguồn

**Olist** — đã có trong `src-olist-db` schema `olist` (nhóm đã nạp, thêm `updated_at` cho bảng giao dịch).

**UCI Online Retail II** — cửa hàng quà tặng online ở Anh, 01/12/2009 – 09/12/2011. Cột: `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country`. Nhiều lỗi thật (hoá đơn huỷ, mã phí, khách trống), xem [01 §2](01-luong-batch.md#2-uci-online-retail-ii-uk).

**ECB** — tỷ giá EUR với khoảng 30 đồng tiền (có BRL, GBP, USD; **không có VND**). File lịch sử: `eurofxref-hist.zip`; file ngày: `eurofxref-daily.xml`. VND lấy từ file seed tỷ giá theo tháng trong repo.

**Amazon Reviews 2023** (McAuley Lab) — mỗi danh mục có một file review và một file metadata (`meta_<danh mục>`). Tải trực tiếp từng file danh mục, không cần tải cả bộ.

**Bitext** — mỗi dòng: `instruction` (câu khách viết), `category`, `intent`, `response` (câu trả lời mẫu), `flags` (đặc điểm ngôn ngữ). Có chỗ trống `{{Order Number}}`, `{{Customer Name}}`… để điền.

**Generator** — dữ liệu VN dùng Faker `vi_VN` cho tên/địa chỉ, danh sách **34 tỉnh/thành** (sau sắp xếp đơn vị hành chính 01/07/2025) làm file seed; US dùng `en_US`. Giá sản phẩm lấy từ Amazon metadata (USD), VN quy đổi VND theo tỷ giá seed, làm tròn nghìn.

**REES46** — log `view`/`cart`/`remove_from_cart`/`purchase` của một cửa hàng đa ngành (10/2019 – 04/2020), có `category_code`, `brand`, `price`, `user_session`. Mỗi tháng là một file lớn; chỉ lấy mẫu.

## 3. Amazon Reviews 2023 — chọn danh mục

⚠️ Cần chốt. Tiêu chí: hợp với một sàn bán lẻ phổ thông, có review dài (tốt cho NLP), tổng vừa sức server. Gợi ý (số liệu ước theo trang bộ dữ liệu, kiểm lại khi tải):

| Danh mục | Review (≈) | Sản phẩm (≈) | Lý do |
|---|---|---|---|
| `Appliances` | 2,1 triệu | 94 nghìn | Đồ gia dụng: review hay nhắc giao hàng, lỗi sản phẩm → khía cạnh rõ |
| `All_Beauty` | 0,7 triệu | 113 nghìn | Mỹ phẩm: hợp thị trường VN |
| `Health_and_Personal_Care` | 0,5 triệu | 60 nghìn | Hàng tiêu dùng |

Tổng ≈ 3,3 triệu review, ≈ 270 nghìn sản phẩm. Muốn nhẹ hơn: lấy mẫu review theo sản phẩm (ví dụ tối đa 50 review/sản phẩm) và chỉ giữ sản phẩm có từ 5 review.

Không chọn `Home_and_Kitchen`, `Clothing_Shoes_and_Jewelry`, `Electronics`: mỗi danh mục hàng chục triệu review, quá nặng cho server dùng chung.

## 4. Dung lượng dự kiến trên lakehouse

| Phần | Ước tính |
|---|---|
| Landing (file gốc nén) | ~3–5 GB |
| Bronze | ~3–6 GB |
| Silver + gold | ~2–4 GB |
| Kafka (giữ 72 giờ, live) | ~5–10 GB |
| Mô hình ML, embedding | < 1 GB |

Server còn khoảng 250 GB trống: đủ dư, kể cả chạy live nhiều ngày.

## 5. Phạm vi sử dụng

Project môn học. Ghi nguồn đầy đủ ở README của repo và trên dashboard (Olist, UCI, Amazon Reviews 2023, Bitext, ECB). Dữ liệu sinh ghi rõ là dữ liệu giả lập.
