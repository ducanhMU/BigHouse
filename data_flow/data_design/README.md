# Data design — Lakehouse thương mại điện tử đa thị trường

> Bản thiết kế dữ liệu chung của cả nhóm. Mục tiêu: **chốt bài toán và các luồng dữ liệu trước**, hệ thống triển khai sau chỉ việc làm theo.
> Phụ trách: thu_hien, luu_ly (luồng, silver, gold) · duc_anh (nguồn → bronze) · xuan_kien (phục vụ).
> Trạng thái: **đã chốt 05/12/2026 (phiên bản 2)**. Thay đổi thiết kế từ đây: sửa file tương ứng qua PR, ghi lý do trong mô tả PR.

## 1. Câu chuyện dữ liệu

**GlobalMart** — một sàn thương mại điện tử giả định, lớn lên bằng cách mua lại công ty khác. Mỗi thị trường chạy một hệ thống riêng, schema, tiền tệ, múi giờ, ngôn ngữ khác nhau. Lakehouse phải gom chúng về **một mô hình chung** để trả lời câu hỏi cho cả tập đoàn.

| Thị trường | Hệ thống nguồn | Dữ liệu lấy từ | Khác biệt phải xử lý |
|---|---|---|---|
| 🇧🇷 Brazil | Sàn marketplace (mua lại) | **Olist** — đơn thật 2016–2018 | BRL, tiếng Bồ Đào Nha, 8 trạng thái đơn, trả góp |
| 🇬🇧 Anh | Cửa hàng quà tặng online (mua lại) | **UCI Online Retail II** — hoá đơn thật 2009–2011 | GBP, schema dạng hoá đơn, đơn huỷ là hoá đơn âm, mã hàng "phí" lẫn với sản phẩm, khách thiếu mã |
| 🇻🇳 Việt Nam, 🇺🇸 Mỹ | Nền tảng mới tự xây (`shop`) | **Generator** sinh đơn, catalog lấy từ **Amazon Reviews 2023 metadata** | VND/USD, COD/ví điện tử/thẻ, mùa vụ riêng, chạy **live** (dữ liệu mới liên tục) |

Hành vi người dùng (clickstream) **sinh có kiểm soát cho cả 4 thị trường**. Review và ticket chăm sóc khách là **text tiếng Anh** (trừ review gốc tiếng Bồ Đào Nha của Olist), đủ lớn để huấn luyện Spark ML.

Phạm vi: **dữ liệu batch, streaming và text/bán cấu trúc có giá trị khai thác**. Không lưu ảnh (chỉ giữ URL ảnh có sẵn trong metadata).

## 2. Ba nhóm dữ liệu

| Nhóm | Nguồn | Cách vào bronze (NiFi) | Tài liệu |
|---|---|---|---|
| **Batch có cấu trúc** | Olist (DB), UCI Online Retail II (file CSV theo tháng), `shop` OLTP do generator ghi (DB), tỷ giá ECB (API) | SQL theo lịch · đọc file · gọi API | [01-luong-batch.md](01-luong-batch.md) |
| **Streaming** | Generator: sự kiện theo schema GA4 (4 thị trường) + trạng thái đơn `shop`; tuỳ chọn phát lại REES46 | Kafka | [02-luong-streaming.md](02-luong-streaming.md) |
| **Text, bán cấu trúc** | Amazon Reviews 2023 (review + metadata sản phẩm, JSONL), review Olist (PT), Bitext (ticket CSKH có nhãn intent), từ khoá tìm kiếm trong sự kiện | Đọc file JSONL · DB | [03-luong-text-ban-cau-truc.md](03-luong-text-ban-cau-truc.md) |

Bốn kiểu nạp (DB, file, API, Kafka) đều qua NiFi → bronze. Chi tiết từng nguồn, link tải, dung lượng: [06-nguon-du-lieu.md](06-nguon-du-lieu.md).

```mermaid
flowchart LR
  subgraph SRC[Nguồn]
    O[(Olist DB<br/>BR)]
    U[/UCI CSV<br/>UK/]
    S[(shop DB<br/>VN, US)]
    FX[ECB API<br/>tỷ giá]
    G[Generator]
    K[[Kafka<br/>web.ga4.events<br/>shop.oms.order_status]]
    T[/landing: Amazon reviews + metadata,<br/>Bitext tickets/]
  end
  G -- đơn live --> S
  G -- sự kiện --> K
  G -- ticket gắn đơn --> T
  O & U & S & FX & K & T -- NiFi --> B[bronze<br/>1 bảng / nguồn]
  B -- Spark: làm sạch, hợp nhất,<br/>quy đổi, sessionize, NLP --> SV[silver.ecom__*<br/>mô hình chung]
  SV -- dbt/Trino + Spark ML --> GD[gold theo chủ đề]
  GD --> SS[Superset]
  GD --> CB[Chatbot]
  GD -- embedding --> PV[(pgvector<br/>serving)]
  PV --> CB
```

## 3. Vai trò từng tầng

| Tầng | Trả lời | Công cụ | Nguyên tắc |
|---|---|---|---|
| **Bronze** | "Nguồn gửi gì, lúc nào?" | NiFi → Iceberg | **Một bảng / một nguồn**, giữ nguyên dữ liệu và schema nguồn, không làm sạch, cộng cột kỹ thuật |
| **Silver** | "Sự thật sạch về từng thực thể, cho cả tập đoàn" | Spark | Làm sạch theo rule, **hợp nhất nhiều nguồn về một mô hình chung** (`market`, `source_system`, khoá có tiền tố nguồn), quy đổi tiền, chuẩn hoá thời gian và danh mục, sessionize, NLP. Chưa tổng hợp |
| **Gold** | "Con số và dữ liệu cho từng chủ đề nghiệp vụ / ML" | dbt (Trino) + Spark ML | **Tổ chức theo chủ đề** (§4), mỗi chủ đề có người dùng và câu hỏi rõ. Chỉ tổng hợp từ silver. Chatbot chỉ đọc gold |

Spark làm gì ở silver (đây là phần "xử lý thật" của project): xem bảng ở [00 §8](00-quy-uoc-chung.md#8-spark-làm-gì-ở-silver).

## 4. Gold theo chủ đề

| Chủ đề | Tiền tố bảng | Trả lời câu hỏi | Người dùng chính |
|---|---|---|---|
| **Bán hàng** | `gold.sales__*` | Doanh thu, số đơn, AOV theo thị trường/ngày/danh mục (USD + tiền địa phương) | quản lý, chatbot |
| **Hành trình khách hàng** | `gold.journey__*` | Khách đi qua những điểm chạm nào: phiên → đơn → giao → review → ticket; customer 360; RFM | CSKH, marketing, chatbot |
| **Phễu chuyển đổi** | `gold.funnel__*` | Xem → giỏ → thanh toán → mua theo kênh/thiết bị/sản phẩm; từ khoá tìm kiếm không ra kết quả | marketing, DA |
| **Cảm xúc khách hàng** | `gold.cx__*` | Review/ticket tích cực hay tiêu cực, phàn nàn về khía cạnh nào, intent ticket, liên hệ với giao trễ | CSKH, BA |
| **Vận hành** | `gold.ops__*` | Giao hàng, trễ hạn, trả hàng, người bán | vận hành |
| **Gợi ý sản phẩm** | `gold.reco__*` | Ma trận tương tác, top-N gợi ý (ALS), sản phẩm tương tự | chatbot, DS |
| **Tìm kiếm sản phẩm** | `gold.search__*` | Tài liệu sản phẩm để nhúng vector → tìm kiếm ngữ nghĩa cho chatbot (RAG) | chatbot |
| **Dữ liệu cho ML** | `gold.ml__*` | Bộ huấn luyện/đặc trưng: cảm xúc review, intent ticket, khả năng mua của phiên | DS |
| **Chất lượng dữ liệu** | `gold.dq__*` | Dòng bị chặn/sửa/cảnh báo theo nguồn, rule; lỗi chèn ↔ lỗi bắt | quản trị, nhóm data |

Chi tiết bảng: [05-gold-theo-chu-de.md](05-gold-theo-chu-de.md).

## 5. Mục lục

| File | Nội dung |
|---|---|
| [00-quy-uoc-chung.md](00-quy-uoc-chung.md) | Đặt tên, khoá, thị trường, thời gian, tiền tệ, danh mục chung, cột kỹ thuật, cách ghi, Spark ở silver |
| [01-luong-batch.md](01-luong-batch.md) | Olist, UCI Online Retail II, `shop` OLTP, tỷ giá → bronze → silver |
| [02-luong-streaming.md](02-luong-streaming.md) | Generator đa thị trường, schema GA4, kịch bản chèn lỗi, sessionize |
| [03-luong-text-ban-cau-truc.md](03-luong-text-ban-cau-truc.md) | Review (EN/PT), metadata sản phẩm JSON, ticket Bitext, từ khoá tìm kiếm, NLP + Spark ML |
| [04-chat-luong-du-lieu.md](04-chat-luong-du-lieu.md) | Rule P1/P2/P3 theo nguồn, priority rule, cách ly, đối chiếu chèn ↔ bắt |
| [05-gold-theo-chu-de.md](05-gold-theo-chu-de.md) | Bảng gold từng chủ đề, dashboard, câu hỏi chatbot, OpenMetadata |
| [06-nguon-du-lieu.md](06-nguon-du-lieu.md) | Danh mục nguồn: link, dung lượng, cách lấy, phạm vi dùng |
| [07-hop-dong-generator.md](07-hop-dong-generator.md) | **Cho người viết generator**: đầu ra, message mẫu, quy tắc, cách kiểm, kết nối |
| [schemas/](schemas/), [mau/](mau/) | JSON Schema, DDL `shop`; message mẫu |

## 6. Lộ trình

| Pha | Phạm vi | Đầu ra |
|---|---|---|
| **P0 — demo** | Olist `orders`, `order_items` → silver → `gold.sales__orders_wide`, `gold.sales__daily` | Dashboard doanh thu BR, chatbot hỏi doanh thu |
| **P1 — đủ batch + streaming** | Olist đủ 9 bảng, UCI, tỷ giá; generator replay BR (11/2017) + UK (11/2010), GA4 events → sessions | Bán hàng đa thị trường (USD), phễu, hành trình khách |
| **P2 — text + live** | Amazon reviews/metadata, Bitext; generator live VN/US ghi `shop` DB; Spark ML cảm xúc + intent | Cảm xúc khách hàng, tìm kiếm ngữ nghĩa, ML datasets |
| **P3 — mở rộng** | ALS gợi ý, dự đoán phiên mua, REES46 phát lại để thử tải | Gợi ý trong chatbot, báo cáo hiệu năng |

## 7. Các quyết định đã chốt (05/12/2026)

1. **4 thị trường**: BR (Olist), UK (UCI Online Retail II), VN và US (generator, nền tảng `shop`).
2. **Amazon Reviews 2023**: giữ đủ 33 danh mục, lấy mẫu theo sản phẩm (~5 triệu review), [06 §3](06-nguon-du-lieu.md).
3. **Thời gian**: lưu UTC + ngày theo giờ địa phương thị trường ([00 §4](00-quy-uoc-chung.md#4-thời-gian)).
4. **Không lưu ảnh**: chỉ giữ `main_image_url` có sẵn trong metadata.
5. **`shop` DB**: DB riêng `src-shop-db` trong PostgreSQL chung giai đoạn này, role `shop_app` có quyền ghi (duc_anh tạo).
6. **Gold tổ chức theo chủ đề**, một schema `gold`, tiền tố `<chủ đề>__`.

Còn mở: **chủ sở hữu** từng chủ đề gold và generator (phân công trong buổi họp nhóm, ghi vào bảng §4).
