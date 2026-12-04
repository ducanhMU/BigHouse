# Data design — Lakehouse thương mại điện tử

> Bản thiết kế dữ liệu chung của cả nhóm. Mục tiêu: **chốt bài toán và các luồng dữ liệu trước**, hệ thống triển khai sau chỉ việc làm theo.
> Phụ trách: thu_hien, luu_ly (luồng, silver, gold) · duc_anh (nguồn → bronze) · xuan_kien (phục vụ).
> Trạng thái: **bản đề xuất 04/12/2026**. Các mục ⚠️ cần chốt trong buổi họp (xem cuối trang).

## 1. Bài toán

**Miền:** sàn thương mại điện tử nhiều người bán (marketplace), dữ liệu gốc là bộ Olist (Brazil, 2016–2018, khoảng 99 nghìn đơn).

**Câu hỏi nghiệp vụ lakehouse phải trả lời được:**

| Nhóm câu hỏi | Ví dụ | Cần dữ liệu từ luồng |
|---|---|---|
| Bán hàng | Doanh thu theo ngày/tháng/bang? Giá trị đơn trung bình? Hình thức thanh toán nào phổ biến? | Batch |
| Hành vi & phễu | Bao nhiêu phiên xem dẫn tới mua? Rớt nhiều nhất ở bước nào? Kênh/thiết bị nào chuyển đổi tốt? | Streaming + batch |
| Sản phẩm | Danh mục nào được xem nhiều mà ít mua? Sản phẩm nào bị đánh giá thấp? | Cả ba luồng |
| Giao hàng & người bán | Bang nào giao trễ nhất? Người bán nào hay trễ hạn? | Batch |
| Trải nghiệm khách | Giao trễ có làm tăng khiếu nại và review xấu không? Khách phàn nàn về chủ đề gì? | Cả ba luồng |
| Chất lượng dữ liệu | Bao nhiêu dòng bị loại/gắn cờ, vì lỗi gì, ở luồng nào? | Cả ba luồng |

## 2. Ba luồng, một bức tranh

Ba luồng đáp ứng tiêu chí **đa dạng dữ liệu** (có cấu trúc / bán cấu trúc / phi cấu trúc) nhưng **cùng một miền và cùng bộ khoá**: `order_id`, `customer_unique_id`, `product_id`, `seller_id`, `zip_code_prefix`. Nhờ vậy ở gold mọi luồng join được với nhau.

| # | Luồng | Loại dữ liệu | Nguồn | Vào bronze bằng | Tài liệu |
|---|---|---|---|---|---|
| 1 | **Batch giao dịch** | Có cấu trúc (bảng quan hệ) | `src-olist-db` (PostgreSQL, schema `olist`, 9 bảng) | NiFi chạy SQL theo lịch (FULL / INCREMENTAL) | [01-luong-batch-olist.md](01-luong-batch-olist.md) |
| 2 | **Streaming hành vi** | Bán cấu trúc (sự kiện JSON) | Bộ sinh dữ liệu (generator) → Kafka: clickstream + trạng thái đơn | NiFi đọc Kafka | [02-luong-streaming-hanh-vi.md](02-luong-streaming-hanh-vi.md) |
| 3 | **Tài liệu** | Phi cấu trúc (email hỗ trợ) + bán cấu trúc (JSON catalog lồng nhau) | Generator ghi file vào bucket `landing` | NiFi đọc object storage | [03-luong-tai-lieu.md](03-luong-tai-lieu.md) |

Điểm then chốt để ba luồng hài hoà: **generator đóng vai "ứng dụng sàn"**. Mỗi đơn hàng mới nó tạo thì đồng thời:
- ghi đơn vào `src-olist-db` (luồng 1 thấy đơn mới qua INCREMENTAL);
- phát sự kiện clickstream và trạng thái đơn vào Kafka (luồng 2);
- với một số đơn có vấn đề, sinh email khiếu nại vào `landing` (luồng 3).

Cùng một đơn xuất hiện ở cả ba luồng, khoá giống nhau, thời gian khớp nhau. Bộ Olist tĩnh vì thế có thêm dữ liệu mới.

```mermaid
flowchart LR
  subgraph SRC[Nguồn]
    DB[(src-olist-db<br/>olist.*)]
    GEN[Generator<br/>ứng dụng sàn]
    K[[Kafka<br/>web.tracking.events<br/>oms.ecom.order_status]]
    L[/landing bucket<br/>support/ · catalog//]
  end
  GEN -- ghi đơn mới --> DB
  GEN -- sự kiện --> K
  GEN -- email, JSON --> L
  DB -- NiFi SQL --> B1[bronze.olist__*]
  K -- NiFi Kafka --> B2[bronze.web__events<br/>bronze.oms__order_status]
  L -- NiFi S3 --> B3[bronze.support__emails<br/>bronze.catalog__products]
  B1 & B2 & B3 -- Spark --> S[silver.ecom__*<br/>+ ecom__rejected]
  S -- dbt / Trino --> G[gold.ecom__*]
  G --> SS[Superset]
  G --> CB[Chatbot<br/>serving_user]
  S & G -.metadata, lineage.-> OM[OpenMetadata]
```

## 3. Vai trò từng tầng (áp dụng cho mọi luồng)

| Tầng | Trả lời câu hỏi | Ai ghi | Công cụ | Nguyên tắc |
|---|---|---|---|---|
| **Bronze** | "Nguồn đã gửi gì, lúc nào?" | NiFi | NiFi → Iceberg | Giữ nguyên dữ liệu nguồn, không làm sạch, được phép trùng. Thêm cột kỹ thuật. Một bảng / một bảng nguồn hoặc topic hoặc loại file |
| **Silver** | "Sự thật đã làm sạch về từng thực thể" | Airflow (`etl`) | Spark | Làm sạch, ép kiểu, khử trùng, chuẩn hoá tên + thời gian + khoá; gắn cờ chất lượng `dq_flags`; dòng hỏng vào `silver.ecom__rejected`. **Chưa tổng hợp**, mỗi bảng một thực thể |
| **Gold** | "Con số nghiệp vụ" | Airflow (`etl`) | dbt trên Trino | Join và tổng hợp theo grain rõ ràng; chỉ số định nghĩa một lần; có test dbt. **Là tầng duy nhất chatbot đọc được** (`serving_user` chỉ có quyền `SELECT` trên `gold`) |

## 4. Mục lục

| File | Nội dung |
|---|---|
| [00-quy-uoc-chung.md](00-quy-uoc-chung.md) | Đặt tên, cột kỹ thuật, khoá dùng chung, quy ước thời gian/tiền, cách ghi, partition |
| [01-luong-batch-olist.md](01-luong-batch-olist.md) | Luồng 1: nguồn Olist → bronze → silver (từ bản PDF của nhóm, đã rà soát) |
| [02-luong-streaming-hanh-vi.md](02-luong-streaming-hanh-vi.md) | Luồng 2: generator, schema sự kiện, kịch bản kiểm soát, EDA, bronze → silver |
| [03-luong-tai-lieu.md](03-luong-tai-lieu.md) | Luồng 3: email hỗ trợ (phi cấu trúc), catalog JSON (bán cấu trúc), text review |
| [04-chat-luong-du-lieu.md](04-chat-luong-du-lieu.md) | Danh mục rule R-\*, PR-\*, bảng cách ly, `dq_flags`, đối chiếu "đã chèn lỗi ↔ đã bắt được" |
| [05-gold-va-phuc-vu.md](05-gold-va-phuc-vu.md) | Các bảng gold, dashboard Superset, câu hỏi chatbot, glossary OpenMetadata |
| [schemas/](schemas/) | JSON Schema của message Kafka (hợp đồng producer ↔ ingestion) |

## 5. Lộ trình theo pha

| Pha | Phạm vi | Đầu ra để demo |
|---|---|---|
| **P0 — demo 04/12** | Luồng 1: `orders`, `order_items` → silver → `gold.ecom__orders_wide`, `gold.ecom__daily_sales` | Dashboard doanh thu theo ngày; chatbot hỏi doanh thu |
| **P1** | Luồng 1 đủ 9 bảng + luồng 2 chế độ *replay* (một tháng lịch sử, gợi ý 11/2017 có Black Friday) | Phễu chuyển đổi, hiệu quả sản phẩm, customer 360 |
| **P2** | Luồng 2 chế độ *live* (ghi đơn mới vào DB) + luồng 3 email hỗ trợ + text review | CX dashboard, đối soát ba luồng, DQ dashboard |
| **P3** | Catalog JSON (tên sản phẩm), mở rộng kịch bản lỗi, tối ưu lịch chạy | Chatbot trả lời theo tên sản phẩm |

## 6. ⚠️ Cần chốt trong buổi họp

1. **Quy ước thời gian**: thời gian nghiệp vụ lưu theo giờ Brazil (`America/Sao_Paulo`, không múi giờ), cột kỹ thuật theo UTC ([00 §4](00-quy-uoc-chung.md#4-thời-gian)).
2. **Generator ghi vào `src-olist-db`** ở chế độ *live*: cần role `olist_app` có quyền ghi schema `olist` (duc_anh tạo).
3. **Phạm vi replay cho demo**: một tháng (gợi ý 11/2017) hay toàn bộ 2017–2018 (≈ 30–60 triệu sự kiện, nặng cho server dùng chung).
4. **Phân tích text** (sentiment, phân loại khiếu nại): luật từ khoá (nhẹ, chạy ngay) hay gọi LLM (đẹp hơn, tốn chi phí và cần khoá API).
5. **Bảng FULL ở bronze**: ghi đè theo hợp đồng QĐ-003 (khuyến nghị), không phải "ghi nối thêm" như bản PDF ([01 §6](01-luong-batch-olist.md#6-rà-soát-bản-pdf)).
6. **`src-olist-db` nằm chung PostgreSQL của lakehouse**: tạm chấp nhận cho demo; P2 tách ra container riêng trong `data_flow/sources/compose.yml`.
7. **Chủ sở hữu** từng bảng silver/gold và generator (mỗi bảng một người ghi).
