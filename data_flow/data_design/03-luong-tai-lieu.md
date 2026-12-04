# 03 — Luồng tài liệu: phi cấu trúc và bán cấu trúc

## 1. Vì sao cần luồng này

Luồng 1 là bảng quan hệ, luồng 2 là sự kiện JSON phẳng. Tiêu chí **đa dạng dữ liệu** còn thiếu dữ liệu **phi cấu trúc** (văn bản tự do) và **bán cấu trúc lồng nhau** (tài liệu JSON có mảng, thuộc tính thay đổi theo từng loại). Luồng này lấp chỗ trống đó, và vẫn **gắn vào cùng miền** qua `order_id`, `product_id`, `customer_unique_id`.

| Nguồn | Loại | Trả lời câu hỏi | Pha |
|---|---|---|---|
| **Email hỗ trợ khách hàng** | Phi cấu trúc (`.eml`: header + thân văn bản tự do, tiếng Bồ Đào Nha) | Khách phàn nàn gì? Giao trễ có làm tăng khiếu nại không? Người bán nào bị khiếu nại nhiều? | P2 |
| **Bình luận review có sẵn** (`order_reviews.review_comment_message`) | Phi cấu trúc, đã có trong luồng 1 | Cảm xúc của review, chủ đề phàn nàn — **làm được ngay**, không cần sinh dữ liệu | P2 |
| **Catalog sản phẩm JSON** | Bán cấu trúc lồng nhau | Tên, thương hiệu, thuộc tính sản phẩm (Olist không có tên sản phẩm) → dashboard và chatbot nói được "sản phẩm X" | P3 |

## 2. Email hỗ trợ (P2)

### 2.1 Sinh dữ liệu

Generator (chế độ live, [02 §2](02-luong-streaming-hanh-vi.md#2-generator--ứng-dụng-sàn-giả-lập)) sinh email **có nhân quả**, không ngẫu nhiên thuần:

| Tình huống của đơn | Xác suất có email | Chủ đề |
|---|---|---|
| Giao trễ (`delay_days > 0`) | cao, tăng theo số ngày trễ | `atraso` (giao trễ) |
| Review điểm 1–2 | trung bình | `produto_defeituoso`, `produto_errado` |
| Đơn bị huỷ | trung bình | `cancelamento`, `reembolso` |
| Đơn bình thường | thấp | `duvida` (hỏi đáp) |

Thân email viết từ mẫu câu tiếng Bồ Đào Nha có biến thể (mở đầu/kết thúc khác nhau, lỗi chính tả nhẹ, có hoặc không ghi mã đơn). Có thể dùng LLM viết cho tự nhiên hơn (⚠️ cần chốt, xem [README §6](README.md)). Generator ghi nhãn "đúng" (chủ đề, đơn liên quan) vào manifest để đo độ chính xác của bước phân loại.

### 2.2 File

```
landing/support/emails/dt=2018-09-03/<message-id>.eml
```

```
Message-ID: <a1b2c3@cliente.example>
Date: Mon, 03 Sep 2018 10:12:44 -0300
From: "Maria S." <maria.s@cliente.example>
To: atendimento@loja.example
Subject: Pedido atrasado!!

Boa tarde, comprei um jogo de cama no dia 20/08 (pedido syn3f9a…)
e até agora não chegou. O prazo era dia 30. Quero uma resposta urgente.
```

Không dùng email/tên thật; tên miền `.example` dành riêng cho ví dụ.

### 2.3 Bronze: `bronze.support__emails` (NiFi `ListS3` → `FetchS3Object` → `PutIcebergRecord`)

1 dòng = 1 file, **không phân tích nội dung** ở bronze:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `raw_text` | string | Nguyên văn file |
| `_file_path`, `_file_size`, `_file_modified_ts` | | Metadata object |
| cột kỹ thuật chung | | [00 §2](00-quy-uoc-chung.md#2-cột-kỹ-thuật) |

NiFi chỉ nạp file mới (trạng thái `ListS3`); file đã nạp giữ nguyên trong `landing` (bucket có chính sách vòng đời riêng).

### 2.4 Silver: `silver.ecom__support_tickets` — 1 dòng = 1 email

Job Spark tách header bằng thư viện chuẩn `email` của Python, rồi rút thông tin từ thân bài:

| Cột | Kiểu | Cách lấy |
|---|---|---|
| `ticket_id` | string | `Message-ID` (khoá; trùng → PR-13) |
| `received_ts` | timestamp | header `Date`, đổi về giờ Brazil |
| `received_date` | date | |
| `sender_hash` | string | SHA-256 của địa chỉ gửi (không lưu email thô ở silver) |
| `subject`, `body_clean` | string | bỏ chữ ký, dòng trích dẫn `>`, khoảng trắng thừa |
| `order_id` | string | regex mã đơn (32 ký tự hex hoặc `syn…`) trong tiêu đề/thân; không có → R-TKT-01 |
| `customer_unique_id`, `seller_ids` | string, array | join qua `silver.ecom__orders` / `order_items` khi có `order_id` |
| `language` | string | phát hiện ngôn ngữ |
| `category` | string | `atraso` / `produto_defeituoso` / `produto_errado` / `cancelamento` / `reembolso` / `duvida` / `outro` |
| `sentiment` | string | `negative` / `neutral` / `positive` |
| `sentiment_score` | double | −1 … 1 |
| `classifier` | string | `rules-v1` hoặc `llm-<model>`: phương pháp đã dùng, để so sánh khi đổi |
| `is_synthetic` | boolean | luôn `true` |
| `dq_flags` + cột kỹ thuật | | |

**Phân loại và cảm xúc** (⚠️ chốt phương pháp):
- `rules-v1`: từ điển từ khoá tiếng Bồ Đào Nha cho chủ đề và cảm xúc. Chạy ngay trong Spark, không phụ thuộc bên ngoài, độ chính xác vừa đủ.
- `llm-*`: gọi mô hình ngôn ngữ cho từng email, trả JSON `{category, sentiment, summary}`. Tự nhiên hơn, nhưng tốn chi phí, cần khoá API và giới hạn tốc độ. Nếu dùng thì chạy thành bước riêng có cache, không gọi lại cho email đã xử lý.

Khuyến nghị: làm `rules-v1` trước (P2), thêm LLM sau như một phương án so sánh.

## 3. Text review có sẵn (P2)

Cùng hàm phân tích text ở §2.4 áp lên `review_comment_title` + `review_comment_message` của luồng 1. Kết quả là các cột `comment_lang`, `sentiment`, `sentiment_score`, `topics` (array) thêm vào `silver.ecom__order_reviews`. Khoảng 40 % review có bình luận.

Một hàm, hai nguồn → cảm xúc của email và của review so sánh được với nhau trên cùng thang.

## 4. Catalog sản phẩm JSON (P3)

### 4.1 Sinh dữ liệu và file

Generator sinh cho mỗi `product_id` một tài liệu JSON, giống bản chụp "API catalog" hằng ngày. Tài liệu dựa trên dữ liệu thật của sản phẩm (danh mục, kích thước, khối lượng, số ảnh) và thêm tên, thương hiệu, thuộc tính:

```
landing/catalog/products/dt=2018-09-03/<product_id>.json
```

```json
{
  "product_id": "4244733e06e7ecb4970a6e2683c13e61",
  "doc_version": 3,
  "category": "cama_mesa_banho",
  "title": {"pt": "Jogo de Cama Queen 200 Fios", "en": "Queen Bed Sheet Set 200 Thread"},
  "brand": "Casa&Lar",
  "attributes": {"material": "algodão", "fios": 200, "cor": ["branco", "cinza"]},
  "dimensions": {"weight_g": 1850, "length_cm": 40, "height_cm": 10, "width_cm": 30},
  "images": [{"url": "https://img.example/p/4244…/1.jpg", "is_main": true}],
  "price_history": [{"date": "2018-08-01", "price": 89.9}, {"date": "2018-09-01", "price": 79.9}],
  "tags": ["promo", "frete_gratis"]
}
```

`attributes` **khác nhau theo danh mục** (điện thoại có `armazenamento`, quần áo có `tamanho`…). Đây đúng là đặc điểm của dữ liệu bán cấu trúc.

### 4.2 Bronze và silver

- **`bronze.catalog__products`**: 1 dòng = 1 file. Cột `product_id` và `doc_version` tách sẵn để tiện lọc, `raw_json` giữ nguyên tài liệu, cùng các cột `_file_*` và cột kỹ thuật chung.
- **Silver** (Spark đọc `raw_json` bằng `from_json` với schema cố định cho phần chung, phần `attributes` để `map<string,string>`):
  - Làm giàu `silver.ecom__products` với `product_name`, `product_name_en`, `brand`, `main_image_url`, `attributes` (map), `current_price`. Chọn `doc_version` mới nhất cho mỗi sản phẩm.
  - `silver.ecom__product_price_history`: 1 dòng = (`product_id`, `price_date`), tách từ mảng `price_history` bằng `explode`.

Rule: R-CAT-01 (JSON hỏng → cách ly), R-CAT-02 (`product_id` không có trong danh mục → gắn cờ).

## 5. Ảnh, PDF? (ngoài phạm vi)

Ảnh sản phẩm hay hoá đơn PDF cũng là dữ liệu phi cấu trúc, nhưng phải có xử lý ảnh/OCR mới rút được giá trị, tốn công mà không thêm câu hỏi nghiệp vụ mới. Chỉ giữ **URL ảnh** trong catalog. Nếu sau này cần, file nhị phân để nguyên ở `landing`, bronze chỉ lưu metadata và đường dẫn.
