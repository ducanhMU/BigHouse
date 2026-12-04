# 03 — Luồng text và bán cấu trúc

Chỉ lấy loại dữ liệu **có giá trị khai thác**: text khách hàng viết (review, ticket, từ khoá tìm kiếm) và metadata sản phẩm JSON. Không lưu ảnh; chỉ giữ URL ảnh có sẵn trong metadata để dashboard/chatbot hiển thị.

| Nguồn | Loại | Ngôn ngữ | Gắn với miền qua | Khai thác |
|---|---|---|---|---|
| **Amazon Reviews 2023 — reviews** | JSONL, text + rating | en | `parent_asin` → `product_key` (sản phẩm `shop`) | Cảm xúc, khía cạnh, chủ đề; **nhãn huấn luyện** (rating) |
| **Amazon Reviews 2023 — item metadata** | JSONL lồng nhau (mảng, dict thuộc tính) | en | `parent_asin` | Catalog VN/US, mô tả sản phẩm cho tìm kiếm ngữ nghĩa, huấn luyện phân loại danh mục |
| Review Olist | DB (cột text) | pt | `order_id` | Cảm xúc (luật từ khoá), so sánh với EN |
| **Bitext customer support** | CSV: câu khách hỏi + intent + câu trả lời mẫu | en | generator điền mã đơn thật vào chỗ trống `{{Order Number}}` | **Phân loại intent** (27 intent), cơ sở tri thức cho chatbot |
| Từ khoá tìm kiếm | Trong sự kiện GA4 | vi, en | phiên, thị trường | Từ khoá không ra kết quả, nhu cầu chưa đáp ứng |
| Mô tả hàng UCI | Text ngắn trong hoá đơn | en | `StockCode` | Gán danh mục bằng mô hình |

## 1. Amazon Reviews 2023

### 1.1 Lấy gì

Bộ gốc hơn 570 triệu review, 33 danh mục, cỡ vài trăm GB. Giữ **đủ 33 danh mục nhưng lấy mẫu theo sản phẩm** (~5 triệu review, 200–300 nghìn sản phẩm), cách lấy ở [06 §3](06-nguon-du-lieu.md#3-amazon-reviews-2023--giữ-đủ-33-danh-mục-lấy-mẫu). Script đọc luồng, lọc rồi thả vào `landing/amazon/{reviews,meta}/<danh mục>/part-*.jsonl.gz`.

Review (mỗi dòng): `rating`, `title`, `text`, `asin`, `parent_asin`, `user_id`, `timestamp` (ms), `helpful_vote`, `verified_purchase`, `images` (bỏ qua).

Metadata (mỗi dòng): `parent_asin`, `main_category`, `title`, `average_rating`, `rating_number`, `features` (mảng), `description` (mảng), `price`, `store`, `categories` (mảng đường dẫn), `details` (dict thuộc tính **khác nhau theo sản phẩm**), `images` (mảng URL — chỉ lấy URL ảnh chính), `bought_together`.

### 1.2 Hai vai trò

1. **Catalog của nền tảng `shop` (VN, US)**: generator nạp metadata vào `shop.products`; đơn, sự kiện, review, ticket của VN/US đều dùng `parent_asin`, nên join **chính xác**.
2. **Review ngoài sàn** (Amazon, 1996–2023) với `source_system = 'amazon'`, `order_key = NULL`: dữ liệu thật, lớn, có nhãn rating, dùng huấn luyện mô hình cảm xúc và tính cảm xúc theo sản phẩm. Generator cũng lấy mẫu review của **đúng sản phẩm đó** để gắn vào đơn `shop` đã giao (điểm thấp hơn khi giao trễ), gắn `is_synthetic = true`.

### 1.3 Bronze

NiFi `ListS3` → `FetchS3Object` → `JsonTreeReader` (từng dòng JSONL) → `PutIcebergRecord`:

- `bronze.amazon__reviews`: các cột cấp 1; `images` để chuỗi JSON.
- `bronze.amazon__item_metadata`: `parent_asin`, `main_category`, `title`, `price` (chuỗi, nguồn có giá trị lạ), các mảng/dict (`features`, `description`, `categories`, `details`, `images`) **giữ dạng chuỗi JSON**, cộng `_raw`.

## 2. Bitext customer support

Khoảng 27 nghìn cặp (câu khách viết, intent, câu trả lời mẫu), 27 intent trong 11 nhóm (ORDER, CANCEL, DELIVERY, SHIPPING, PAYMENT, REFUND, INVOICE, ACCOUNT, FEEDBACK, CONTACT, NEWSLETTER). Câu khách có biến thể tự nhiên (lỗi gõ, viết tắt, giọng điệu) và chỗ trống như `{{Order Number}}`.

Hai cách dùng:

| | Vào đâu | Dùng cho |
|---|---|---|
| **Bộ gốc** | `landing/bitext/corpus/` → `bronze.bitext__corpus` | Huấn luyện mô hình intent; câu trả lời mẫu làm **cơ sở tri thức** cho chatbot |
| **Ticket gắn đơn** | Generator (live) chọn câu theo tình huống của đơn `shop` (giao trễ → `track_order`, `delivery_period`; huỷ → `cancel_order`; trả → `get_refund`, `track_refund`…), điền mã đơn thật, thêm thời điểm, kênh (`email`/`chat`/`app`), ghi JSONL vào `landing/support/tickets/dt=…/` → `bronze.support__tickets` | Phân tích CSKH; đo độ chính xác mô hình intent trên "dữ liệu vận hành" (generator ghi nhãn đúng vào manifest) |

## 3. Silver

### 3.1 `silver.ecom__reviews` — mọi review, mọi nguồn

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `review_key` | string | `<source>:<mã>`; Amazon không có mã → hash(`user_id`, `parent_asin`, `timestamp`) |
| `source_system`, `market` | string | `amazon` dùng `market = 'EXT'` (ngoài sàn) |
| `order_key` | string | NULL với review Amazon ngoài sàn |
| `product_key`, `customer_key` | string | |
| `rating` | int | 1–5 |
| `title`, `body` | string | đã làm sạch (bỏ HTML, ký tự lạ, khoảng trắng) |
| `language` | string | phát hiện |
| `created_ts`, `created_date_local` | | |
| `helpful_votes`, `is_verified_purchase` | | Amazon |
| `sentiment_label`, `sentiment_score` | string, double | mô hình M1 (en) hoặc luật từ khoá (pt) |
| `sentiment_model` | string | `m1-lr-v3`, `lexicon-pt-v1`… |
| `aspects` | array<string> | `delivery`, `quality`, `price`, `packaging`, `size_fit`, `customer_service` (từ điển khía cạnh) |
| `is_rating_text_mismatch` | boolean | rating ≥ 4 nhưng text tiêu cực, hoặc ngược lại |
| `is_synthetic`, `dq_flags`, cột kỹ thuật | | |

### 3.2 `silver.ecom__products` — phần làm giàu từ metadata

Cột thêm cho sản phẩm Amazon/`shop`: `title`, `brand` (từ `details.Brand` hoặc `store`), `features_text`, `description_text` (nối mảng), `attributes` (`map<string,string>` từ `details`), `category_path` (mảng), `category_l1/l2` (qua `ecom__category_map`), `list_price_usd`, `average_rating`, `rating_number`, `main_image_url`.

### 3.3 `silver.ecom__support_tickets` — 1 dòng = 1 ticket

`ticket_key`, `market`, `order_key`, `customer_key`, `channel`, `created_ts`, `created_date_local`, `text`, `language`, `intent_pred`, `intent_confidence`, `intent_model`, `intent_group`, `sentiment_label`, `sentiment_score`, `urgency` (luật: từ khoá + dấu chấm than + chữ hoa), `is_synthetic`, `dq_flags`. Nhãn thật từ manifest **không** đưa vào silver (để đo mô hình một cách trung thực, chỉ dùng ở `gold.ml__*`).

### 3.4 `silver.ecom__support_kb` — cơ sở tri thức

Từ `bronze.bitext__corpus`: `intent`, `intent_group`, `question_example`, `answer_template`. Chatbot dùng làm câu trả lời mẫu theo intent.

### 3.5 Từ khoá tìm kiếm

Không cần bảng silver riêng: `search_term` đã ở `ecom__events`. Thêm cột `search_term_norm` (chữ thường, bỏ dấu tiếng Việt, gộp khoảng trắng) và `search_lang`. Tổng hợp ở `gold.funnel__search_terms`.

## 4. Rule chất lượng riêng

R-REV-01…04, R-TKT-01…03, R-META-01…03, xem [04](04-chat-luong-du-lieu.md#3-rule-riêng-theo-nguồn).

## 5. Khối lượng

| Dữ liệu | Quy mô |
|---|---|
| Amazon reviews (33 danh mục, lấy mẫu) | ~5 triệu dòng, ~2 GB nén |
| Amazon metadata | 200–300 nghìn sản phẩm |
| Bitext | ~27 nghìn dòng |
| Ticket sinh (live) | vài trăm/ngày |
| Review Olist có bình luận | ~40 nghìn |

## 6. NLP và Spark ML

Mô hình huấn luyện bằng **Spark ML** trên bảng `gold.ml__*` ([05](05-gold-theo-chu-de.md#8-dữ-liệu-cho-ml--goldml__)), lưu ở `s3a://warehouse/models/<tên>/<phiên bản>/`, kết quả đánh giá ghi vào `gold.ml__model_runs`. Job silver nạp phiên bản được đánh dấu `is_active` để chấm dữ liệu mới.

| Mã | Bài toán | Dữ liệu huấn luyện | Pipeline Spark ML | Áp vào | Đánh giá |
|---|---|---|---|---|---|
| **M1** | Cảm xúc review (3 lớp) | Amazon reviews, nhãn từ rating (1–2 tiêu cực, 3 trung tính, 4–5 tích cực), cân bằng lớp | `RegexTokenizer` → `StopWordsRemover` → `NGram(2)` → `HashingTF` → `IDF` → `LogisticRegression` | review EN, ticket | F1 macro trên tập kiểm tra |
| **M2** | Intent ticket (27 lớp) | `bronze.bitext__corpus` | như M1, `LogisticRegression`/`NaiveBayes` | ticket gắn đơn | accuracy; so với nhãn thật trong manifest |
| **M3** | Danh mục từ tên sản phẩm | Amazon metadata `title` → `category_l1` | như M1 | mô tả hàng UCI → `ecom__category_map` (`mapping_method = 'model'`) | accuracy; kiểm tay 100 mẫu UCI |
| **M4** | Chủ đề phàn nàn | review tiêu cực theo danh mục | `CountVectorizer` → `LDA` | báo cáo chủ đề trong `gold.cx__*` | đọc top từ mỗi chủ đề |
| M5 | Phiên có mua không | `gold.ml__session_features` | `VectorAssembler` → `GBTClassifier` | phiên đang diễn ra (P3) | AUC |
| M6 | Gợi ý sản phẩm | `gold.reco__interactions` | `ALS` (implicit) | `gold.reco__user_top_n` (P3) | precision@10 |

Review tiếng Bồ Đào Nha (Olist): dùng từ điển cảm xúc tiếng Bồ Đào Nha (luật), ghi `sentiment_model = 'lexicon-pt-v1'`. Có thể so với M1 trên bản dịch nếu sau này có dịch máy.

**Nhúng vector cho tìm kiếm** (không phải Spark ML): job Python dùng mô hình embedding đa ngôn ngữ chạy CPU (ví dụ họ `multilingual-e5-small`, hiểu được từ khoá tiếng Việt), nhúng `gold.search__product_documents`, ghi vào bảng pgvector trong DB `serving`. Chi tiết ở [05 §7](05-gold-theo-chu-de.md#7-tìm-kiếm-sản-phẩm--goldsearch__-p2).
