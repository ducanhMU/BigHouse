# 05 — Gold theo chủ đề và phục vụ

## 1. Nguyên tắc

- **Tổ chức theo chủ đề** (data product): mỗi chủ đề trả lời một nhóm câu hỏi, có người dùng và chủ sở hữu rõ. Tên bảng `gold.<chủ đề>__<bảng>`.
- **Chỉ tổng hợp từ silver**, không đọc bronze. Chỉ số định nghĩa **một lần** (trong chủ đề sở hữu nó) và các chủ đề khác tham chiếu lại, không tính lại.
- **Chatbot chỉ đọc gold** (`serving_user`). Mọi thứ chatbot cần phải có ở đây, kèm mô tả cột (dbt `description` → OpenMetadata) ghi rõ grain, đơn vị tiền, múi giờ.
- Báo cáo toàn cầu dùng **USD**; báo cáo từng thị trường có thêm tiền địa phương. Luôn có cột `market`.
- Tách dữ liệu thật và sinh bằng `is_synthetic`.

Quy tắc chỉ số:
- **Doanh thu hàng** `items_value` = Σ giá × số lượng. **Giá trị đơn** `order_value` = `items_value` + phí vận chuyển − giảm giá.
- **Số tiền khách trả** `payment_value` có thể lệch `order_value`; luôn để riêng.
- **Khách** = `customer_key` (Olist: người mua thật `customer_unique_id`).
- **Đơn hợp lệ** = `is_valid_sale = true`.
- **Phiên** loại bỏ `is_bot = true`.

## 2. Bán hàng — `gold.sales__*` (P0)

| Bảng | Grain | Chỉ số / cột chính |
|---|---|---|
| `sales__orders_wide` | 1 đơn | Bảng trung tâm, chỉ JOIN: thông tin đơn + khách (vùng) + giá trị local/USD + hình thức thanh toán chính (PR-10) + số món, sản phẩm, người bán + giao hàng, trễ hạn + điểm review (PR-09) + phiên mua (kênh, thiết bị) + có ticket/trả hàng |
| `sales__daily` | thị trường × ngày | số đơn hợp lệ, `items_value_usd`, `order_value_usd`, AOV, số khách, % khách mới |
| `sales__category_monthly` | thị trường × danh mục chung × tháng | doanh thu, số đơn, số đơn vị, giá bán TB, tỷ lệ trả |
| `sales__product_monthly` | sản phẩm × tháng | như trên, theo sản phẩm (có `title`, `main_image_url` nếu có) |

## 3. Hành trình khách hàng — `gold.journey__*` (P1)

| Bảng | Grain | Nội dung |
|---|---|---|
| `journey__customer_timeline` | 1 điểm chạm của 1 khách | Dòng thời gian hợp nhất: `session` (nguồn, thiết bị), `search` (từ khoá), `purchase` (đơn, giá trị), `delivered` (trễ?), `review` (điểm, cảm xúc), `ticket` (intent), `return`. Cột: `customer_key`, `touch_ts`, `touch_type`, `ref_key`, `summary`, `attributes` (map) |
| `journey__customer_360` | 1 khách | Đơn đầu/cuối, số đơn, tổng chi USD, AOV, số ngày giữa các đơn, **RFM** (điểm R/F/M, phân khúc), số phiên 30 ngày, kênh chính, số ticket, cảm xúc TB, có trả hàng, `is_guest` |
| `journey__path_to_purchase` | 1 đơn | Số phiên và số ngày từ phiên đầu đến khi mua, kênh chạm đầu/cuối, số lần tìm kiếm, số sản phẩm đã xem trước khi mua |

Ví dụ chatbot: "Khách X đã trải qua những gì trước khi gửi khiếu nại?" → đọc `journey__customer_timeline`.

## 4. Phễu chuyển đổi — `gold.funnel__*` (P1)

| Bảng | Grain | Chỉ số |
|---|---|---|
| `funnel__daily` | thị trường × ngày × kênh × thiết bị | phiên, phiên xem sản phẩm, thêm giỏ, thanh toán, mua; tỷ lệ từng bước; `conversion_rate`; doanh thu từ phiên |
| `funnel__product` | sản phẩm × tháng | lượt xem, thêm giỏ, mua; **xem → mua**; bỏ giỏ; xếp hạng "xem nhiều mua ít" |
| `funnel__search_terms` | thị trường × từ khoá chuẩn hoá × tuần | số lần tìm, % không có kết quả, % phiên tìm rồi mua, danh mục được xem sau tìm |

## 5. Cảm xúc khách hàng — `gold.cx__*` (P2)

| Bảng | Grain | Nội dung |
|---|---|---|
| `cx__review_sentiment` | 1 review | review + sản phẩm + danh mục + đơn (nếu có): `rating`, `sentiment_label/score`, `aspects`, `is_rating_text_mismatch`, `is_late` của đơn |
| `cx__product_sentiment_monthly` | sản phẩm × tháng | số review, rating TB, % tiêu cực, khía cạnh bị nhắc nhiều nhất, so với tháng trước |
| `cx__complaint_topics` | danh mục × chủ đề (LDA) × quý | từ khoá đặc trưng của chủ đề, số review, ví dụ review |
| `cx__tickets_daily` | thị trường × ngày × intent | số ticket, % gắn được đơn, % liên quan đơn trễ, cảm xúc TB, mức khẩn |
| `cx__late_delivery_impact` | thị trường × khoảng trễ (0, 1–3, 4–7, >7 ngày) | rating TB, % review tiêu cực, tỷ lệ có ticket, tỷ lệ mua lại |

## 6. Vận hành — `gold.ops__*` (P1)

| Bảng | Grain | Nội dung |
|---|---|---|
| `ops__delivery_sla` | thị trường × vùng × tháng | số ngày giao TB/p90, % trễ, trễ TB |
| `ops__order_lifecycle` | 1 đơn (BR, shop) | thời gian ở mỗi trạng thái (từ `order_status_history`) |
| `ops__returns` | thị trường × danh mục × tháng | tỷ lệ trả, lý do (shop), giá trị trả |
| `ops__seller_scorecard` | người bán × tháng (BR, shop) | doanh thu, % trễ, rating TB, số ticket |

## 7. Tìm kiếm sản phẩm — `gold.search__*` (P2)

Thay cho "multimodal search": **tìm kiếm ngữ nghĩa bằng text**, phục vụ chatbot (RAG).

| Bảng | Grain | Nội dung |
|---|---|---|
| `search__product_documents` | 1 sản phẩm | `product_key`, `market` có bán, `doc_text` = tiêu đề + thương hiệu + danh mục + đặc điểm + mô tả rút gọn + tóm tắt review ("4,3★ từ 1.250 đánh giá; khen: chất lượng; chê: giao hàng"), `price_usd`, `main_image_url`, `doc_hash` |
| `search__support_kb` | 1 intent | câu hỏi mẫu, câu trả lời mẫu (từ Bitext), cho chatbot trả lời CSKH |

Job nhúng vector đọc `search__product_documents` (chỉ dòng `doc_hash` thay đổi), ghi vào DB `serving` (pgvector): `product_embeddings(product_key, embedding vector(384), doc_text, updated_at)`. Chatbot nhúng câu hỏi người dùng (có thể tiếng Việt), tìm gần nhất bằng cosine, rồi lấy giá/rating hiện tại từ gold.

## 8. Dữ liệu cho ML — `gold.ml__*`

| Bảng | Dùng cho | Nội dung |
|---|---|---|
| `ml__review_training` | M1 | `text`, `label` (từ rating), `split` (train/valid/test theo hash ổn định), chỉ review sạch (không dính R-REV-02/03) |
| `ml__ticket_training` | M2 | Bitext `text`, `intent`, `split` |
| `ml__category_training` | M3 | `title`, `category_l1` |
| `ml__session_features` | M5 | đặc trưng phiên (thời lượng, số xem, số tìm, giá TB đã xem, kênh, thiết bị, giờ, là khách quay lại…), `label = converted` |
| `ml__model_runs` | mọi mô hình | `model_name`, `version`, `trained_at`, `train_rows`, `metrics` (map), `model_uri`, `is_active` |
| `ml__ticket_intent_eval` | M2 trên dữ liệu vận hành | intent dự đoán ↔ nhãn thật từ manifest, theo ngày |

## 9. Gợi ý sản phẩm — `gold.reco__*` (P3)

| Bảng | Grain | Nội dung |
|---|---|---|
| `reco__interactions` | khách/người dùng × sản phẩm | trọng số ngầm: xem 1, thêm giỏ 3, mua 5, review tốt +2; có `last_ts` |
| `reco__user_top_n` | khách × hạng | top 10 sản phẩm gợi ý (ALS) chưa mua, kèm điểm |
| `reco__item_similar` | sản phẩm × hạng | sản phẩm tương tự (vector ALS hoặc cùng mua) |

## 10. Chất lượng dữ liệu — `gold.dq__*` (P2)

| Bảng | Grain | Nội dung |
|---|---|---|
| `dq__daily` | ngày × nguồn × bảng × rule | số dòng bị chặn/sửa/cảnh báo, tỷ lệ trên tổng |
| `dq__injected_vs_detected` | ngày × kịch bản | đã chèn, đã bắt, tỷ lệ |
| `dq__reconciliation` | ngày × kiểm tra | kết quả các đối soát (bronze = silver + rejected, purchase ↔ đơn, tổng tiền) |
| `dq__freshness` | bảng | lần cập nhật cuối, độ trễ so với mục tiêu |

## 11. Dashboard Superset

| Dashboard | Chủ đề | Người dùng |
|---|---|---|
| Tổng quan tập đoàn (USD, 4 thị trường) | sales | quản lý |
| Bán hàng theo thị trường | sales, ops | quản lý thị trường |
| Phễu và tìm kiếm | funnel | marketing |
| Hành trình và phân khúc khách | journey | marketing, CSKH |
| Tiếng nói khách hàng | cx | CSKH, BA |
| Giao hàng và trả hàng | ops | vận hành |
| Chất lượng dữ liệu và độ tươi | dq | quản trị, nhóm data |
| Mô hình ML | ml | DS |

## 12. Chatbot (serving system)

| Câu hỏi mẫu | Nguồn | Persona |
|---|---|---|
| "Doanh thu tháng này của Việt Nam so với Mỹ (USD)?" | `sales__daily` | người dùng thường |
| "Từ khoá nào khách tìm nhiều mà không ra kết quả?" | `funnel__search_terms` | marketing |
| "Tìm cho tôi ấm đun nước inox dưới 30 đô, được đánh giá tốt" | pgvector + `search__product_documents` | người dùng thường |
| "Khách chê gì nhiều nhất ở danh mục đồ bếp?" | `cx__product_sentiment_monthly`, `cx__complaint_topics` | BA |
| "Giao trễ ảnh hưởng thế nào đến đánh giá?" | `cx__late_delivery_impact` | DA |
| "Khách X đã trải qua những gì trước khi khiếu nại?" | `journey__customer_timeline` | CSKH |
| "Gợi ý sản phẩm cho khách X" | `reco__user_top_n` | CSKH |
| "Làm sao để huỷ đơn?" | `search__support_kb` | người dùng thường |
| "Hôm qua dữ liệu nguồn nào lỗi nhiều nhất?" | `dq__daily` | quản trị |
| "`order_value` khác `payment_value` thế nào?" | glossary OpenMetadata | BA/DA/DS |

## 13. OpenMetadata

- Mô tả bảng/cột silver, gold viết trong `schema.yml` của dbt, OM quét về hằng ngày.
- **Data product / domain** trên OM theo đúng các chủ đề gold, mỗi chủ đề một owner.
- **Glossary** "GlobalMart": Thị trường, Đơn hợp lệ, Doanh thu hàng, Giá trị đơn, Số tiền khách trả, Khách, Phiên, Tỷ lệ chuyển đổi, Giao trễ, Cảm xúc, Intent. Gắn vào cột gold.
- Tag `Synthetic` cho bảng/cột dữ liệu sinh; tag `Ingest.*` ở bronze ([QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md)).
