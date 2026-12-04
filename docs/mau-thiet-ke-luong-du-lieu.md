# Mẫu thiết kế luồng dữ liệu

> Dùng trong buổi chốt bài toán & dữ liệu (01/12) và mỗi khi thêm luồng mới.
> Mỗi luồng (một nhóm bảng phục vụ một bài toán) điền một bản. Lưu tại `data_flow/data_design/<số>-<ten-luong>.md`; quy ước chung ở `data_flow/data_design/00-quy-uoc-chung.md`.

## 0. Bài toán

- **Câu hỏi nghiệp vụ cần trả lời:**
- **Ai dùng** (BA/DA/DS, quản trị, người dùng thường) **và dùng qua đâu** (dashboard Superset, chatbot, SQL):
- **Độ tươi cần có** (thời gian thực / hằng giờ / hằng ngày):

## 1. Nguồn (input) — thu_hien, luu_ly

| Nguồn | Loại | Bảng / topic | Khối lượng hiện có | Tăng mỗi ngày | Cách lấy |
|---|---|---|---|---|---|
| | DB (loại gì) / producer / file | | dòng, GB | | FULL / INCREMENTAL (cột mốc) / streaming |

Với producer Kafka, ghi schema message:

```yaml
topic: <nguồn>.<schema>.<bảng>
key: <trường làm key>
format: json
schema:
  - {name: order_id, type: long, nullable: false}
  - {name: amount, type: decimal(18,2)}
  - {name: event_ts, type: timestamp}
```

## 2. Bronze — duc_anh (ingestion)

Theo hợp đồng bronze trong [QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md): giữ nguyên cột nguồn, cộng thêm các cột kỹ thuật `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`.

| Bảng bronze | Từ nguồn | Chế độ ghi | Lịch (tag `Ingest.*`) | Ghi chú kiểu dữ liệu |
|---|---|---|---|---|
| `bronze.<nguồn>__<bảng>` | | append / overwrite | | |

## 3. Silver — làm sạch, chuẩn hoá (Spark)

| Bảng silver | Từ bronze | Khoá chính | Xử lý | Cách ghi |
|---|---|---|---|---|
| `silver.<miền>__<thực thể>` | | | dedupe theo …, ép kiểu …, bỏ bản ghi `_op = D` … | MERGE theo khoá / overwrite partition |

Schema chi tiết:

| Cột | Kiểu | Null? | Ý nghĩa | Lấy từ |
|---|---|---|---|---|

## 4. Gold — mô hình nghiệp vụ (dbt-trino)

| Bảng gold | Từ silver | Độ chi tiết (grain) | Chỉ số | Chiều |
|---|---|---|---|---|
| `gold.<miền>__<chủ đề>` | | 1 dòng / ngày / cửa hàng | doanh thu, số đơn | ngày, cửa hàng, khu vực |

Schema + kiểm tra dữ liệu:

| Cột | Kiểu | Ý nghĩa (ghi vào OpenMetadata) | Test dbt (`not_null`, `unique`, khoảng giá trị) |
|---|---|---|---|

## 5. Output — ai dùng, dùng thế nào

| Đầu ra | Dùng bởi | Dạng |
|---|---|---|
| Dashboard Superset `<tên>` | người dùng thường, qua chatbot | chart X, Y |
| Bảng gold qua Trino | DA/DS, chatbot | SQL |
| Mô tả, lineage trên OpenMetadata | BA/DA/DS, qua chatbot | — |

## 6. Kiểm soát

- **Đối soát:** số dòng nguồn ↔ bronze ↔ silver, ngưỡng lệch chấp nhận được.
- **Độ tươi:** bảng gold phải có dữ liệu mới trước mấy giờ.
- **Chủ sở hữu** từng bảng (một luồng ghi duy nhất mỗi bảng).
