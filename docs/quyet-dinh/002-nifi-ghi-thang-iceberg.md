# QĐ-002: NiFi ghi thẳng vào Iceberg bronze

- Ngày: 30/11/2026
- Trạng thái: **Đề xuất** — chốt sau POC đầu P3
- Liên quan: [QĐ-001 Lakekeeper](001-iceberg-catalog-lakekeeper.md)

## Bối cảnh

Bản trước đề xuất NiFi đổ file thô vào MinIO, rồi Spark nạp vào Iceberg. Cách đó thêm một chặng và một job phải vận hành cho mỗi bảng. NiFi 2.x đã có sẵn bộ ghi Iceberg tách module:

- `PutIcebergRecord` (processor)
- `RESTIcebergCatalog` (controller service — trỏ Lakekeeper)
- `S3IcebergFileIOProvider` (controller service — ghi S3/MinIO)
- `ParquetIcebergWriter`

## Quyết định

**NiFi ghi thẳng vào bảng Iceberg bronze qua Lakekeeper.** Bronze chỉ append-only (giữ nguyên bản ghi nguồn + cột kỹ thuật `_ingest_ts`, `_source`, `op_type` cho CDC). Silver/gold do dbt-trino làm.

```
Kafka / DBMS ─► NiFi ─► MergeRecord (gom lô) ─► PutIcebergRecord ─► Lakekeeper ─► Iceberg bronze trên MinIO
```

## Rủi ro đã biết — phải POC trước

| Rủi ro | Chi tiết | Cách xử lý |
|---|---|---|
| **S3 FileIO chỉ chạy với vended credentials** | Theo PR NIFI-15062, NiFi không tự cầm key S3; catalog phải cấp credential | Bật vended credentials trên warehouse Lakekeeper ngay từ giai đoạn 1 (MinIO hỗ trợ STS) — sửa so với QĐ-001 |
| **Không cấu hình được endpoint MinIO** | Bug NIFI-15568 (2.7.0–2.8.0): `S3IcebergFileIOProvider` thiếu endpoint tuỳ chỉnh, path-style | Thử xem endpoint do Lakekeeper trả về trong cấu hình bảng có được dùng không; kiểm bản NiFi mới nhất đã sửa chưa |
| **File nhỏ, nhiều snapshot** | Streaming commit liên tục ⇒ hàng nghìn file nhỏ, metadata phình | Gom lô bằng `MergeRecord` (ví dụ ≥ 64 MB hoặc 5 phút) trước khi ghi; Airflow chạy định kỳ `ALTER TABLE … EXECUTE optimize` và `expire_snapshots` qua Trino |
| **Commit xung đột** | Nhiều node/luồng cùng ghi một bảng | Giai đoạn 1 NiFi 1 node; mỗi bảng bronze chỉ một luồng ghi |

## Tiêu chí POC (đầu P3, ~1 ngày)

1. `PutIcebergRecord` ghi được vào bảng trên Lakekeeper + MinIO.
2. Trino đọc thấy đúng số dòng.
3. Dừng MinIO giữa chừng ⇒ FlowFile quay về `failure`/retry, **không mất bản ghi âm thầm**.

## Phương án dự phòng

Nếu POC trượt (thường do bug endpoint MinIO): NiFi `PutS3Object` ghi Parquet vào `s3://bronze-raw/<nguồn>/<bảng>/`, phát Airflow Dataset event, và job Spark nạp vào Iceberg bronze. Mô hình này đã chạy ổn ở cụm tham chiếu (NiFi ghi Parquet ra kho thô, sau đó gộp file bằng Spark). Phần còn lại của kiến trúc không đổi.
