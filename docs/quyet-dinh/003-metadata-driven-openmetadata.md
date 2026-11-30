# QĐ-003: Luồng NiFi điều khiển bằng metadata trên OpenMetadata

- Ngày: 30/11/2026
- Trạng thái: **Đề xuất**
- Thay cho đề xuất cũ "bảng điều khiển `ctl.ingest_config` trong PostgreSQL"

## Bối cảnh

Mô hình này đã chạy production ở cụm tham chiếu: NiFi không khai báo bảng nào; danh sách bảng và cách nạp nằm trên OpenMetadata (tag + custom property). Làm theo mẫu đã chứng minh, bản đơn giản trước.

## Quy ước metadata (trên entity `table` của OpenMetadata)

| Loại | Tên | Ý nghĩa |
|---|---|---|
| Tag | `Ingest.Daily` (giai đoạn sau thêm `Ingest.Hourly`…) | Bảng được nạp theo lịch đó |
| Custom property | `nifi_connection` | Khoá chọn DBCP trong `DBCPConnectionPoolLookup` (trùng chính xác, phân biệt hoa thường) |
| Custom property | `ingest_mode` | `FULL` / `INCREMENTAL` |
| Custom property | `increment_column` | Cột mốc tăng dần (khi `INCREMENTAL`) |
| Custom property | `fetch_filter` | Điều kiện `WHERE` thêm (cấm `;` và comment) |
| Custom property | `target_table` | Ghi đè tên bảng bronze mặc định `bronze.<nguồn>__<schema>__<bảng>` |

## Luồng batch đơn giản (giai đoạn 1)

```
GenerateFlowFile (CRON, Primary)
 ► InvokeHTTP GET OpenMetadata /api/v1/search/query?q=tags.tagFQN:"Ingest.Daily"   (token bot nifi, chỉ đọc)
 ► SplitJson  (1 FlowFile / bảng)
 ► sinh câu SQL + thuộc tính đích từ custom property  (ExecuteScript Groovy hoặc UpdateAttribute + Expression Language)
 ► [INCREMENTAL] LookupAttribute checkpoint ← PG nifi.ingest_checkpoint ; lấy mốc mới = MAX(cột) trên nguồn
 ► ExecuteSQLRecord qua DBCPConnectionPoolLookup ─► MergeRecord ─► PutIcebergRecord (bronze)
 ► [chỉ sau khi ghi thành công] cập nhật checkpoint
 ► POST Airflow Dataset event  (bronze.<bảng> đã có dữ liệu mới) ─► DAG dbt silver/gold chạy
 ► POST OpenMetadata Activity Feed (kết quả thành công/thất bại)
```

Luồng streaming: `ConsumeKafkaRecord` (topic theo pattern) ► MergeRecord ► PutIcebergRecord, offset chỉ commit sau khi ghi xong.

## Làm đúng hơn bản tham chiếu (bài học vận hành)

1. **Cập nhật checkpoint SAU khi ghi đích thành công** — bản tham chiếu ghi checkpoint trước, ghi đích lỗi là mất khoảng dữ liệu.
2. **Mọi nhánh `failure` đều phải đi về một chỗ có cảnh báo** (log lên Activity Feed + metric) — không auto-terminate `failure` ở processor ghi, không để FlowFile nằm im trong hàng đợi "cụt".
3. **FULL load dùng Iceberg overwrite theo giao dịch** — không có khoảng trống "xoá rồi mới ghi".
4. **Back-pressure thật** trên connection (ví dụ 10.000 FlowFile / 1 GB), không để 1 triệu / 1000 GB.
5. **Không phụ thuộc script nằm trên đĩa node** — mọi thứ nằm trong flow hoặc trong repo này.
6. **Kiểm soát content archive** (retention ngắn, % đĩa thấp) — archive từng ăn hàng trăm GB/node.
7. Dataset URI phát cho Airflow lấy từ **đúng bảng đích thực tế**, không ghép lại theo quy ước.

## Phần hạ tầng (duc_anh) chuẩn bị

- OpenMetadata: bot `nifi-bot` chỉ đọc; tạo sẵn classification `Ingest` và các custom property trên `table` (script khởi tạo, chạy lại không tạo trùng).
- PostgreSQL: DB `nifi` (bảng `ingest_checkpoint`, nhật ký).
- NiFi: controller service dùng chung (`DBCPConnectionPoolLookup`, `RESTIcebergCatalog`, reader/writer), driver JDBC đặt trong volume `/opt/nifi/jdbc` (không symlink), và một **template luồng mẫu** chạy được với DB nguồn mẫu.
