# QĐ-003: Luồng NiFi điều khiển bằng metadata trên OpenMetadata

- Ngày: 30/11/2026
- Trạng thái: **Đã làm** 20/12/2026 (`om_db.py`, `file_landing.py`; cách chạy: [nap-bronze.md](../huong-dan/nap-bronze.md))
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

## Hợp đồng bàn giao bronze (ingestion → lakehouse)

Ingestion (duc_anh) và lakehouse (thu_hien, luu_ly) gặp nhau ở bảng bronze. Hai bên giữ đúng các điểm dưới đây thì làm việc độc lập được:

| Điểm | Cam kết của ingestion |
|---|---|
| Tên bảng | `bronze.<nguồn>__<bảng>`: mỗi bảng nguồn / topic một bảng |
| Cột | Giữ nguyên cột nguồn (bảng ánh xạ kiểu dữ liệu ghi trong `data_flow/ingestion/README.md`), cộng thêm cột kỹ thuật: `_ingest_ts` (UTC, lúc NiFi ghi), `_source`, `_batch_id`, `_op` (`I`/`U`/`D` với CDC, `I` với nạp thường), `_op_ts` (thời điểm commit ở nguồn, với CDC) |
| Cách ghi | INCREMENTAL / CDC / streaming: **chỉ append**. FULL: **ghi đè cả bảng trong một giao dịch** (người đọc không bao giờ thấy bảng rỗng) |
| Partition | Theo ngày của `_ingest_ts` |
| Tín hiệu có dữ liệu mới | Sau mỗi lần commit, NiFi phát Airflow **Asset** event `iceberg://lakehouse/bronze/<bảng>`. DAG phía lakehouse lên lịch theo Asset này, không cần đoán giờ |
| Nhật ký | Mỗi lần nạp ghi một dòng vào `nifi.ingest_log` (bảng, bắt đầu, kết thúc, số dòng, trạng thái, lỗi), và cập nhật Activity Feed của bảng trên OpenMetadata |
| Đổi schema ở nguồn | Thêm cột: bronze tự thêm cột (kiểm trong POC). Xoá cột hoặc đổi kiểu: dừng nạp bảng đó, báo nhóm lakehouse trước khi xử lý |
| Metadata | Mọi bảng bronze có trên OpenMetadata, owner duc_anh, mô tả lấy từ nguồn, tag `Ingest.*` cho biết lịch nạp |

Nhóm lakehouse cần thêm bảng hoặc đổi chế độ nạp thì mở issue **"Yêu cầu nạp dữ liệu"**. Giai đoạn 1, duc_anh gắn tag trên OM theo yêu cầu. Khi luồng ổn định, có thể cho nhóm tự gắn tag.

## Phần hạ tầng (duc_anh) chuẩn bị

- OpenMetadata: bot `nifi-bot` chỉ đọc; tạo sẵn classification `Ingest` và các custom property trên `table` (script khởi tạo, chạy lại không tạo trùng).
- PostgreSQL: DB `nifi` gồm bảng `ingest_checkpoint`, `ingest_log`, và `ingest_config_snapshot`. Bảng snapshot là bản chụp cấu hình đọc từ OM lần gần nhất: OM không trả lời thì NiFi dùng bản này, ingestion không dừng.
- NiFi: controller service dùng chung (`DBCPConnectionPoolLookup`, `RESTIcebergCatalog`, reader/writer), driver JDBC đặt trong volume `/opt/nifi/jdbc` (không symlink), và một **template luồng mẫu** chạy được với DB nguồn mẫu.

## Khác biệt khi triển khai (20/12/2026)

| Thiết kế | Đã làm | Vì sao |
|---|---|---|
| FULL ghi đè trong một giao dịch | Ghi lô mới, rồi xoá lô cũ qua Trino | `PutIcebergRecord` chỉ nối thêm. Người đọc không bao giờ thấy bảng rỗng, nhưng trong vài giây có thể thấy hai lô ⇒ đọc theo `_batch_id` lớn nhất |
| Bronze tự thêm cột | Dừng nạp bảng đó, ghi `FAILED` kèm tên cột | Tránh mất cột mới trong im lặng |
| Ghi kết quả lên Activity Feed của OpenMetadata | Chưa làm, dùng `ingest_log` | Bot NiFi chỉ có quyền đọc |
| Lịch 00:00 UTC | 03:30 UTC (10:30 giờ VN) | Máy chủ tắt 23:00–8:30 giờ VN |
