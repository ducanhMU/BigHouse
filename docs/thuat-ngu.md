# Thuật ngữ

> Các từ dùng trong tài liệu của dự án, giải thích theo đúng nghĩa trong hệ thống này.

## Kiến trúc dữ liệu

| Thuật ngữ | Nghĩa trong dự án |
|---|---|
| **Lakehouse** | Kho dữ liệu đặt trên object storage (file Parquet) nhưng truy vấn và cập nhật được như CSDL, nhờ định dạng bảng Iceberg |
| **Medallion** | Chia dữ liệu thành 3 tầng chất lượng tăng dần: bronze → silver → gold |
| **Bronze** | Bản sao nguyên văn của nguồn, mọi cột là chuỗi, chỉ thêm cột kỹ thuật. Dựng lại được silver từ đây |
| **Silver** | Dữ liệu đã làm sạch, hợp nhất 4 thị trường về một mô hình chung (`ecom__*`), chưa tổng hợp |
| **Gold** | Bảng phục vụ theo chủ đề nghiệp vụ (sales, funnel, cx…), dashboard và chatbot chỉ đọc tầng này |
| **Landing** | Bucket S3 chứa file nguồn chờ nạp (CSV, JSONL) |
| **Mô hình chung** | Một bộ bảng cho mọi nguồn: cùng tên cột, khoá có tiền tố nguồn, tiền local + USD, giờ UTC + ngày địa phương |
| **Thị trường (`market`)** | BR, UK, VN, US; review Amazon không thuộc thị trường nào nên là `EXT` |
| **`source_system`** | Hệ thống nguồn: `olist`, `uci_retail`, `shop`, `amazon` |
| **Dữ liệu sinh (synthetic)** | Dữ liệu do generator tạo, `is_synthetic = true` |

## Iceberg và lưu trữ

| Thuật ngữ | Nghĩa |
|---|---|
| **Apache Iceberg** | Định dạng bảng trên file Parquet: có schema, giao dịch nguyên tử, MERGE/UPDATE/DELETE, lịch sử phiên bản |
| **Catalog / Lakekeeper** | Dịch vụ giữ "bảng X hiện ở file metadata nào". Lakekeeper là catalog REST, lưu con trỏ trong Postgres |
| **Namespace** | Nhóm bảng: `bronze`, `silver`, `gold` (tương đương schema) |
| **Snapshot** | Một phiên bản của bảng sau mỗi lần ghi. Giữ 7 ngày, xem lại được (time travel) |
| **Commit** | Đổi bảng sang snapshot mới, nguyên tử: người đọc thấy bản cũ hoặc bản mới, không thấy nửa chừng |
| **Vended credentials** | Lakekeeper cấp cho client quyền S3 tạm, chỉ cho thư mục của bảng đang đọc/ghi |
| **Partition (phân vùng)** | Chia file theo giá trị cột (vd `market`, ngày) để truy vấn bỏ qua phần không cần đọc |
| **MERGE** | Ghi theo khoá: có rồi thì cập nhật, chưa có thì thêm. Chạy lại cho cùng kết quả (idempotent) |
| **Copy-on-write** | Cách Iceberg cập nhật: viết lại file chứa dòng đổi thay vì sửa tại chỗ |
| **Bảo trì (maintenance)** | DAG 02:00 gộp file nhỏ, xoá snapshot cũ, xoá file mồ côi |
| **Object storage / S3** | Kho file kiểu S3 (Silo), chứa `landing`, `warehouse`, `spark-events`, `backup` |

## Nạp và điều phối

| Thuật ngữ | Nghĩa |
|---|---|
| **Ingest / nạp** | Đưa dữ liệu nguồn vào bronze (do NiFi làm) |
| **FULL / INCREMENTAL / STREAM** | Nạp cả bảng mỗi lần / chỉ dòng mới theo cột `updated_at` / liên tục từ Kafka |
| **Lô (`_batch_id`)** | Một lần nạp; silver nhớ lô đã xử lý trong `_checkpoint` |
| **Checkpoint** | Mốc đã xử lý: NiFi nhớ `updated_at` lớn nhất, silver nhớ lô bronze cuối |
| **Tag `Ingest.Daily` / `Ingest.Hourly`** | Nhãn trên OpenMetadata báo NiFi nạp bảng đó hằng ngày / hằng giờ |
| **Topic Kafka** | Kênh sự kiện: `web.ga4.events` (clickstream), `shop.oms.order_status` (trạng thái đơn) |
| **DAG** | Một quy trình trên Airflow gồm các task có thứ tự |
| **Asset** | "Bảng X vừa được ghi" trong Airflow. DAG khai `schedule = Asset(...)` sẽ tự chạy khi bảng đó đổi |
| **Pool** | Giới hạn số task cùng loại chạy đồng thời: `spark` 2, `trino` 1 |
| **Generator** | Chương trình sinh dữ liệu sống cho VN/US (đơn, sự kiện, ticket) và chèn lỗi có chủ đích |
| **Manifest** | File generator ghi kèm: lỗi đã chèn, nhãn thật của ticket, để đối chiếu |

## Xử lý

| Thuật ngữ | Nghĩa |
|---|---|
| **Spark** | Engine xử lý phân tán; làm silver và ML. Driver chạy trong Airflow, executor trên `spark-worker` |
| **Trino** | Engine SQL phân tán; chạy dbt gold và query của Superset |
| **dbt** | Công cụ viết bảng gold bằng SQL (`models/`), kèm test và tài liệu |
| **Model dbt `table` / `incremental`** | Dựng lại cả bảng mỗi lần / chỉ MERGE phần mới |
| **Full-refresh** | Bắt model incremental dựng lại toàn bộ |
| **Tag `nang`** | Nhãn dbt cho 3 model review rất lớn, chạy riêng 1 luồng |
| **Sessionize** | Gom sự kiện của một người thành phiên; nghỉ quá 30 phút là phiên mới |
| **As-of join** | Ghép với tỷ giá của ngày gần nhất trước hoặc bằng ngày giao dịch |
| **Seed** | File CSV nhỏ trong dbt nạp thành bảng tham chiếu (`ref__*`, `ecom__markets`) |

## Chất lượng dữ liệu

| Thuật ngữ | Nghĩa |
|---|---|
| **Luật DQ (`R-xxx-nn`)** | Quy tắc kiểm dữ liệu, mã theo nhóm (`R-ORD` đơn, `R-EVT` sự kiện…) |
| **P1 / P2 / P3** | Chặn (vào `ecom__rejected`) / sửa rồi gắn cờ / chỉ gắn cờ cảnh báo |
| **`dq_flags`** | Cột mảng mã luật đã chạm dòng đó |
| **Priority rule (`PR-xx`)** | Quy tắc chọn bản ghi khi trùng (vd bản `updated_at` mới nhất thắng) |
| **Cách ly** | Đưa dòng hỏng sang `silver.ecom__rejected` thay vì bỏ đi |
| **Đối soát (reconciliation)** | So số liệu giữa 2 nơi phải khớp (vd bronze = silver + rejected) |
| **Độ tươi (freshness)** | Bao lâu kể từ lần cập nhật cuối so với hạn mục tiêu |

## Học máy

| Thuật ngữ | Nghĩa |
|---|---|
| **M1…M6** | 6 mô hình: cảm xúc review, intent ticket, danh mục sản phẩm, chủ đề phàn nàn, phiên có mua, gợi ý sản phẩm |
| **Chấm điểm (scoring)** | Dùng mô hình đã học để ghi dự đoán vào dữ liệu mới |
| **Bản active** | Phiên bản mô hình đang dùng để chấm (`is_active` trong `ml__model_runs`) |
| **F1 macro** | Trung bình F1 các lớp, không thiên lớp đông |
| **AUC / AUC-PR** | Khả năng xếp hạng đúng của mô hình phân loại 2 lớp; AUC-PR nhạy với lớp hiếm |
| **precision@10** | Trong 10 gợi ý, tỷ lệ món khách thật sự tương tác |
| **Rò rỉ nhãn (leakage)** | Đặc trưng chứa thông tin của chính kết quả cần đoán, làm chỉ số đẹp giả |
| **Lệch miền (domain shift)** | Mô hình học trên dữ liệu khác hẳn dữ liệu áp dụng (M3: tiêu đề Amazon ↔ mô tả hàng sỉ UCI) |
| **ALS** | Thuật toán gợi ý học vector khách và sản phẩm từ tương tác |
| **LDA** | Thuật toán tìm chủ đề trong văn bản |
| **GBT** | Gradient-boosted trees, mô hình cây cho M5 |

## Nghiệp vụ

| Thuật ngữ | Nghĩa |
|---|---|
| **AOV** | Giá trị đơn trung bình |
| **CR (conversion rate)** | Tỷ lệ phiên có mua |
| **Phễu (funnel)** | Phiên → xem sản phẩm → thêm giỏ → thanh toán → nhập thanh toán → mua |
| **RFM** | Phân khúc khách theo Recency (gần đây), Frequency (bao nhiêu lần), Monetary (chi bao nhiêu) |
| **Đơn hợp lệ (`is_valid_sale`)** | Đơn tính doanh thu: không huỷ, không bị chặn |
| **Giao trễ** | Giao sau ngày hẹn (`estimated_delivery_date`) |
| **P90** | 90 % trường hợp nằm dưới giá trị này |
| **Intent** | Ý định của câu hỏi CSKH (huỷ đơn, theo dõi đơn, hoàn tiền…) |
