# QĐ-005: Spark và Trino chạy song song — chia vai theo loại tải

- Ngày: 30/11/2026
- Trạng thái: **Đề xuất**
- Thay mục "Spark tuỳ chọn" trong bản trước

## Câu hỏi phản biện thường gặp: "Có Trino rồi sao còn Spark?" (hoặc ngược lại)

Lakehouse **tách lưu trữ khỏi tính toán**. Dữ liệu chỉ có **một bản**: bảng Iceberg trên MinIO, đăng ký trong Lakekeeper. Engine nào nói được chuẩn Iceberg REST đều đọc/ghi được cùng bảng đó. Vì vậy mình chọn **engine theo loại tải**, không phải chọn một engine cho mọi việc. Đây cũng là mô hình gốc của Iceberg: Netflix tạo ra Iceberg để Spark (ETL) và Trino/Presto (truy vấn) dùng chung một bộ bảng.

| | **Spark** — engine *xử lý* | **Trino** — engine *truy vấn* |
|---|---|---|
| Kiểu chạy | Chia stage, ghi kết quả trung gian ra đĩa (shuffle/spill), **task lỗi thì chạy lại task đó** | MPP, dữ liệu chảy trong bộ nhớ giữa các node, không chờ stage |
| Mạnh ở | Job **dài, nặng**: join/dedupe bảng lớn, xử lý lại lịch sử, chạy hàng giờ vẫn không chết vì một lỗi nhỏ | Truy vấn **ngắn, nhiều người cùng lúc**: dashboard, SQL ad-hoc, chatbot — trả lời trong vài giây |
| Yếu ở | Khởi động chậm (vài chục giây), không hợp dashboard | Bị giới hạn bởi RAM; query quá nặng thì bị huỷ cả query |
| Ngôn ngữ | SQL + **Python/Scala API** (PySpark, MLlib) | Chỉ SQL |
| Iceberg | Đầy đủ nhất: `MERGE INTO`, mọi procedure bảo trì (`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`…) | Đọc/ghi, `MERGE`, `optimize`, `expire_snapshots` cơ bản |

**Tóm một câu: Spark lo phần *ghi nặng*, Trino lo phần *đọc nhanh*; cả hai cùng làm việc trên một bộ bảng Iceberg.**

## Chia vai trong luồng

```mermaid
flowchart LR
  NF["NiFi"] -->|append| B["bronze"]
  B -->|"Spark: làm sạch, dedupe,<br/>MERGE CDC, join lớn"| S["silver"]
  S -->|"dbt-trino: mô hình nghiệp vụ,<br/>tổng hợp"| G["gold"]
  G --> TR["Trino"]
  S --> TR
  TR --> SS["Superset"]
  TR --> CB["Chatbot"]
  TR --> OM["OpenMetadata"]
  SPM["Spark: bảo trì bảng định kỳ<br/>compaction, expire snapshot"] -.-> B
  SPM -.-> S
  SPM -.-> G
  AF["Airflow"] -.->|SparkSubmit| B
  AF -.->|dbt run| S
  AF -.-> SPM
```

| Tầng / việc | Engine | Lý do |
|---|---|---|
| NiFi → bronze | NiFi (`PutIcebergRecord`) | Ingest, xem [QĐ-002](002-nifi-ghi-thang-iceberg.md) |
| **bronze → silver** | **Spark** (job PySpark do Airflow chạy) | Tầng nặng nhất: dữ liệu thô khối lớn, khử trùng, gộp CDC (`MERGE INTO`), chuẩn hoá kiểu, join bảng lớn; cần chịu lỗi và spill ra đĩa |
| **silver → gold** | **dbt-trino** | Mô hình nghiệp vụ bằng SQL, dữ liệu đã gọn; người làm phân tích quen SQL; dbt có test, tài liệu, lineage |
| Bảo trì bảng Iceberg (compaction file nhỏ do streaming, expire snapshot, xoá file mồ côi) | **Spark** | Bộ procedure đầy đủ; job nặng về I/O |
| Xử lý lại lịch sử (backfill) nhiều tháng | **Spark** | Chạy lâu, cần chịu lỗi |
| Dashboard, SQL ad-hoc, chatbot, OpenMetadata quét | **Trino** | Độ trễ thấp, nhiều người dùng |
| ML / feature engineering (khi có bài toán) | **Spark** (PySpark) | Trino không làm được |

Ranh giới không cứng: bảng silver nhỏ, logic đơn giản thì nhóm có thể làm luôn bằng dbt-trino. Quy tắc chọn: **job vượt ~10 phút, hoặc vượt RAM Trino, hoặc cần Python ⇒ Spark.**

## Triển khai

- Spark standalone: `spark-master` + `spark-worker` (giai đoạn 1 một worker, thêm worker bằng `--scale`).
- Airflow gửi job bằng `SparkSubmitOperator`, **client mode**: driver chạy trong container Airflow (Spark standalone không hỗ trợ cluster mode cho Python).
  - Image Airflow cần thêm Java 17 và pyspark cùng phiên bản với cụm.
  - Đặt `spark.driver.host`, cố định `spark.driver.port` và `spark.blockManager.port` để executor gọi ngược về được driver.
  - Giới hạn bằng Airflow pool `spark` (2 slot) để driver không ăn hết RAM container Airflow.
- Catalog `lakehouse` kiểu REST trỏ Lakekeeper, vended credentials — cùng bảng Trino nhìn thấy.
- **Spark History Server** đọc event log trong bucket `spark-events` ⇒ xem lại từng job đã chạy: stage nào chậm, lệch dữ liệu (skew), spill bao nhiêu.
- Metrics Spark (driver/executor) xuất Prometheus (`PrometheusServlet`).
- Code job đặt trong repo `spark/jobs/` (chỗ của teammate), mount vào Airflow.

Hướng nâng cấp (giai đoạn 2): **Spark Connect** — server Spark chạy thường trực, Airflow/Jupyter chỉ cần client mỏng, không phải chở driver; hoặc chuyển Spark lên Kubernetes.
