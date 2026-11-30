# Kế hoạch demo — chạy vài luồng nhỏ, báo cáo nhóm, thử nối chatbot

> Mục đích: chứng minh hạ tầng chạy được từ đầu đến cuối với dữ liệu nhỏ, để nhóm thấy khuôn mẫu trước khi làm luồng thật.
> Khi đã chốt dữ liệu thật (họp 01/12), chỉ cần thay nguồn. Khung luồng, quy ước và hợp đồng giữ nguyên.

## 1. Dữ liệu demo

Chưa có dữ liệu thật nên dùng một bộ **bán hàng mẫu** nhỏ, có đủ các kiểu dữ liệu cần thử:

| Nguồn demo | Nằm ở | Thử cái gì |
|---|---|---|
| PostgreSQL nguồn mẫu: `customers`, `products`, `orders` (script sinh dữ liệu, có cập nhật) | `data_flow/sources/demo_db/` | Batch FULL (customers, products) và INCREMENTAL theo `updated_at` (orders) |
| Producer Python bắn sự kiện `order_events` (JSON, vài sự kiện/giây) | `data_flow/sources/demo_producer/` | Streaming qua Kafka, có schema trong `kafka_topics.yaml` |

Dữ liệu thật về thì thay hai thư mục này. Phần còn lại không đổi.

## 2. Ba luồng demo

### D1 — Batch: DB nguồn → … → dashboard

```mermaid
flowchart LR
  DB[("demo_db")] -->|"OM gắn tag Ingest.Daily"| NF["NiFi"]
  NF -->|"FULL / INCREMENTAL"| B["bronze.demo__orders<br/>bronze.demo__customers<br/>bronze.demo__products"]
  B -->|"Asset event → DAG<br/>Spark: dedupe, MERGE"| S["silver.sales__orders<br/>silver.sales__customers"]
  S -->|dbt-trino| G["gold.sales__daily_revenue<br/>gold.sales__top_products"]
  G --> SS["Superset:<br/>dashboard Doanh thu"]
  DB -.->|"DAG đối soát số dòng"| R["gold.ops__recon"]
  B -.-> R
  S -.-> R
```

Chứng minh được:
- luồng metadata-driven (gắn tag là NiFi tự nạp);
- hợp đồng bronze;
- Spark và Trino/dbt cùng làm việc trên một bộ bảng;
- DAG chạy theo sự kiện, không theo giờ đoán trước;
- đối soát số dòng;
- dashboard có số.

### D2 — Streaming: producer → Kafka → bronze

```mermaid
flowchart LR
  P["demo_producer"] -->|"JSON, schema khai trong yaml"| K["Kafka:<br/>demo.sales.order_events"]
  K --> NF["NiFi<br/>gom lô 1 phút"]
  NF -->|append| B["bronze.demo__order_events"]
  B -->|"Asset event, Spark MERGE"| S["silver.sales__order_events"]
```

Chứng minh được:
- streaming qua Kafka;
- gom lô trước khi ghi để tránh file nhỏ;
- job bảo trì Iceberg gộp file;
- theo dõi lag và hàng đợi trên Grafana.

### D3 — Nối thử với chatbot (theo vai trò)

Chưa cần chatbot. Mình viết **script gọi thẳng** từng điểm truy cập bằng đúng tài khoản agent sẽ dùng. Khi xuan_kien gắn agent vào, kết quả phải giống hệt:

| Vai trò người hỏi | Câu hỏi mẫu | Agent gọi vào | Tài khoản | Kết quả mong đợi |
|---|---|---|---|---|
| BA / DA / DS | "Bảng nào có doanh thu theo ngày? Lấy từ đâu?" | OpenMetadata (MCP: search, lineage) | `serving-catalog-bot` | Ra `gold.sales__daily_revenue`, mô tả cột, lineage ngược về `demo_db.orders` |
| Quản trị | "Hôm nay job nào lỗi / chạy chậm? Luồng nạp nào hỏng?" | Airflow API (DAG run), Prometheus (thời gian task), ES (log lỗi), Trino catalog `ops` (`ingest_log`) | `serving_ops` | Danh sách DAG run lỗi, top task chậm, dòng log lỗi, bảng nạp lỗi |
| Người dùng thường | "Doanh thu tuần này so với tuần trước?" | Superset API (dữ liệu chart/dataset đã duyệt); dự phòng là Trino trên `gold` | `serving_user` | Số liệu khớp với dashboard |
| (kiểm chặn) | Agent thử `DROP TABLE` / đọc `bronze` / ghi Superset | — | mỗi tài khoản trên | **Bị từ chối** ở chính hệ thống |

## 3. Hạ tầng cần có cho từng mốc báo cáo

| Mốc | Cần xong | Báo cáo nhóm được gì |
|---|---|---|
| **M1 — Lakehouse lõi** | B0–B3 | Trino, Spark, dbt chạy trên cùng bảng Iceberg (dữ liệu `tpch`), DAG smoke, Grafana có số. Nhóm lakehouse bắt đầu viết job/model được |
| **M2 — D1 batch đủ đường** | + B4 (Kafka, NiFi), B5 (Superset), B6 (OpenMetadata) | Gắn tag trên OM là có dashboard, và có đối soát |
| **M3 — D2 + D3** | + tài khoản serving theo vai trò | Streaming chạy; checklist nối chatbot cho xuan_kien |

Sau mỗi mốc, viết một báo cáo ngắn trong `docs/bao-cao/`: làm được gì, số đo (thời gian chạy, số dòng, tài nguyên), vướng gì, việc tiếp theo.

## 4. Câu hỏi cho buổi họp 01/12

1. Bài toán và câu hỏi nghiệp vụ cụ thể là gì? Điền theo [mẫu thiết kế luồng](mau-thiet-ke-luong-du-lieu.md).
2. Nguồn thật: loại DB, số bảng, khối lượng, tăng mỗi ngày. Có producer nào, định dạng message ra sao?
3. Cần thời gian thực hay hằng giờ/hằng ngày là đủ? Có cần biết bản ghi bị xoá ở nguồn (CDC) không?
4. Có dữ liệu phi cấu trúc (file PDF, ảnh) không? Giai đoạn 1 đề xuất **chưa** làm.
5. Danh sách vai trò người dùng chatbot và vai trò nào được thấy dữ liệu nào.
6. Góp ý [quy tắc dùng chung](quy-tac-dung-chung.md).
