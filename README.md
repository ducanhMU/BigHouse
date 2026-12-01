# LakeHouse

Nền tảng Data Lakehouse trên Docker Compose cho dự án nhóm:
**Kafka + NiFi** (ingest) · **Iceberg trên object storage + Lakekeeper** (lưu trữ, catalog) · **Spark + Trino + dbt** (xử lý, truy vấn) · **Airflow** (điều phối) · **Superset** (BI) · **OpenMetadata** (catalog, điều khiển ingestion) · **Prometheus + Grafana + Elasticsearch** (giám sát, log) · chatbot multi-agent (serving).

## Ai làm ở đâu

| Thư mục | Phụ trách | Nội dung |
|---|---|---|
| [infra/](infra/) | duc_anh | Dựng và chạy mọi thành phần |
| [data_flow/ingestion/](data_flow/ingestion/) | duc_anh | Nguồn/Kafka → bronze (NiFi + OpenMetadata) |
| [data_flow/sources/](data_flow/sources/), [lakehouse/](data_flow/lakehouse/), [bi/](data_flow/bi/) | thu_hien, luu_ly | Nguồn, bronze → silver → gold, dashboard |
| [observability/](observability/) | xuan_kien | Dashboard, scrape thêm, cảnh báo |
| [serving_system/](serving_system/) | xuan_kien | Chatbot multi-agent |
| [docs/](docs/) | cả nhóm | Kiến trúc, quyết định, quy tắc, hướng dẫn |

Mỗi thư mục có README mở đầu bằng **"Hạ tầng cấp cho bạn"**. Đọc trước: [quy tắc dùng chung](docs/quy-tac-dung-chung.md) · [bắt đầu](docs/huong-dan/bat-dau.md).

## Chạy

```bash
make env     # sinh .env + secrets/ (mật khẩu, khoá) — sao lưu 2 thứ này ra ngoài máy
make up      # bật hệ thống (lần đầu build + tải image 15–30 phút)
make test    # 11 bài kiểm: Trino ↔ Lakekeeper ↔ storage, Spark, Airflow+dbt, Kafka, NiFi, Superset, OpenMetadata, giám sát
make help    # các lệnh khác
```

Cần khoảng 28–35 GB RAM khi bật tất cả. Máy nhỏ hơn thì bật từng nhóm: `make up p=core,observability,orchestration`.
Triển khai lên server: [docs/huong-dan/trien-khai-server.md](docs/huong-dan/trien-khai-server.md). Cổng và tài khoản: [infra/README.md](infra/README.md).

## Trạng thái (01/12/2026)

Đã triển khai trên server dùng chung (Ubuntu 24.04, 8 vCPU, 43 GB RAM): 38 container, `make test` **11/11 OK**.

| Bước | Nội dung | Trạng thái |
|---|---|---|
| B0 | PostgreSQL, Redis, object storage (Silo, STS) | ✅ chạy, đã kiểm |
| B1 | Lakekeeper, Trino (xác thực + phân quyền), Spark + **POC NiFi → Iceberg** | ✅ chạy, đã kiểm; POC đạt |
| B2 | Prometheus, Grafana (2 dashboard), cAdvisor, node-exporter, statsd, Elasticsearch, Filebeat | ✅ chạy, đã kiểm (cAdvisor/node: kiểm lại trên server Linux) |
| B3 | Airflow 3 + dbt-trino + Spark client mode, DAG smoke + bảo trì Iceberg | ✅ chạy, đã kiểm |
| B4 | Kafka + Kafka UI, NiFi 2.13 | ✅ chạy, đã kiểm |
| B5 | Superset 6.1 | ✅ chạy, đã kiểm |
| B6 | OpenMetadata 2.1 + quét metadata Trino | ✅ chạy, đã kiểm |
| B7 | Sao lưu tự động (rclone) | ⏳ chưa làm — sao lưu tay theo [vận hành](docs/huong-dan/van-hanh.md) |
| — | Luồng demo D1–D3 | ⏳ sau buổi chốt bài toán & dữ liệu ([kế hoạch](docs/ke-hoach-demo.md)) |

Kiến trúc và lý do từng lựa chọn: [docs/kien-truc-va-phuong-an.md](docs/kien-truc-va-phuong-an.md) · [docs/quyet-dinh/](docs/quyet-dinh/) · [docs/README.md](docs/README.md).
