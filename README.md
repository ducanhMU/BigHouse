# LakeHouse

Nền tảng Data Lakehouse chạy trên Docker Compose:
Kafka + NiFi (ingest) · MinIO + Iceberg + Spark + dbt + Trino (lakehouse) · Airflow (điều phối) · Superset (BI) · OpenMetadata (catalog) · Prometheus + Grafana + Elasticsearch (vận hành).

- Đánh giá kiến trúc & lộ trình: [docs/kien-truc-va-phuong-an.md](docs/kien-truc-va-phuong-an.md)
- Thiết kế hạ tầng core giai đoạn 1: [docs/thiet-ke-ha-tang-core.md](docs/thiet-ke-ha-tang-core.md)
- Các quyết định: [docs/quyet-dinh/](docs/quyet-dinh/)
- Bài học từ cụm tham chiếu: [docs/bai-hoc-cum-tham-chieu.md](docs/bai-hoc-cum-tham-chieu.md)
- Mẫu thiết kế luồng dữ liệu: [docs/mau-thiet-ke-luong-du-lieu.md](docs/mau-thiet-ke-luong-du-lieu.md) · Kế hoạch demo: [docs/ke-hoach-demo.md](docs/ke-hoach-demo.md)
- **Quy tắc dùng chung server (đọc trước khi bắt đầu):** [docs/quy-tac-dung-chung.md](docs/quy-tac-dung-chung.md)

## Trạng thái

Đang ở bước P0 (khung repo). Hướng dẫn chạy sẽ được bổ sung theo từng bước.
