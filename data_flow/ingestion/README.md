# ingestion/ — Nguồn/Kafka → bronze (duc_anh)

NiFi + OpenMetadata, theo [QĐ-002](../../docs/quyet-dinh/002-nifi-ghi-thang-iceberg.md) và [QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md).

| Thứ | Ở đâu |
|---|---|
| Khai báo topic + schema message | `kafka_topics.yaml` |
| Flow NiFi (export JSON) | `nifi_flows/` — `mau_put_iceberg.json` là mẫu ghi Iceberg đã kiểm |
| Luồng file `landing` → bronze | `nifi_flows/file_landing.py` |
| Luồng DB → bronze, điều khiển bằng OpenMetadata | `nifi_flows/om_db.py`, đăng ký nguồn: `openmetadata/dang_ky_nguon.py` |
| Quy ước tag/custom property OM | `openmetadata/` + [QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md) |
| Nhật ký nạp | PG DB `nifi`: `ingest_log`, `ingest_checkpoint`, `ingest_config_snapshot` (đọc qua Trino catalog `ops`) |

Cách chạy, số dòng phải đạt, xử lý lỗi: [docs/huong-dan/nap-bronze.md](../../docs/huong-dan/nap-bronze.md).

Kiểu dữ liệu: **mọi cột bronze là chuỗi nguyên văn** (kể cả cột kỹ thuật), silver ép kiểu. Phân vùng theo ngày của `_ingest_ts`.

Tạo topic theo file khai báo: `python3 infra/scripts/kafka_topics.py` (chạy lại không tạo trùng).
