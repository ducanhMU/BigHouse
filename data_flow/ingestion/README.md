# ingestion/ — Nguồn/Kafka → bronze (duc_anh)

NiFi + OpenMetadata, theo [QĐ-002](../../docs/quyet-dinh/002-nifi-ghi-thang-iceberg.md) và [QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md).

| Thứ | Ở đâu |
|---|---|
| Khai báo topic + schema message | `kafka_topics.yaml` |
| Flow NiFi (export JSON) | `nifi_flows/` — `mau_put_iceberg.json` là mẫu ghi Iceberg đã kiểm |
| Quy ước tag/custom property OM | `openmetadata/` + [QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md) |
| Nhật ký nạp | PG DB `nifi`: `ingest_log`, `ingest_checkpoint`, `ingest_config_snapshot` (đọc qua Trino catalog `ops`) |

Bảng ánh xạ kiểu dữ liệu nguồn → Iceberg: bổ sung khi chốt loại DB nguồn.

Tạo topic theo file khai báo: `python3 infra/scripts/kafka_topics.py` (chạy lại không tạo trùng).
