# Quy ước metadata điều khiển ingestion

Tạo sẵn bởi job `openmetadata-init`:
- Classification `Ingest`: tag `Ingest.Daily` (03:30 UTC = 10:30 giờ VN), `Ingest.Hourly`.
- Custom property trên bảng: `nifi_connection`, `ingest_mode` (FULL/INCREMENTAL), `increment_column`, `fetch_filter`, `target_table`.

Gắn tag + điền property lên **bảng nguồn** trên OpenMetadata ⇒ lượt chạy kế tiếp NiFi tự nạp bảng đó vào bronze.
