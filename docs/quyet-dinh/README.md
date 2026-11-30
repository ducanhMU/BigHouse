# Các quyết định kiến trúc (QĐ)

Mỗi quyết định một file: bối cảnh → các lựa chọn → quyết định → rủi ro → cách kiểm.
Thêm quyết định mới: lấy số kế tiếp, đặt tên `NNN-ten-ngan.md`, thêm một dòng vào bảng dưới.

| Số | Quyết định | Trạng thái |
|---|---|---|
| [001](001-iceberg-catalog-lakekeeper.md) | Iceberg catalog dùng Lakekeeper | Đề xuất |
| [002](002-nifi-ghi-thang-iceberg.md) | NiFi ghi thẳng vào Iceberg bronze | Đề xuất, chờ POC |
| [003](003-metadata-driven-openmetadata.md) | Luồng NiFi điều khiển bằng metadata trên OpenMetadata | Đề xuất |
| [004](004-cong-giao-dien-reverse-proxy.md) | Cổng giao diện: ssh tunnel (gđ 1), Traefik + SSO (gđ 2), không dùng Knox | Đề xuất |
| [005](005-spark-va-trino-chia-vai.md) | Spark và Trino chạy song song, chia vai theo loại tải | Đề xuất |
| [006](006-object-storage-silo.md) | Object storage dùng Silo, dự phòng SeaweedFS | Đề xuất, chờ kiểm STS |
