# NiFi 2.x

**Vai trò:** đồng bộ nguồn (DB, Kafka) → Iceberg bronze, điều khiển bằng metadata trên OpenMetadata. [QĐ-002](../../docs/quyet-dinh/002-nifi-ghi-thang-iceberg.md), [QĐ-003](../../docs/quyet-dinh/003-metadata-driven-openmetadata.md).
**Vận hành:** duc_anh (1 tài khoản single-user).

## Truy cập
| Cổng | Dùng để |
|---|---|
| 8444 | https://localhost:8444/nifi (chứng chỉ tự ký) — `NIFI_USERNAME` / `NIFI_PASSWORD` |

## Cấu hình đã đặt
| Thứ | Giá trị | Vì sao |
|---|---|---|
| Heap | 2 GB (container 3 GB) | |
| Content archive | 6 giờ / 20 % đĩa | Archive từng chiếm hàng trăm GB/node ở cụm tham chiếu |
| Repo | mỗi repo một named volume, không symlink | Symlink repo từng làm NiFi không khởi động được |
| Driver JDBC | volume `/opt/nifi/jdbc` (job `nifi-jdbc-init`) | Có sẵn PostgreSQL, Trino |
| `NIFI_SENSITIVE_PROPS_KEY` | trong `.env` | Mất khoá = phải nhập lại mật khẩu trong flow |

## Ghi Iceberg (đã kiểm POC)
Controller service: `RESTIcebergCatalog` (URI `http://lakekeeper:8181/catalog`, warehouse `lakehouse`, Authentication = BEARER, token bất kỳ) → `S3IcebergFileIOProvider` (VENDED_CREDENTIALS, Endpoint `http://object-storage:9000`, Path Style = true) → `ParquetIcebergWriter`. Processor `PutIcebergRecord` (bảng phải tạo trước; reader phải có schema rõ ràng). Mẫu: `data_flow/ingestion/nifi_flows/mau_put_iceberg.json`.

## Mở rộng
- **Thêm driver JDBC:** thêm lệnh tải vào job `nifi-jdbc-init` (`compose.yml`), `make up`.
