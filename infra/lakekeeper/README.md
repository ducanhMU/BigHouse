# Lakekeeper (Iceberg REST catalog)

**Vai trò:** sổ đăng ký mọi bảng Iceberg; cấp credential S3 tạm thời (STS) cho engine. [QĐ-001](../../docs/quyet-dinh/001-iceberg-catalog-lakekeeper.md).
**Phụ thuộc:** postgres (DB `lakekeeper`), object-storage.  **Ai dùng:** Trino, Spark, NiFi (đều qua `http://lakekeeper:8181/catalog`).

## Truy cập
| Cổng | Dùng để |
|---|---|
| 8181 | UI `http://localhost:8181/ui`, REST API `/catalog`, `/management` |

Giai đoạn 1 **không xác thực** (`allowall`) ⇒ quy ước: chỉ xem trên UI, không tạo/xoá warehouse/namespace bằng tay.

## Cấu hình
| Biến / file | Ý nghĩa |
|---|---|
| `LAKEKEEPER_ENCRYPTION_KEY` | Mã hoá credential lưu trong DB. **Mất là mất warehouse — sao lưu cùng `.env`** |
| `LAKEKEEPER_WAREHOUSE` | Tên warehouse (`lakehouse`) |
| `init.sh` | Bootstrap + tạo warehouse (bucket `warehouse`, STS bật). Namespace bronze/silver/gold do `trino-init` tạo |

## Mở rộng
Thêm warehouse (vd tách dev/prod): thêm khối tạo warehouse trong `init.sh`, rồi thêm catalog Trino/Spark trỏ warehouse mới.
