# Object storage (Silo — fork được duy trì của MinIO)

**Vai trò:** lưu mọi dữ liệu lakehouse (S3) + cấp credential tạm (STS) cho Lakekeeper. Lý do chọn: [QĐ-006](../../docs/quyet-dinh/006-object-storage-silo.md).
**Ai dùng:** Lakekeeper (STS), Trino/NiFi/Spark (qua credential Lakekeeper cấp), Spark (event log), backup.

## Truy cập
| Cổng | Dùng để | Đăng nhập |
|---|---|---|
| 9001 | Console web | `S3_ROOT_USER` / `S3_ROOT_PASSWORD` (chỉ hạ tầng) |
| 9000 | S3 API (`mc`, `aws s3`) | user `lakekeeper` / `spark` / `backup` (secret trong `.env`) |

## Cấu hình
| File | Ý nghĩa |
|---|---|
| `init.sh` | Tạo bucket `warehouse`, `landing`, `spark-events` (+ `logs/`), `backup`; user + policy |
| `policies/*.json` | Quyền từng user (bucket nào) |

Mọi service chỉ dùng biến `S3_ENDPOINT`/`S3_REGION`. Đổi sang SeaweedFS: chỉ sửa thư mục này và `.env`.

## Mở rộng
- **Thêm bucket:** thêm tên vào vòng `for b in ...` trong `init.sh`.
- **Thêm user:** thêm file `policies/<tên>-rw.json` + một dòng trong vòng user của `init.sh` + biến `S3_<TÊN>_SECRET=__GEN__`.

## Sự cố thường gặp
| Triệu chứng | Xử lý |
|---|---|
| Trino/NiFi báo `Access Denied` khi ghi | Kiểm policy `lakekeeper-rw` còn bucket `warehouse`; `docker compose logs object-storage-init` |
