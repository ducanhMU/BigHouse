# PostgreSQL (dùng chung)

**Vai trò:** DB metadata của mọi ứng dụng; mỗi app 1 database + 1 role riêng.
**Phụ thuộc:** —  **Ai dùng:** Lakekeeper, Airflow, Superset, OpenMetadata (+ Airflow của OM), NiFi (checkpoint), chatbot (`serving`), Trino catalog `ops` (chỉ đọc DB `nifi`).

## Truy cập
| Cổng | Dùng để | Đăng nhập |
|---|---|---|
| 5432 (127.0.0.1) | DBeaver, `psql` qua tunnel | role theo app, mật khẩu `PG_<APP>_PASSWORD`; superuser `postgres` / `POSTGRES_PASSWORD` (chỉ hạ tầng) |

## Cấu hình
| File / biến | Ý nghĩa |
|---|---|
| `init/init.sh` | Danh sách DB/role/extension (mảng `APPS`), bảng ingestion trong DB `nifi`, role `trino_ops` |
| `compose.yml` | `max_connections=500`, `shared_buffers=512MB`, `pg_stat_statements`, log câu > 5 s |

DB hiện có: `lakekeeper`, `airflow`, `superset`, `openmetadata` (pgcrypto), `om_airflow`, `nifi`, `serving` (pgvector).

## Vận hành
- `make logs s=postgres`; vào psql: `docker compose exec postgres psql -U postgres`.
- `pg-init` chạy mỗi lần `make up`: tạo cái còn thiếu, đặt lại mật khẩu theo `.env`.

## Mở rộng
**Thêm DB cho ứng dụng mới:** thêm dòng `"<app>|${PG_<APP>_PASSWORD}|<limit>|<extension>"` vào `APPS` trong `init/init.sh`, thêm `PG_<APP>_PASSWORD=__GEN__` vào `.env.example`, rồi `make env && make up`.

## Sự cố thường gặp
| Triệu chứng | Nguyên nhân | Xử lý |
|---|---|---|
| App báo `too many connections for role` | Chạm `CONNECTION LIMIT` của role | Tăng limit trong `APPS`, `make up` |
| `pg-init` Exited (1) | Sai mật khẩu superuser sau khi đổi `.env` | Mật khẩu superuser chỉ áp lúc tạo volume; đổi lại bằng `ALTER ROLE postgres PASSWORD ...` |
