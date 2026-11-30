# Trino (engine truy vấn)

**Vai trò:** truy vấn SQL trên lakehouse: dbt (silver → gold), Superset, chatbot, OpenMetadata, người dùng. Chia vai với Spark: [QĐ-005](../../docs/quyet-dinh/005-spark-va-trino-chia-vai.md).
**Phụ thuộc:** lakekeeper.  **Ai dùng:** Airflow/dbt (`etl`), Superset (`superset`), OM (`openmetadata`), chatbot (`serving_*`), thành viên.

## Truy cập
| Cổng | Dùng để |
|---|---|
| 8080 | Web UI (đăng nhập user/mật khẩu Trino) |
| 8443 | JDBC/CLI qua HTTPS tự ký: `jdbc:trino://localhost:8443/iceberg?SSL=true&SSLVerification=NONE` |

CLI: `docker compose exec -e TRINO_PASSWORD=... trino trino --server https://localhost:8443 --insecure --user admin --password`

## Cấu hình (`etc/`)
| File | Ý nghĩa |
|---|---|
| `catalog/iceberg.properties` | Iceberg qua Lakekeeper, vended credentials |
| `catalog/tpch.properties` | Dữ liệu mẫu |
| `catalog/ops.properties` | Chỉ đọc DB `nifi` (nhật ký ingestion) |
| `rules.json` | **Phân quyền** theo user/nhóm (catalog → schema → bảng) |
| `groups.txt` | Nhóm người dùng (`data_flow`, `serving`) |
| `resource-groups.json` | Ưu tiên/giới hạn query: `etl` > `serving_*` > người dùng (mỗi người 3 query cùng lúc) |
| `../auth-init.sh` | Sinh `password.db` (bcrypt) từ `.env` + `secrets/trino-users.txt` |

Vì sao bật xác thực + HTTPS ngay từ đầu: không xác thực thì Trino tin mọi tên user client tự khai ⇒ `rules.json` vô nghĩa. Client Python của Trino chỉ gửi mật khẩu qua HTTPS.

## Mở rộng
- **Thêm user cá nhân:** thêm dòng `ten:matkhau` vào `secrets/trino-users.txt`, thêm vào nhóm trong `etc/groups.txt`, `make up` (job `trino-auth-init` sinh lại, Trino tự nạp sau ≤ 1 phút).
- **Thêm catalog:** thêm `etc/catalog/<tên>.properties` (mật khẩu dùng `${ENV:BIẾN}`), thêm quyền trong `rules.json`, `make restart s=trino`.

## Sự cố thường gặp
| Triệu chứng | Nguyên nhân | Xử lý |
|---|---|---|
| `Access Denied: Cannot select from table` | Đúng thiết kế — user không có quyền | Xem `rules.json`; cần thêm quyền thì mở issue |
| `authenticators were not loaded` | Trino vừa khởi động lại | Đợi 30 s; task Airflow nên có `retries` |
| `cannot use authentication with HTTP` | Client gọi cổng 8080 bằng mật khẩu | Dùng `https://trino:8443` + `verify=False` |
