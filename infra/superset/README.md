# Superset 6.1

**Vai trò:** BI trên lakehouse qua Trino (user `superset`: chỉ đọc `silver`, `gold`).
**Ai dùng:** nhóm data flow (Alpha), người xem (Gamma), chatbot (`serving_user`, Gamma, qua API).

## Truy cập
| Cổng | Đăng nhập |
|---|---|
| 8088 | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |

Kết nối **"Lakehouse (Trino)"** được tạo sẵn (`register_trino.py`).

## Cấu hình
| File | Ý nghĩa |
|---|---|
| `Dockerfile` | + driver `trino`, `psycopg2` |
| `pythonpath/superset_config.py` | DB metadata, cache Redis, cờ tính năng |
| `init.sh` | Migrate, admin, user `serving_user`, đăng ký Trino |

## Cho chatbot
- `serving_user` (Gamma) chỉ thấy dataset được cấp quyền: Settings → List Roles → tạo role, gán `datasource access` từng dataset.
- Superset 6.1 có MCP server (cần cài thêm `apache-superset[fastmcp]`): mở issue khi xuan_kien cần.
