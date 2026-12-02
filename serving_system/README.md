# serving_system/ — Chatbot multi-agent + PixelRAG (xuan_kien)

Chatbot tự lo guardrail và phân quyền người dùng; hạ tầng cấp **tài khoản chỉ đọc cho từng agent** (thiết kế: [kiến trúc §3.4](../docs/kien-truc-va-phuong-an.md)).

## Hạ tầng cấp cho bạn
| Agent | Hệ thống | Địa chỉ (trong network) | Tài khoản (`.env`) |
|---|---|---|---|
| Catalog (BA/DA/DS) | OpenMetadata REST/MCP | `http://openmetadata:8585` | bot tạo trên UI OM (role Data Consumer) |
| Vận hành (quản trị) | Prometheus | `http://prometheus:9090` | không cần |
| | Elasticsearch (log) | `http://elasticsearch:9200`, index `logs-docker-*` | `serving_ops` / `ES_SERVING_OPS_PASSWORD` |
| | Airflow REST API v2 | `http://airflow-apiserver:8080` | `serving_ops` / `AIRFLOW_SERVING_OPS_PASSWORD` (Viewer) |
| | Trino catalog `ops` (nhật ký nạp) | `https://trino:8443` (verify=False) | `serving_ops` / `TRINO_SERVING_OPS_PASSWORD` |
| Dữ liệu (người dùng thường) | Superset API | `http://superset:8088` | `serving_user` / `SUPERSET_SERVING_USER_PASSWORD` (Gamma) |
| | Trino (dự phòng, chỉ `gold`) | `https://trino:8443` | `serving_user` / `TRINO_SERVING_USER_PASSWORD` |
| Chung | PostgreSQL (lịch sử chat, vector — pgvector) | `postgres:5432/serving` | `serving` / `PG_SERVING_PASSWORD` |

Mọi tài khoản trên đã được kiểm: ghi/xoá/đọc ngoài phạm vi đều bị **hệ thống** từ chối.

## Kiến trúc dịch vụ trong `serving_system/`

- **`serving-gateway`** (`serving/`, cổng `${BIND_IP}:8502` → `8000`):
  - **Multi-Agent + Guardrail (`app/agents.py`)**: định tuyến theo vai trò `user` (Data: Superset + Trino `gold`), `catalog` (OpenMetadata Data Consumer), `ops` (Prometheus + Elasticsearch `logs-docker-*` + Airflow v2 + Trino `ops`); chặn truy vấn DDL/DML hoặc truy cập ngoài phạm vi role.
  - **PixelRAG trên `pgvector` (`app/pixel_rag.py`)**: lưu dual-vector (`semantic` 768-dim + `visual` 24-dim) ngay trong PostgreSQL DB `serving` (không dựng thêm Qdrant), tài sản ảnh/PDF lưu trên volume `serving-assets` (hoặc Silo S3 nếu được cấp `SERVING_S3_ACCESS_KEY`/`SERVING_S3_SECRET_KEY`).
  - **Lakehouse Gold Connector (`app/lakehouse_connector.py`)**: kết nối Lakekeeper (`http://lakekeeper:8181/catalog`) + Trino `iceberg.gold` (`serving_user`), nhận webhook từ Airflow tại `POST /api/lakehouse/webhook/airflow`.
  - **Observability**: xuất Prometheus metrics tại `/metrics` (`pixelrag_*`, `serving_agent_calls_total`, `serving_guardrail_blocks_total`) và log JSON ra `stdout` cho Filebeat thu vào Elasticsearch.
- **`serving-ui`** (`ui/`, cổng `${BIND_IP}:8501` → `80`): React + TypeScript + Nginx reverse proxy `/api/`, `/v1/`, `/metrics` tới `serving-gateway:8000`.

## Chạy & triển khai

```bash
# Chạy kèm core/observability hoặc toàn bộ stack:
make up p=core,observability,serving

# Trên server dùng chung (sau khi merge main):
sudo lh deploy serving
```

Điền `GEMINI_API_KEY` (và `OPENMETADATA_SERVING_BOT_TOKEN` sau khi tạo bot `serving-catalog-bot` trên OpenMetadata UI) vào `.env` trên server.
