# serving_system/ — Chatbot multi-agent (xuan_kien)

Chatbot multi-agent của BigHouse sử dụng Gemini (`gemini-3.5-flash-lite` mặc định, có retry + fallback) cùng **8 nguồn dữ liệu chỉ đọc** của Lakehouse, phân quyền theo 5 chế độ (`Auto`, `Data (Gold & BI)`, `Catalog (OM)`, `Ops & Logs`, `Chat only`) và hỗ trợ RBAC theo `X-Auth-User`.

## Hạ tầng kết nối (8/8 nguồn chỉ đọc)

| Agent / Phạm vi | Hệ thống | Địa chỉ (trong network) | Tài khoản (`.env`) |
|---|---|---|---|
| Data (BA/End-user) | Trino (`iceberg.gold`, 37 bảng) | `https://trino:8443` (`verify=False`) | `serving_user` / `TRINO_SERVING_USER_PASSWORD` |
| | Superset API (Gamma) | `http://superset:8088` | `serving_user` / `SUPERSET_SERVING_USER_PASSWORD` |
| | PostgreSQL `pgvector` (Hybrid RAG sản phẩm, thuật ngữ, FAQ + audit) | `postgres:5432/serving` | `serving` / `PG_SERVING_PASSWORD` |
| Catalog (BA/DA/DS) | OpenMetadata REST API (Data Consumer) | `http://openmetadata:8585` | `OPENMETADATA_SERVING_BOT_TOKEN` |
| | PostgreSQL `pgvector` (thuật ngữ `docs/`, FAQ) | `postgres:5432/serving` | `serving` / `PG_SERVING_PASSWORD` |
| Ops (Quản trị) | Prometheus | `http://prometheus:9090` | không cần |
| | Elasticsearch (`logs-docker-*`) | `http://elasticsearch:9200` | `serving_ops` / `ES_SERVING_OPS_PASSWORD` |
| | Airflow REST API v2 (Viewer) | `http://airflow-apiserver:8080` | `serving_ops` / `AIRFLOW_SERVING_OPS_PASSWORD` |
| | Trino catalog `ops` (`ingest_log`, `ingest_checkpoint`) | `https://trino:8443` (`verify=False`) | `serving_ops` / `TRINO_SERVING_OPS_PASSWORD` |
| Cache | Redis DB 2 (TTL metadata 90–120s, fallback in-memory) | `redis:6379/2` | không cần |

Mọi kết nối đều bị khóa chỉ đọc ở cả tầng hệ thống lẫn tầng code (`validate_gold_sql`, `redact_secrets`, tách tool theo mode).

## Đồng bộ Hybrid RAG (`pgvector`)

Script `scripts/sync_pgvector.py` nhúng tăng dần theo `content_hash` / `doc_hash` bằng `gemini-embedding-001` (`768` chiều) vào PostgreSQL `serving` (`kb_documents` + `product_embeddings` + `chat_audit_log`):

```bash
python scripts/sync_pgvector.py --docs-dir /docs --product-limit 1500
```

- `kb_documents`: `docs/{thuat-ngu,giai-thich-dashboard,tra-cuu-su-co}.md` + 27 intent `gold.search__support_kb`.
- `product_embeddings`: top sản phẩm có nhiều review nhất từ `gold.search__product_documents` (có chỉ mục HNSW cosine + GIN `tsvector`, truy vấn RRF).

## RBAC theo `X-Auth-User`

Khi đặt `ENABLE_USER_RBAC=true`, Nginx chuyển tiếp `proxy_set_header X-Auth-User $remote_user;` xuống FastAPI:

- `user` → `data`, `chat_only`
- `analyst` → `auto` (chỉ Data + Catalog), `data`, `catalog`, `chat_only`
- `team` / `admin` → đủ 5 mode

Các yêu cầu vượt quyền trả về `HTTP 403`.

## Observability

- Endpoint `GET /metrics` (chặn `403` ở Nginx public, chỉ mở trong network `lakehouse`).
- Prometheus scrape config: `observability/prometheus/serving.yml` (`serving-chat:8000/metrics`).
- Grafana dashboard: `observability/grafana/dashboards/Serving/serving-overview.json`.
- Structured JSON logs ra `stdout` (không log prompt thô hoặc secret).

## Kiểm thử offline

```bash
python -m unittest discover -s serving_system/tests -v
```
(Hoặc `pytest serving_system/tests/`.)

## Triển khai chuẩn (`sudo lh deploy serving`)

Service trong [`compose.yml`](compose.yml) mang tên `serving-chat` (`profiles: [serving]`). Trước khi chạy `sudo lh deploy serving` từ `main`, cần thêm `GEMINI_API_KEY` (và tùy chọn `ENABLE_USER_RBAC=true`) cùng profile `serving` vào `/opt/lakehouse/.env`.

> Lưu ý phối hợp: tài khoản `serving_user` (Gamma) trên Superset hiện thấy 3/8 dashboard đã publish (IDs 2, 3, 7); cần phối hợp `ducanh` cấp quyền đọc 5 dashboard còn lại nếu muốn Data Agent đọc đầy đủ biểu đồ Phễu/Hành trình/CX/DQ/ML.
