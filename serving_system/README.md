# serving_system/ — Chatbot multi-agent (xuan_kien)

Chatbot tự lo guardrail và phân quyền người dùng; hạ tầng cấp **tài khoản chỉ đọc cho từng agent** (thiết kế: [kiến trúc §3.4](../docs/kien-truc-va-phuong-an.md)).

## Hạ tầng cấp cho bạn
| Agent | Hệ thống | Địa chỉ (trong network) | Tài khoản (`.env`) |
|---|---|---|---|
| Catalog (BA/DA/DS) | OpenMetadata REST/MCP | `http://openmetadata:8585` | bot `serving-catalog-bot` (chỉ đọc) / `OPENMETADATA_SERVING_BOT_TOKEN` |
| Vận hành (quản trị) | Prometheus | `http://prometheus:9090` | không cần |
| | Elasticsearch (log) | `http://elasticsearch:9200`, index `logs-docker-*` | `serving_ops` / `ES_SERVING_OPS_PASSWORD` |
| | Airflow REST API v2 | `http://airflow-apiserver:8080` | `serving_ops` / `AIRFLOW_SERVING_OPS_PASSWORD` (Viewer) |
| | Trino catalog `ops` (nhật ký nạp) | `https://trino:8443` (verify=False) | `serving_ops` / `TRINO_SERVING_OPS_PASSWORD` |
| Dữ liệu (người dùng thường) | Superset API | `http://superset:8088` | `serving_user` / `SUPERSET_SERVING_USER_PASSWORD` (Gamma) |
| | Trino (dự phòng, chỉ `gold`) | `https://trino:8443` | `serving_user` / `TRINO_SERVING_USER_PASSWORD` |
| Chung | PostgreSQL (lịch sử chat, vector — pgvector) | `postgres:5432/serving` | `serving` / `PG_SERVING_PASSWORD` |

Cần biết khi gọi:
- **Log task Airflow**: lọc `container.name = "airflow-task"`; task hỏng: thêm `log.level = "error"`, nguyên nhân nằm trong `message`; DAG/task/lượt chạy ở `airflow.dag_id`, `airflow.task_id`, `airflow.run_id`.
- **Airflow API**: sắp xếp lượt chạy theo `run_after`, vì lượt chạy tay có `logical_date` rỗng.
- **Nhật ký nạp**: `ops.public.ingest_log` (một dòng mỗi lần nạp: bảng, số dòng, trạng thái, lý do lỗi).
- **Lineage**: OpenMetadata có nguồn → bronze → silver → gold. Bảng trong lakehouse có FQN `lakehouse_trino.iceberg.<schema>.<bảng>`.

Mọi tài khoản trên đã được kiểm: ghi/xoá/đọc ngoài phạm vi đều bị **hệ thống** từ chối.

## Thêm service của bạn
Khai trong `compose.yml` ở thư mục này (đã `include` sẵn, cùng network `lakehouse`):
- Tên service bắt đầu bằng `serving-` (lệnh `sudo lh deploy serving` dựa vào tiền tố này).
- `profiles: [serving]` và thêm `serving` vào `COMPOSE_PROFILES`.
- Cổng bind `${BIND_IP}`; bí mật (API key LLM...) thêm vào `.env.example` dạng `__GEN__` hoặc nhờ duc_anh điền vào `.env`.

## Giao diện AI assistant

Giao diện chat nằm trong [`frontend/`](frontend/). Có thể chạy chế độ chat Gemini trên máy cá nhân theo [hướng dẫn frontend](frontend/README.md). Chế độ này dùng `GEMINI_API_KEY` từ `.env` và phục vụ giao diện cùng API trên cổng `8501`. Kết nối dữ liệu và backend multi-agent là các bước tiếp theo.

Kế hoạch AI cho dữ liệu Olist: [RECOMMENDATIONS.md](RECOMMENDATIONS.md) (baseline, dữ liệu cần có, đánh giá theo thời gian, embedding/LLM và trách nhiệm các nhóm).
