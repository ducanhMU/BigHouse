# observability/ — Giám sát & log (xuan_kien)

Engine (Prometheus, Grafana, Filebeat, Elasticsearch) do `infra/monitoring/` chạy. Thư mục này chứa **nội dung**, engine tự nạp:

| Thư mục | Nạp vào | Ghi chú |
|---|---|---|
| `grafana/dashboards/<Thư mục>/*.json` | Grafana (thư mục theo tên thư mục con) | `Ha tang/` có 2 dashboard nền: **Hệ thống**, **Job** |
| `prometheus/*.yml` | Prometheus (`scrape_config_files`) | Mỗi file là danh sách `scrape_configs` bổ sung |
| `alerting/` | (để sau) | Luật cảnh báo |

## Hạ tầng cấp cho bạn
| Thứ | Giá trị |
|---|---|
| Grafana | http://localhost:3000 (Editor; admin trong `.env`) — datasource `Prometheus`, `Logs` (ES `logs-docker-*`) |
| Prometheus API | `http://prometheus:9090` (trong network), http://localhost:9090 |
| Log | ES `logs-docker-*`, trường `container.name`, `service.name`, `message`; giữ 7 ngày |
| Tài khoản đọc cho chatbot | ES `serving_ops`, Airflow `serving_ops` (Viewer), Trino `serving_ops` (catalog `ops`) |

Thêm scrape/dashboard: [docs/huong-dan/them-giam-sat.md](../docs/huong-dan/them-giam-sat.md). Sửa dashboard trên UI được, nhưng **muốn giữ thì export JSON vào đây** qua PR.
