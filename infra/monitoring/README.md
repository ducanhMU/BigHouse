# Giám sát nền

**Vai trò:** thu metrics + log; Grafana hiển thị. **Nội dung** (dashboard, scrape thêm, cảnh báo) nằm ở [`observability/`](../../observability/) — vùng của xuan_kien.

| Service | Thu gì |
|---|---|
| `prometheus` (9090) | Scrape mọi target bên dưới; giữ 15 ngày / 10 GB |
| `cadvisor` | CPU/RAM/IO/OOM từng container |
| `node-exporter` | Máy chủ: CPU, RAM, đĩa |
| `statsd-exporter` | Metrics Airflow (task, DAG, pool) — map tên ở `statsd/mapping.yml` |
| `filebeat` | Log mọi container + log từng task Airflow (`container.name: airflow-task`, kèm `airflow.dag_id`, `airflow.task_id`, `airflow.run_id`) → ES `logs-docker-lakehouse` |
| `grafana` (3000) | Datasource **Prometheus** + **Logs** (ES); dashboard nạp từ `observability/grafana/dashboards/` |

Target có sẵn (`prometheus/prometheus.yml`): prometheus, cadvisor, node, airflow, lakekeeper, object-storage, trino (user `monitor`), spark-master, spark-applications, spark-worker.

Thêm scrape / dashboard: [docs/huong-dan/them-giam-sat.md](../../docs/huong-dan/them-giam-sat.md). Trên Docker Desktop (Mac) cAdvisor không thấy từng container — bình thường; kiểm trên server Linux.
