# Thêm giám sát

**Thêm target Prometheus:** tạo `observability/prometheus/<tên>.yml`:
```yaml
scrape_configs:
  - job_name: kafka-exporter
    static_configs: [{targets: ["kafka-exporter:9308"]}]
```
Merge → server kéo code → `curl -X POST http://localhost:9090/-/reload`. Exporter mới cần chạy như một service: khai trong `compose.yml` của vùng mình hoặc nhờ infra.

**Thêm dashboard:** làm trên Grafana UI → Share → Export → Save to file → đặt vào `observability/grafana/dashboards/<Thư mục>/<tên>.json` → PR. Tên thư mục con = thư mục trên Grafana. Datasource dùng uid `prometheus` và `logs`.

**Xem log:** Grafana → Explore → datasource **Logs** → lọc `container.name:"lakehouse-trino-1"` hoặc `message:*ERROR*`.

Metric hay dùng: `airflow_task_finish_total{state}`, `airflow_task_duration_seconds`, `trino_execution_name_QueryManager_*`, `metrics_master_apps_Value`, `container_memory_working_set_bytes`, `node_filesystem_avail_bytes`.
