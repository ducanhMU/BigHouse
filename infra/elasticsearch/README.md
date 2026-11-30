# Elasticsearch 9 (1 node)

**Vai trò:** kho log mọi container (`logs-docker-*`, xoá sau `ES_LOG_RETENTION_DAYS` ngày) + search index của OpenMetadata (`om_*`).
Không mở cổng ra host; xem log qua Grafana (datasource **Logs**).

## User (tạo bởi `init.sh`)
| User | Quyền |
|---|---|
| `elastic` | superuser (chỉ hạ tầng) |
| `filebeat` | ghi `logs-docker-*` |
| `grafana`, `serving_ops` | đọc `logs-docker-*` |
| `openmetadata` | toàn quyền trên index `om_*` |

Tách ES của log khỏi OM là việc đầu tiên của giai đoạn 2 (log nhiều làm OM chậm theo).
