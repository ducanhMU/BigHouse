# Vận hành hằng ngày (người làm hạ tầng)

| Việc | Lệnh |
|---|---|
| Trạng thái | `make ps` · kiểm toàn bộ: `make test` |
| Log | `make logs s=<service>` hoặc Grafana Explore |
| Áp thay đổi `infra/` | `git pull && make up` |
| Restart một service | `make restart s=<service>` |
| Tắt (giữ dữ liệu) | `make down` |
| Xoá sạch (KHÔNG hoàn tác) | `make clean` (gõ xác nhận) |
| Tạo topic | `python3 infra/scripts/kafka_topics.py` |

**Sao lưu tối thiểu (trước khi có job backup tự động):** `.env` + `secrets/` ra ngoài server mỗi khi thay đổi; dump DB metadata:
```bash
docker compose exec -T postgres pg_dump -U postgres -Fc lakekeeper > lakekeeper_$(date +%F).dump
```
(làm tương tự cho `openmetadata`, `airflow`, `superset`, `nifi`).

**Theo dõi đĩa:** Grafana → Hệ thống → "Đĩa đã dùng". Trên 80 %: xem `docker system df`, dọn image cũ `docker image prune`, kiểm retention Kafka/ES/Prometheus.

**Nâng phiên bản image:** đổi tag trong `.env.example` **và** `.env`, đọc changelog (đặc biệt Lakekeeper 0.x, OpenMetadata), `make up`, `make test`.
