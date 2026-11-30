# Thêm thành phần hạ tầng (người làm hạ tầng)

1. `infra/<tên>/compose.yml` theo khuôn: `profiles`, `restart: unless-stopped`, `logging` (50m×3), `healthcheck`, `mem_limit`, cổng `${BIND_IP}:...`.
2. Bí mật: biến `__GEN__` trong `.env.example`; `make env` sinh thêm (không đụng biến cũ).
3. Khởi tạo: job `<tên>-init` idempotent (`restart: "no"`), service chính `depends_on` nó bằng `service_completed_successfully`.
4. Thêm `include` vào `docker-compose.yml`, dòng vào bảng `infra/README.md`, viết `infra/<tên>/README.md` theo khuôn.
5. Có metrics: thêm job vào `infra/monitoring/prometheus/prometheus.yml`. Có đường dữ liệu mới: thêm bài kiểm vào `kiem_tra.py`.
6. `docker compose config --quiet`, `make up p=...`, `make test`, PR.
