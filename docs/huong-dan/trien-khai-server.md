# Triển khai lên server dùng chung

Dành cho người làm hạ tầng (duc_anh). Làm một lần khi dựng server, khoảng 30–45 phút (phần lớn là thời gian tải và build image).

## 0. Điều kiện

- Ubuntu 24.04, ≥ 32 GB RAM, ≥ 8 vCPU, ≥ 150 GB đĩa trống.
- Có quyền sudo (hoặc nhờ quản trị chạy các lệnh `sudo` bên dưới).
- Server ra được Internet (tải image từ Docker Hub, quay.io, ghcr.io, gcr.io, docker.elastic.co, Maven Central, PyPI).

## 1. Cài Docker (quản trị, sudo)

```bash
git clone https://github.com/ducanhMU/BigHouse.git ~/lakehouse-setup
sudo bash ~/lakehouse-setup/infra/scripts/server/cai-docker.sh ducanh
```

Script cài Docker Engine + Compose plugin từ repo chính thức của Docker, giới hạn log container 50 MB × 3, và thêm `ducanh` vào nhóm `docker`. **Đăng xuất rồi đăng nhập lại**, sau đó kiểm:

```bash
docker version && docker compose version
```

## 2. Thiết lập nhóm, lệnh `lh`, thư mục chạy chính (quản trị, sudo)

Tạo user Linux cho thành viên trước (nếu chưa có): `sudo adduser thu_hien` …

```bash
sudo bash ~/lakehouse-setup/infra/scripts/server/thiet-lap-server.sh \
  --infra ducanh --dev thu_hien,luu_ly,xuan_kien
```

Kết quả:
- `ducanh` thuộc nhóm `lh-infra` + `docker`.
- Thành viên thuộc nhóm `lh-dev`, chỉ được chạy `sudo lh ...`.
- Có thư mục `/opt/lakehouse` và lệnh `/usr/local/bin/lh`.

(Tuỳ chọn, hỏi quản trị) `sudo sysctl -w vm.swappiness=10`, ghi vào `/etc/sysctl.d/99-lakehouse.conf` để giữ sau khi khởi động lại.

## 3. Lấy code và sinh bí mật (ducanh)

```bash
git clone https://github.com/ducanhMU/BigHouse.git /opt/lakehouse
cd /opt/lakehouse
make env                       # sinh .env + secrets/ (mật khẩu, khoá)
```

**Ngay sau bước này, sao lưu `.env` và `secrets/` ra ngoài server.** Mất `LAKEKEEPER_ENCRYPTION_KEY` là mất catalog, mất `secrets/om_*.der` là phải cấp lại token cho OpenMetadata.

Nếu producer Kafka nằm ngoài Docker, sửa `KAFKA_EXTERNAL_HOST` trong `.env` (chốt sau buổi họp).

## 4. Bật hệ thống

```bash
make up          # lần đầu: build Spark/Airflow/Superset + tải image, 15–30 phút
make ps          # mọi service "healthy", mọi job *-init "Exited (0)"
make test        # 11 bài kiểm, mong đợi: 11 OK
```

Muốn bật từng phần để dễ dò lỗi lần đầu:

```bash
make up p=core
make up p=core,observability
make up p=core,observability,orchestration
make up p=core,observability,orchestration,ingest,bi,catalog
```

## 5. Kiểm những thứ chỉ thấy được trên Linux

Trên laptop (Docker Desktop) hai thứ này không hiển thị đúng, nên phải kiểm trên server:

- **Grafana → Hạ tầng → Hệ thống**: biểu đồ CPU/RAM **theo từng service** có dữ liệu (cAdvisor), và ô "Đĩa đã dùng" có số (node-exporter, mountpoint `/`).
- Trường hợp trống: `docker compose logs cadvisor node-exporter`.

## 6. Tự cập nhật code `data_flow/` và `observability/` từ `main`

DAG, job Spark, dbt, dashboard được mount thẳng từ `/opt/lakehouse`. Cho server tự kéo `main` mỗi 2 phút (cron của **root**, vì giai đoạn phát triển mọi người thao tác `/opt/lakehouse` bằng root):

```bash
sudo git config --global --add safe.directory /opt/lakehouse
( sudo crontab -l 2>/dev/null; echo '*/2 * * * * cd /opt/lakehouse && git pull --ff-only -q >> /var/log/lakehouse-pull.log 2>&1' ) | sudo crontab -
```

Thay đổi trong `infra/` **không** tự áp. Người làm hạ tầng chạy `make up` sau khi merge.

## 7. Giao cho thành viên

1. Gửi mỗi người hướng dẫn [truy-cap-giao-dien.md](truy-cap-giao-dien.md) và tên máy + cổng ssh (qua kênh riêng, không ghi vào repo).
2. Tài khoản từng hệ thống: xem `docs/quy-tac-dung-chung.md` §3. Giai đoạn đầu dùng tài khoản trong `.env`, chia qua kênh riêng, **không** qua chat nhóm.
3. Người được giao restart service: thêm dòng vào `infra/scripts/server/lh-restart-allow.txt`.

## Sự cố thường gặp khi dựng

| Triệu chứng | Nguyên nhân | Xử lý |
|---|---|---|
| `pull access denied for lakehouse/...` | Chưa build image tự dựng | `make build` rồi `make up` |
| Một job `*-init` Exited (1) | Service nó phụ thuộc vừa khởi động lại | `docker compose logs <job>`; chạy lại `make up` (job idempotent) |
| Elasticsearch không lên, log `max virtual memory areas` | `vm.max_map_count` thấp | `sudo sysctl -w vm.max_map_count=262144` (server hiện đã đủ) |
| Container bị `Exited (137)` | Thiếu RAM (OOM) | `make ps`, Grafana → Hệ thống; tạm tắt nhóm không dùng: `make up p=...` |
| Prometheus target `trino` down | Sai file `secrets/trino_monitor_password` | `make env` (sinh lại file), `make restart s=prometheus` |
