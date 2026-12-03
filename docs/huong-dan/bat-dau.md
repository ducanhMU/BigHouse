# Bắt đầu (mọi thành viên)

1. **Tài khoản server:** gửi SSH public key cho duc_anh, đợi được tạo user (giai đoạn phát triển: có quyền Docker, xem [quy tắc §2](../quy-tac-dung-chung.md#2-tài-khoản-trên-server-linux)).
2. **Tunnel tới các UI:** làm theo [truy-cap-giao-dien.md](truy-cap-giao-dien.md): khai báo `~/.ssh/config` trên **laptop**, rồi `ssh -N lakehouse`. Giữ cửa sổ này mở.
3. **Mở UI** (bảng đầy đủ, đăng nhập, xử lý lỗi: [truy-cap-giao-dien.md](truy-cap-giao-dien.md#bước-4-mở-ui)):
   - Airflow http://localhost:8081 · Superset http://localhost:8088 · OpenMetadata http://localhost:8585 · Grafana http://localhost:3000 · Trino http://localhost:8080
4. **Mật khẩu:** file `~/.lakehouse-credentials` trong home của bạn trên server (chỉ bạn đọc được). Không gửi lại qua chat.
5. **Clone repo riêng** trên server (để chạy thử bằng `lh`): `git clone https://github.com/ducanhMU/BigHouse.git ~/lakehouse`
6. **Xem trạng thái:** `cd /opt/lakehouse && docker compose ps` · log: `docker compose logs --since 30m trino` (hoặc `sudo lh status`, `sudo lh logs trino`)
7. Đọc [quy tắc dùng chung](../quy-tac-dung-chung.md) và README của vùng mình (`data_flow/`, `observability/`, `serving_system/`).
