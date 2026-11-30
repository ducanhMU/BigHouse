# Bắt đầu (mọi thành viên)

1. **Tài khoản server:** gửi SSH public key cho duc_anh, đợi được thêm vào nhóm `lh-dev`.
2. **Tunnel tới các UI:** chép `infra/scripts/ssh-config.example` vào `~/.ssh/config` trên laptop, điền máy/cổng/user, rồi `ssh lakehouse`. Giữ cửa sổ này mở.
3. **Mở UI** (bảng đầy đủ: [infra/README.md](../../infra/README.md#cổng-chỉ-mở-trên-127001--truy-cập-qua-ssh-tunnel)):
   - Airflow http://localhost:8081 · Superset http://localhost:8088 · OpenMetadata http://localhost:8585 · Grafana http://localhost:3000 · Trino http://localhost:8080
4. **Mật khẩu:** file `~/.lakehouse-credentials` trong home của bạn trên server (chỉ bạn đọc được). Không gửi lại qua chat.
5. **Clone repo riêng** trên server (để chạy thử bằng `lh`): `git clone https://github.com/ducanhMU/LakeHouse.git ~/lakehouse`
6. **Xem trạng thái:** `sudo lh status` · log: `sudo lh logs trino --since 30m`
7. Đọc [quy tắc dùng chung](../quy-tac-dung-chung.md) và README của vùng mình (`data_flow/`, `observability/`, `serving_system/`).
