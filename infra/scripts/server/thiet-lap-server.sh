#!/usr/bin/env bash
# Thiết lập server dùng chung (quản trị chạy MỘT lần, cần sudo). Idempotent.
#   sudo bash thiet-lap-server.sh --infra ducanh --dev thu_hien,luu_ly,xuan_kien
#   Giai đoạn phát triển (cả nhóm có docker): --infra ducanh,thu_hien,luu_ly,xuan_kien
#   Người ĐẦU TIÊN trong --infra là chủ /opt/lakehouse.
# Làm gì:
#   - Nhóm lh-infra (+docker): người làm hạ tầng.  Nhóm lh-dev: thành viên (KHÔNG có docker).
#   - /opt/lakehouse: bản clone chạy chính, chủ sở hữu là người làm hạ tầng.
#   - Lệnh /usr/local/bin/lh + sudoers cho nhóm lh-dev chỉ được chạy đúng lệnh đó.
set -euo pipefail
[ "$(id -u)" -eq 0 ] || { echo "Chạy bằng sudo"; exit 1; }
INFRA=""; DEV=""
while [ $# -gt 0 ]; do
  case "$1" in
    --infra) INFRA="$2"; shift ;;
    --dev)   DEV="$2"; shift ;;
    *) echo "Tham số lạ: $1"; exit 1 ;;
  esac; shift
done
[ -n "$INFRA" ] || { echo "Thiếu --infra <user>"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"

getent group lh-infra >/dev/null || groupadd lh-infra
getent group lh-dev   >/dev/null || groupadd lh-dev
getent group docker   >/dev/null || { echo "Chưa cài Docker: chạy cai-docker.sh trước"; exit 1; }

IFS=',' read -ra infras <<<"$INFRA"
for u in "${infras[@]}"; do
  [ -n "$u" ] || continue
  id "$u" >/dev/null 2>&1 || { echo "Chưa có user Linux '$u' — tạo trước rồi chạy lại"; continue; }
  usermod -aG lh-infra,docker "$u" && echo "$u -> lh-infra, docker"
done
OWNER="${infras[0]}"
IFS=',' read -ra devs <<<"$DEV"
for u in "${devs[@]}"; do
  [ -n "$u" ] || continue
  id "$u" >/dev/null 2>&1 || { echo "Chưa có user Linux '$u' — tạo trước (adduser $u) rồi chạy lại"; continue; }
  usermod -aG lh-dev "$u" && echo "$u -> lh-dev"
done

install -d -o "$OWNER" -g lh-infra -m 2775 /opt/lakehouse
install -o root -g root -m 755 "$HERE/lh" /usr/local/bin/lh
cat > /etc/sudoers.d/lakehouse <<'SUDO'
# Thành viên lh-dev chỉ được chạy lệnh lh (không có quyền docker/root khác)
%lh-dev ALL=(root) NOPASSWD: /usr/local/bin/lh, /usr/local/bin/lh *
%lh-infra ALL=(root) NOPASSWD: /usr/local/bin/lh, /usr/local/bin/lh *
SUDO
chmod 440 /etc/sudoers.d/lakehouse
visudo -cf /etc/sudoers.d/lakehouse >/dev/null && echo "sudoers: OK"

# Giai đoạn phát triển: nhóm lh-infra có sudo đầy đủ, không mật khẩu (user chỉ đăng nhập bằng key).
# Thu lại khi vận hành: rm /etc/sudoers.d/lakehouse-team
echo '%lh-infra ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/lakehouse-team
chmod 440 /etc/sudoers.d/lakehouse-team
visudo -cf /etc/sudoers.d/lakehouse-team >/dev/null && echo "sudoers lh-infra (root không mật khẩu): OK"
git config --global --add safe.directory /opt/lakehouse 2>/dev/null || true

# Gợi ý cho Elasticsearch/Kafka (hỏi trước khi bật): vm.swappiness=10
echo
echo "Xong. Thành viên đăng nhập lại để nhận nhóm mới, rồi dùng: sudo lh status"
echo "Bước tiếp (người làm hạ tầng): git clone <repo> /opt/lakehouse && cd /opt/lakehouse && make up"
