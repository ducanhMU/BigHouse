#!/usr/bin/env bash
# Terminal web (ttyd) cho nhóm, chỉ mở trong tailnet qua `tailscale serve` trên máy host.
#
#   trình duyệt (trong tailnet) ──https──► máy host: tailscale serve :10000 ──http──► VM <IP>:7681 (ttyd)
#
# - ttyd nghe trên card mạng nội bộ của VM (mặc định enp1s0), KHÔNG nghe 0.0.0.0.
# - Đăng nhập basic auth bằng một tài khoản chung; mật khẩu sinh ngẫu nhiên, lưu ở
#   /etc/lakehouse/ttyd.env (root, 600). Đọc: sudo cat /etc/lakehouse/ttyd.env
# - Vào thẳng shell root ở /opt/lakehouse (giai đoạn dev: cả nhóm vốn đã sudo không mật khẩu).
#
# Chạy (root):  bash infra/scripts/server/cai-ttyd.sh [card_mang]
# Đổi mật khẩu: xoá /etc/lakehouse/ttyd.env rồi chạy lại script.
# Gỡ:           systemctl disable --now lakehouse-ttyd
set -euo pipefail

IFACE="${1:-enp1s0}"
PORT=7681
ENVF=/etc/lakehouse/ttyd.env
UNIT=/etc/systemd/system/lakehouse-ttyd.service

[ "$(id -u)" = 0 ] || { echo "Cần chạy bằng root (sudo -s)"; exit 1; }
ip -4 addr show "$IFACE" >/dev/null 2>&1 || { echo "Không có card mạng $IFACE"; exit 1; }

command -v ttyd >/dev/null || { apt-get update -qq && apt-get install -y -qq ttyd; }

install -d -m 700 /etc/lakehouse
if [ ! -s "$ENVF" ]; then
  umask 077
  printf 'TTYD_CREDENTIAL=lakehouse:%s\n' "$(openssl rand -base64 18 | tr -d '/+=')" > "$ENVF"
  echo "Đã sinh mật khẩu mới vào $ENVF"
fi
chmod 600 "$ENVF"

cat > "$UNIT" <<EOF
[Unit]
Description=ttyd - terminal web cho nhom lakehouse (chi tailnet, qua tailscale serve tren may host)
After=network-online.target
Wants=network-online.target

[Service]
EnvironmentFile=$ENVF
WorkingDirectory=/opt/lakehouse
ExecStart=/usr/bin/ttyd --interface $IFACE --port $PORT --writable --credential \${TTYD_CREDENTIAL} \\
  --client-option titleFixed=lakehouse --client-option fontSize=14 \\
  /bin/bash -l -c 'cd /opt/lakehouse && exec bash -l'
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now lakehouse-ttyd
systemctl restart lakehouse-ttyd
sleep 2

IP=$(ip -4 -o addr show "$IFACE" | awk '{print $4}' | cut -d/ -f1)
code=$(curl -s -o /dev/null -w '%{http_code}' "http://$IP:$PORT/" || true)
echo "ttyd: $(systemctl is-active lakehouse-ttyd), http://$IP:$PORT/ trả $code (401 = đúng, đang đòi đăng nhập)"
echo
echo "Người giữ máy host chạy (một lần, chỉ trong tailnet):"
echo "  sudo tailscale serve --bg --https=10000 http://$IP:$PORT"
