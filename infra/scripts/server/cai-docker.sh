#!/usr/bin/env bash
# Cài Docker Engine + Compose plugin từ repo chính thức của Docker (Ubuntu 24.04)
# và cấp quyền dùng docker cho các thành viên.
# Người chạy: quản trị server (cần sudo).   Cách dùng: sudo bash cai-docker.sh ducanh user2 ...
set -euo pipefail
[ "$(id -u)" -eq 0 ] || { echo "Chạy bằng sudo"; exit 1; }

apt-get update
apt-get install -y ca-certificates curl git make openssl python3-yaml
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
  > /etc/apt/sources.list.d/docker.list

# Giới hạn log container ngay từ đầu: server chỉ có 1 phân vùng /, log tràn là treo cả máy.
mkdir -p /etc/docker
if [ ! -f /etc/docker/daemon.json ]; then
  cat > /etc/docker/daemon.json <<'JSON'
{
  "log-driver": "json-file",
  "log-opts": { "max-size": "50m", "max-file": "3" }
}
JSON
fi

apt-get update
apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
systemctl enable --now docker

# Lưu ý: nhóm docker tương đương quyền root trên máy.
for u in "$@"; do usermod -aG docker "$u" && echo "Đã thêm $u vào nhóm docker (đăng nhập lại để có hiệu lực)"; done

docker version --format 'Docker {{.Server.Version}}'
docker compose version
