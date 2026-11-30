#!/usr/bin/env bash
# Sinh .env từ .env.example: thay mọi __GEN__ bằng chuỗi ngẫu nhiên.
# Chạy lại KHÔNG ghi đè giá trị đã có trong .env (chỉ thêm biến mới).
# Cách dùng: make env   (hoặc bash infra/scripts/tao-env.sh)
set -euo pipefail
cd "$(dirname "$0")/../.."

EXAMPLE=.env.example
ENV=.env
umask 077
touch "$ENV"
mkdir -p secrets && chmod 700 secrets

rand()   { openssl rand -hex 16; }                                  # 32 ký tự hex
fernet() { openssl rand -base64 32 | tr '+/' '-_'; }                 # khoá Fernet (urlsafe base64)
kafka_id() { openssl rand -base64 16 | tr '+/' '-_' | tr -d '='; }    # cluster id KRaft (22 ký tự)

added=0
while IFS= read -r line; do
  [[ "$line" =~ ^[A-Z_][A-Z0-9_]*= ]] || continue
  key="${line%%=*}"; val="${line#*=}"
  grep -q "^${key}=" "$ENV" && continue          # đã có: giữ nguyên
  case "$val" in
    __GEN__)        val="$(rand)" ;;
    __GEN_FERNET__) val="$(fernet)" ;;
    __GEN_KAFKA__)  val="$(kafka_id)" ;;
  esac
  printf '%s=%s\n' "$key" "$val" >> "$ENV"
  added=$((added+1))
done < "$EXAMPLE"

chmod 600 "$ENV"

# File mật khẩu cho dịch vụ đọc từ file (không qua biến môi trường)
val() { grep "^$1=" "$ENV" | head -1 | cut -d= -f2-; }
printf '%s' "$(val TRINO_MONITOR_PASSWORD)" > secrets/trino_monitor_password
[ -f secrets/trino-users.txt ] || printf '# user:mật_khẩu — user Trino cá nhân (tạo bằng infra/scripts/tao-tai-khoan.sh)\n' > secrets/trino-users.txt
chmod 600 secrets/*; chmod 644 secrets/trino_monitor_password
echo "Đã thêm $added biến vào $ENV (biến cũ giữ nguyên)."
echo "NHỚ: sao lưu .env và secrets/ ra ngoài server — mất khoá mã hoá là mất dữ liệu catalog."
