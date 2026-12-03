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
mkdir -p secrets && chmod 711 secrets   # 711: container đọc được file được cấp, không liệt kê được thư mục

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
    __GEN_STRONG__) val="$(rand)Aa1!" ;;                       # cho hệ thống đòi chữ hoa + ký tự đặc biệt
  esac
  printf '%s=%s\n' "$key" "$val" >> "$ENV"
  added=$((added+1))
done < "$EXAMPLE"

# Trên server (thư mục thuộc nhóm lh-infra): nhóm đọc được để chạy `docker compose` trong /opt/lakehouse.
# Có quyền docker là đọc được mọi bí mật qua container, nên giấu .env với nhóm này không có ý nghĩa.
if [ "$(stat -c %G . 2>/dev/null)" = "lh-infra" ]; then chmod 640 "$ENV"; else chmod 600 "$ENV"; fi

# File mật khẩu cho dịch vụ đọc từ file (không qua biến môi trường)
val() { grep "^$1=" "$ENV" | head -1 | cut -d= -f2-; }
printf '%s' "$(val TRINO_MONITOR_PASSWORD)" > secrets/trino_monitor_password
[ -f secrets/trino-users.txt ] || printf '# user:mật_khẩu — user Trino cá nhân (tạo bằng infra/scripts/tao-tai-khoan.sh)\n' > secrets/trino-users.txt
# Cặp khoá RSA ký JWT của OpenMetadata (không dùng khoá mặc định có trong image)
if [ ! -f secrets/om_private_key.der ]; then
  openssl genrsa -out secrets/om_key.pem 2048 2>/dev/null
  openssl pkcs8 -topk8 -inform PEM -outform DER -in secrets/om_key.pem -out secrets/om_private_key.der -nocrypt
  openssl rsa -in secrets/om_key.pem -pubout -outform DER -out secrets/om_public_key.der 2>/dev/null
  rm -f secrets/om_key.pem
  echo "Đã sinh cặp khoá RSA cho OpenMetadata (secrets/om_*.der)"
fi
chmod 600 secrets/*; chmod 644 secrets/trino_monitor_password   # khoá OM: job openmetadata-keys-init chép sang volume cho uid 65532
echo "Đã thêm $added biến vào $ENV (biến cũ giữ nguyên)."
echo "NHỚ: sao lưu .env và secrets/ ra ngoài server — mất khoá mã hoá là mất dữ liệu catalog."
