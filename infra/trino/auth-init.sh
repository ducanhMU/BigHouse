#!/bin/sh
# Sinh /auth/password.db (bcrypt) cho user Trino.
# User dịch vụ lấy mật khẩu từ .env; user cá nhân thêm trong secrets/trino-users.txt (dòng: user:mật_khẩu).
set -eu
out=/auth/password.db.new
: > "$out"
add() { htpasswd -bnBC 10 "$1" "$2" | head -1 >> "$out"; }
add admin        "$TRINO_ADMIN_PASSWORD"
add etl          "$TRINO_ETL_PASSWORD"
add superset     "$TRINO_SUPERSET_PASSWORD"
add openmetadata "$TRINO_OPENMETADATA_PASSWORD"
add monitor      "$TRINO_MONITOR_PASSWORD"
add serving_ops  "$TRINO_SERVING_OPS_PASSWORD"
add serving_user "$TRINO_SERVING_USER_PASSWORD"
add generator    "$TRINO_GENERATOR_PASSWORD"
if [ -f /secrets/trino-users.txt ]; then
  grep -v '^\s*#' /secrets/trino-users.txt | grep ':' | while IFS=: read -r u p; do add "$u" "$p"; done
fi
chmod 644 "$out" && mv "$out" /auth/password.db
echo "trino-auth-init: $(wc -l < /auth/password.db) user"
