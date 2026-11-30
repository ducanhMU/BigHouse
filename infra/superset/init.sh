#!/usr/bin/env bash
# Migrate DB, tạo admin + user cho chatbot, đăng ký kết nối Trino. Idempotent.
set -euo pipefail
superset db upgrade
superset fab create-admin --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" \
  --firstname admin --lastname lakehouse --email admin@lakehouse.local >/dev/null 2>&1 || true
superset fab reset-password --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" >/dev/null 2>&1 || true
superset init
superset fab create-user --role Gamma --username serving_user --password "$SUPERSET_SERVING_USER_PASSWORD" \
  --firstname serving --lastname user --email serving_user@lakehouse.local >/dev/null 2>&1 || true
python /app/register_trino.py
echo "superset-init: xong"
