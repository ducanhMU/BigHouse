#!/usr/bin/env bash
# Migrate DB, tạo user, pool. Idempotent.
set -euo pipefail
chown -R 50000:0 /opt/airflow/logs

/entrypoint airflow db migrate

mkuser() { # user pass role
  if /entrypoint airflow users create -u "$1" -p "$2" -r "$3" -f "$1" -l lakehouse -e "$1@lakehouse.local" >/dev/null 2>&1; then
    echo "user $1 ($3): tạo mới"
  else
    /entrypoint airflow users reset-password -u "$1" -p "$2" >/dev/null 2>&1 || true
    echo "user $1 ($3): đã có, đặt lại mật khẩu theo .env"
  fi
}
mkuser "$AIRFLOW_ADMIN_USER" "$AIRFLOW_ADMIN_PASSWORD" Admin
mkuser nifi "$AIRFLOW_NIFI_PASSWORD" Op
mkuser serving_ops "$AIRFLOW_SERVING_OPS_PASSWORD" Viewer

/entrypoint airflow pools set spark 2 "Job Spark: giới hạn số driver chạy cùng lúc" >/dev/null && echo "pool spark: 2 slot"
/entrypoint airflow pools set trino 1 "dbt/Trino: 1 lượt build một lúc (heap Trino 6G, gold full ~3,8G)" >/dev/null && echo "pool trino: 1 slot"
echo "airflow-init: xong"
