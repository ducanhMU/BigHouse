#!/usr/bin/env bash
# Tạo database + role cho từng ứng dụng. Idempotent: chạy lại chỉ cập nhật mật khẩu.
set -euo pipefail

# app|mật khẩu|connection limit|extension (cách nhau bởi dấu phẩy)
APPS=(
  "lakekeeper|${PG_LAKEKEEPER_PASSWORD}|50|"
  "airflow|${PG_AIRFLOW_PASSWORD}|100|"
  "superset|${PG_SUPERSET_PASSWORD}|30|"
  "openmetadata|${PG_OPENMETADATA_PASSWORD}|50|pgcrypto"
  "om_airflow|${PG_OM_AIRFLOW_PASSWORD}|50|"
  "nifi|${PG_NIFI_PASSWORD}|30|"
  "serving|${PG_SERVING_PASSWORD}|30|vector"
)

psql_q() { psql -v ON_ERROR_STOP=1 -qAt "$@"; }

psql_q -d postgres -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;"

for row in "${APPS[@]}"; do
  IFS='|' read -r app pass limit exts <<<"$row"
  echo "== $app"
  # Role: tạo nếu chưa có, luôn đặt lại mật khẩu theo .env
  psql_q -d postgres -v app="$app" -v pass="$pass" -v lim="$limit" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN', :'app')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L CONNECTION LIMIT %s', :'app', :'pass', :'lim') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'app', :'app')
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'app') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'app') \gexec
SQL
  # Postgres 15+: schema public thuộc pg_database_owner -> owner DB tự có quyền.
  IFS=',' read -ra extarr <<<"$exts"
  for e in "${extarr[@]}"; do
    [[ -n "$e" ]] && psql_q -d "$app" -c "CREATE EXTENSION IF NOT EXISTS \"$e\";"
  done
done

# Bảng dùng chung của ingestion (thuộc role nifi) — QĐ-003
PGPASSWORD="$PG_NIFI_PASSWORD" psql -v ON_ERROR_STOP=1 -qAt -U nifi -d nifi <<'SQL'
CREATE TABLE IF NOT EXISTS ingest_checkpoint (
  table_key        text PRIMARY KEY,           -- <nguồn>.<schema>.<bảng>
  checkpoint_value text,
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ingest_log (
  id            bigserial PRIMARY KEY,
  table_key     text NOT NULL,
  target_table  text,
  mode          text,                          -- FULL / INCREMENTAL / STREAM
  batch_id      text,
  started_at    timestamptz,
  finished_at   timestamptz,
  row_count     bigint,
  status        text NOT NULL,                 -- SUCCESS / FAILED / WARNING
  message       text
);
CREATE INDEX IF NOT EXISTS ingest_log_table_time ON ingest_log (table_key, finished_at DESC);
CREATE TABLE IF NOT EXISTS ingest_config_snapshot (
  table_key   text PRIMARY KEY,
  config      jsonb NOT NULL,                  -- tag + custom property đọc từ OpenMetadata
  captured_at timestamptz NOT NULL DEFAULT now()
);
SQL

# Role chỉ đọc DB nifi cho catalog `ops` của Trino
psql_q -d postgres -v pass="$PG_TRINO_OPS_PASSWORD" <<'SQL'
SELECT 'CREATE ROLE trino_ops LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='trino_ops') \gexec
SELECT format('ALTER ROLE trino_ops WITH LOGIN PASSWORD %L CONNECTION LIMIT 10', :'pass') \gexec
GRANT CONNECT ON DATABASE nifi TO trino_ops;
SQL
PGPASSWORD="$PG_NIFI_PASSWORD" psql -v ON_ERROR_STOP=1 -qAt -U nifi -d nifi <<'SQL'
GRANT USAGE ON SCHEMA public TO trino_ops;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO trino_ops;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO trino_ops;
SQL

echo "pg-init: xong"
