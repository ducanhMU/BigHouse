#!/bin/sh
# Tạo bucket, user, policy trên object storage. Idempotent.
set -eu
mc alias set s3 "$S3_ENDPOINT" "$S3_ROOT_USER" "$S3_ROOT_PASSWORD" >/dev/null

for b in warehouse landing spark-events backup; do
  mc mb --ignore-existing "s3/$b"
done

# "Thư mục" cho Spark event log (S3A không dùng được gốc bucket)
echo "Spark event log" | mc pipe s3/spark-events/logs/README.txt >/dev/null

# user|secret|policy
for row in "lakekeeper|$S3_LAKEKEEPER_SECRET|lakekeeper-rw" \
           "spark|$S3_SPARK_SECRET|spark-rw" \
           "backup|$S3_BACKUP_SECRET|backup-rw" \
           "nifi|$S3_NIFI_SECRET|landing-ro" \
           "openmetadata|$S3_OPENMETADATA_SECRET|dbt-artifacts-ro" \
           "generator|$S3_GENERATOR_SECRET|generator-rw"; do
  user=$(echo "$row" | cut -d'|' -f1); secret=$(echo "$row" | cut -d'|' -f2); pol=$(echo "$row" | cut -d'|' -f3)
  mc admin policy create s3 "$pol" "/policies/$pol.json" >/dev/null
  mc admin user add s3 "$user" "$secret" >/dev/null
  mc admin policy attach s3 "$pol" --user "$user" >/dev/null 2>&1 || true   # đã gắn thì bỏ qua
  echo "user $user -> $pol"
done
echo "object-storage-init: xong"
