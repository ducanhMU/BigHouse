#!/usr/bin/env bash
# Đẩy thư mục landing đã chuẩn bị ($STAGE) lên bucket `landing` của object storage. Chạy lại được (chỉ chép file mới/đổi).
#   bash data_flow/sources/download/day_len_landing.sh
# Mật khẩu root của storage đọc từ /opt/lakehouse/.env bên trong container, không lộ trên dòng lệnh.
set -euo pipefail
STAGE=${STAGE:-/opt/lakehouse-data/landing}
ENV_FILE=${ENV_FILE:-/opt/lakehouse/.env}
IMG=$(grep '^SILO_IMAGE=' "$ENV_FILE" | cut -d= -f2-)

docker run --rm --network lakehouse --env-file "$ENV_FILE" -v "$STAGE":/stage:ro --entrypoint sh "$IMG" -c '
  export MC_HOST_lh="http://${S3_ROOT_USER}:${S3_ROOT_PASSWORD}@object-storage:9000"
  mc mirror --overwrite --quiet /stage lh/landing
  echo "== Bucket landing:"; mc du --depth 2 lh/landing'
