#!/usr/bin/env bash
# Đẩy thư mục landing đã chuẩn bị ($STAGE) lên bucket `landing` của object storage. Chạy lại được (chỉ chép file mới/đổi).
#   bash data_flow/sources/download/day_len_landing.sh                       # cả landing
#   bash data_flow/sources/download/day_len_landing.sh uci_retail ecb bitext # chỉ các thư mục này (vd. khi Amazon đang lấy mẫu dở)
# Mật khẩu root của storage đọc từ /opt/lakehouse/.env bên trong container, không lộ trên dòng lệnh.
set -euo pipefail
STAGE=${STAGE:-/opt/lakehouse-data/landing}
ENV_FILE=${ENV_FILE:-/opt/lakehouse/.env}
IMG=$(grep '^SILO_IMAGE=' "$ENV_FILE" | cut -d= -f2-)

for d in "$@"; do [ -d "$STAGE/$d" ] || { echo "Không có thư mục $STAGE/$d"; exit 1; }; done

docker run --rm --network lakehouse --env-file "$ENV_FILE" -v "$STAGE":/stage:ro --entrypoint sh "$IMG" -c '
  export MC_HOST_lh="http://${S3_ROOT_USER}:${S3_ROOT_PASSWORD}@object-storage:9000"
  if [ $# -eq 0 ]; then mc mirror --overwrite --quiet /stage lh/landing
  else for d in "$@"; do echo "== $d"; mc mirror --overwrite --quiet "/stage/$d" "lh/landing/$d"; done; fi
  echo "== Bucket landing:"; mc du --depth 2 lh/landing' sh "$@"
