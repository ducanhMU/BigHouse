#!/bin/sh
# Bootstrap Lakekeeper và tạo warehouse trỏ object storage, bật STS (vended credentials).
# Namespace bronze/silver/gold do trino-init tạo (qua SQL, dễ đọc hơn REST).
set -eu
LK=http://lakekeeper:8181
PROJECT=00000000-0000-0000-0000-000000000000

code=$(curl -s -o /tmp/b.out -w '%{http_code}' -X POST "$LK/management/v1/bootstrap" \
  -H 'Content-Type: application/json' -d '{"accept-terms-of-use": true}')
case "$code" in
  2*) echo "bootstrap: OK" ;;
  *)  echo "bootstrap: HTTP $code (đã bootstrap trước đó thì bình thường)"; cat /tmp/b.out; echo ;;
esac

if curl -sf "$LK/management/v1/warehouse?project-id=$PROJECT" | grep -q "\"name\":\"$LAKEKEEPER_WAREHOUSE\""; then
  echo "warehouse $LAKEKEEPER_WAREHOUSE: đã có"
  exit 0
fi

cat > /tmp/wh.json <<JSON
{
  "warehouse-name": "$LAKEKEEPER_WAREHOUSE",
  "project-id": "$PROJECT",
  "storage-profile": {
    "type": "s3",
    "bucket": "warehouse",
    "key-prefix": "$LAKEKEEPER_WAREHOUSE",
    "endpoint": "$S3_ENDPOINT",
    "sts-endpoint": "$S3_ENDPOINT",
    "region": "$S3_REGION",
    "path-style-access": true,
    "flavor": "s3-compat",
    "sts-enabled": true
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "access-key-id": "lakekeeper",
    "secret-access-key": "$S3_LAKEKEEPER_SECRET"
  }
}
JSON
code=$(curl -s -o /tmp/w.out -w '%{http_code}' -X POST "$LK/management/v1/warehouse" \
  -H 'Content-Type: application/json' --data @/tmp/wh.json)
cat /tmp/w.out; echo
case "$code" in 2*) echo "warehouse $LAKEKEEPER_WAREHOUSE: đã tạo" ;; *) echo "LỖI tạo warehouse: HTTP $code"; exit 1 ;; esac
