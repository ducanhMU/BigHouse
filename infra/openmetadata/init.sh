#!/bin/sh
# Khởi tạo OpenMetadata (idempotent):
#  1. Đổi mật khẩu admin mặc định ("admin") sang OM_ADMIN_PASSWORD
#  2. Classification `Ingest` (tag lịch nạp) + custom property trên bảng điều khiển luồng NiFi (QĐ-003)
set -eu
OM=http://openmetadata:8585/api/v1
ADMIN_EMAIL=admin@open-metadata.org

login() { # login <mật khẩu> -> in access token (rỗng nếu sai)
  b64=$(printf '%s' "$1" | base64 | tr -d '\n')
  curl -s -X POST "$OM/users/login" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$ADMIN_EMAIL\",\"password\":\"$b64\"}" \
    | sed -n 's/.*"accessToken":"\([^"]*\)".*/\1/p'
}

TOKEN=$(login "$OM_ADMIN_PASSWORD")
if [ -z "$TOKEN" ]; then
  TOKEN=$(login admin)
  [ -n "$TOKEN" ] || { echo "LỖI: không đăng nhập được admin bằng cả mật khẩu .env lẫn mặc định"; exit 1; }
  code=$(curl -s -o /tmp/r -w '%{http_code}' -X PUT "$OM/users/changePassword" \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"username\":\"admin\",\"oldPassword\":\"admin\",\"newPassword\":\"$OM_ADMIN_PASSWORD\",\"confirmPassword\":\"$OM_ADMIN_PASSWORD\",\"requestType\":\"SELF\"}")
  case "$code" in 2*) echo "admin: đã đổi mật khẩu mặc định" ;; *) echo "LỖI đổi mật khẩu admin: HTTP $code $(cat /tmp/r)"; exit 1 ;; esac
  TOKEN=$(login "$OM_ADMIN_PASSWORD")
else
  echo "admin: mật khẩu đã theo .env"
fi
H="Authorization: Bearer $TOKEN"

call() { # call <method> <path> <json> <mô tả>
  code=$(curl -s -o /tmp/r -w '%{http_code}' -X "$1" "$OM$2" -H "$H" -H 'Content-Type: application/json' -d "$3")
  case "$code" in
    2*) echo "OK   $4" ;;
    *) if grep -qiE 'already exists|duplicate' /tmp/r; then echo "CÓ   $4"; else echo "LỖI $4: HTTP $code $(cat /tmp/r)"; exit 1; fi ;;
  esac
}

call PUT /classifications '{"name":"Ingest","description":"Lịch nạp dữ liệu nguồn → bronze. Gắn tag lên bảng nguồn để NiFi tự nạp (QĐ-003)."}' "classification Ingest"
call PUT /tags '{"classification":"Ingest","name":"Daily","description":"Nạp hằng ngày 03:30 UTC (10:30 giờ VN)"}' "tag Ingest.Daily"
call PUT /tags '{"classification":"Ingest","name":"Hourly","description":"Nạp mỗi giờ"}' "tag Ingest.Hourly"

type_id() { curl -s -H "$H" "$OM/metadata/types/name/$1" | sed -n 's/^{"id":"\([^"]*\)".*/\1/p'; }
TABLE_ID=$(type_id table)
STRING_ID=$(type_id string)
[ -n "$TABLE_ID" ] && [ -n "$STRING_ID" ] || { echo "LỖI: không lấy được id type table/string"; exit 1; }

prop() { # prop <tên> <mô tả>
  call PUT "/metadata/types/$TABLE_ID" \
    "{\"name\":\"$1\",\"description\":\"$2\",\"propertyType\":{\"id\":\"$STRING_ID\",\"type\":\"type\"}}" "custom property table.$1"
}
prop nifi_connection  "Khoá DBCP trong NiFi (DBCPConnectionPoolLookup) để đọc bảng nguồn"
prop ingest_mode      "FULL | INCREMENTAL"
prop increment_column "Cột mốc tăng dần khi INCREMENTAL"
prop fetch_filter     "Điều kiện WHERE thêm khi lấy dữ liệu (cấm ; và comment)"
prop target_table     "Ghi đè tên bảng bronze mặc định <service>__<bảng> (chỉ ghi tên bảng, không kèm bronze.)"
echo "openmetadata-init: xong"
