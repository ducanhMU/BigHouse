#!/usr/bin/env bash
# Từ raw (bản gốc) chuẩn bị file cho bucket landing, đúng bố cục trong data_design/00 §1.
#   bash data_flow/sources/download/chuan_bi_landing.sh            # tất cả
#   bash data_flow/sources/download/chuan_bi_landing.sh uci ecb    # một phần: uci | ecb | bitext | amazon
# Kết quả ở $STAGE (mặc định /opt/lakehouse-data/landing); đẩy lên bucket bằng day_len_landing.sh
set -euo pipefail
RAW=${RAW:-/opt/lakehouse-data/raw}
STAGE=${STAGE:-/opt/lakehouse-data/landing}
HERE="$(cd "$(dirname "$0")" && pwd)"
WHAT=("$@"); [ ${#WHAT[@]} -eq 0 ] && WHAT=(uci ecb bitext amazon)
mkdir -p "$STAGE"
log() { printf '%s  %s\n' "$(date '+%H:%M:%S')" "$*"; }

lm_uci() {
  log "== UCI: tách CSV theo tháng (container python, cài openpyxl)"
  docker run --rm -v "$RAW":/raw:ro -v "$STAGE":/out -v "$HERE/uci_tach_thang.py":/s.py:ro \
    python:3.12-slim sh -c "pip install -q --root-user-action=ignore openpyxl && python /s.py"
}

lm_ecb() {
  log "== ECB: giải nén tỷ giá lịch sử"
  local z; z=$(ls -t "$RAW"/ecb/eurofxref-hist_*.zip | head -1)
  mkdir -p "$STAGE/ecb/fx_hist"
  python3 - "$z" "$STAGE/ecb/fx_hist" <<'PY'
import sys, zipfile
z, out = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(z) as f:
    f.extract("eurofxref-hist.csv", out)
print("ECB:", sum(1 for _ in open(f"{out}/eurofxref-hist.csv")) - 1, "ngày")
PY
}

lm_bitext() {
  log "== Bitext: chép bộ gốc"
  mkdir -p "$STAGE/bitext/corpus"
  cp -u "$RAW"/bitext/*.csv "$STAGE/bitext/corpus/"
  wc -l "$STAGE"/bitext/corpus/*.csv
}

lm_amazon() {
  log "== Amazon: lấy mẫu theo sản phẩm (vài chục phút – vài giờ)"
  RAW="$RAW" STAGE="$STAGE" python3 "$HERE/lay_mau_amazon.py" --workers "${WORKERS:-4}"
}

for w in "${WHAT[@]}"; do "lm_$w"; done
log "== Thư mục landing chuẩn bị xong"; du -sh "$STAGE"/* 2>/dev/null
