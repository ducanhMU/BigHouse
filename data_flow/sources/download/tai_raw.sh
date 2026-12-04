#!/usr/bin/env bash
# Tải dữ liệu GỐC (bản đầy đủ, giữ nguyên định dạng nén) về đĩa server — lớp "raw" bất biến.
# Chạy lại được: file đã tải xong thì bỏ qua, file đang dở thì tải tiếp.
#
#   sudo -s; cd /opt/lakehouse
#   bash data_flow/sources/download/tai_raw.sh              # tất cả (Amazon ~98 GB, chạy trong tmux)
#   bash data_flow/sources/download/tai_raw.sh olist uci    # chỉ vài nguồn: olist | uci | ecb | bitext | amazon
#
# Kết quả: $RAW/<nguồn>/...  (mặc định /opt/lakehouse-data/raw). Xem data_flow/sources/download/README.md
set -euo pipefail
RAW=${RAW:-/opt/lakehouse-data/raw}
PARALLEL=${PARALLEL:-3}                 # số file Amazon tải song song
PG=${PG_CONTAINER:-lakehouse-postgres-1}
WHAT=("$@"); [ ${#WHAT[@]} -eq 0 ] && WHAT=(olist uci ecb bitext amazon)

mkdir -p "$RAW"
chgrp lh-infra "$(dirname "$RAW")" "$RAW" 2>/dev/null || true
chmod 2775 "$(dirname "$RAW")" "$RAW" 2>/dev/null || true

log() { printf '%s  %s\n' "$(date '+%H:%M:%S')" "$*"; }

# get URL FILE — tải có tiếp tục (resume), chỉ đổi tên khi tải xong
get() {
  local url=$1 out=$2
  if [ -s "$out" ]; then log "đã có  $(basename "$out")"; return 0; fi
  mkdir -p "$(dirname "$out")"
  if curl -fsSL --retry 8 --retry-delay 15 --retry-all-errors -C - -o "$out.part" "$url"; then
    mv "$out.part" "$out"; log "xong   $(basename "$out")  $(du -h "$out" | cut -f1)"
  else
    log "LỖI   $(basename "$out") — chạy lại script để tải tiếp"; return 1
  fi
}
export -f get log

can_gb() {  # dừng nếu đĩa còn ít hơn $1 GB
  local free; free=$(df -BG --output=avail "$RAW" | tail -1 | tr -dc 0-9)
  if [ "$free" -lt "$1" ]; then log "DỪNG: $RAW chỉ còn ${free} GB, cần ≥ $1 GB"; exit 1; fi
}

tai_olist() {
  log "== Olist: dump + CSV từ src-olist-db (bản gốc nhóm đã nạp)"
  mkdir -p "$RAW/olist/csv"
  local d="$RAW/olist/src-olist-db_$(date +%F).dump"
  [ -s "$d" ] || docker exec "$PG" pg_dump -U postgres -d src-olist-db -Fc > "$d"
  for t in $(docker exec "$PG" psql -U postgres -d src-olist-db -Atc \
              "SELECT table_name FROM information_schema.tables WHERE table_schema='olist' ORDER BY 1"); do
    [ -s "$RAW/olist/csv/$t.csv.gz" ] || docker exec "$PG" psql -U postgres -d src-olist-db \
      -c "\\copy olist.$t TO STDOUT WITH CSV HEADER" | gzip > "$RAW/olist/csv/$t.csv.gz"
    log "olist.$t  $(du -h "$RAW/olist/csv/$t.csv.gz" | cut -f1)"
  done
}

tai_uci() {
  log "== UCI Online Retail II"
  get "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip" "$RAW/uci_retail/online_retail_ii.zip"
}

tai_ecb() {
  log "== ECB tỷ giá (lịch sử từ 1999)"
  get "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip" "$RAW/ecb/eurofxref-hist_$(date +%F).zip"
}

tai_bitext() {
  log "== Bitext customer support"
  get "https://huggingface.co/datasets/bitext/Bitext-customer-support-llm-chatbot-training-dataset/resolve/main/Bitext_Sample_Customer_Support_Training_Dataset_27K_responses-v11.csv" \
      "$RAW/bitext/Bitext_Sample_Customer_Support_Training_Dataset_27K_responses-v11.csv"
}

AMAZON_CATS="Home_and_Kitchen Unknown Clothing_Shoes_and_Jewelry Electronics Books Kindle_Store Tools_and_Home_Improvement
Health_and_Household Beauty_and_Personal_Care Sports_and_Outdoors Cell_Phones_and_Accessories Movies_and_TV Automotive
Pet_Supplies Patio_Lawn_and_Garden Toys_and_Games Grocery_and_Gourmet_Food Office_Products Arts_Crafts_and_Sewing
CDs_and_Vinyl Baby_Products Video_Games Industrial_and_Scientific Software Musical_Instruments Amazon_Fashion
Appliances All_Beauty Handmade_Products Health_and_Personal_Care Digital_Music Gift_Cards Magazine_Subscriptions
Subscription_Boxes"

tai_amazon() {
  log "== Amazon Reviews 2023: 34 tệp review + 34 tệp metadata (~98 GB nén)"
  can_gb 115
  local B=https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw
  for c in $AMAZON_CATS; do
    echo "$B/meta_categories/meta_$c.jsonl.gz $RAW/amazon/meta/meta_$c.jsonl.gz"
    echo "$B/review_categories/$c.jsonl.gz $RAW/amazon/reviews/$c.jsonl.gz"
  done | xargs -P "$PARALLEL" -n 2 bash -c 'get "$0" "$1"'
}

for w in "${WHAT[@]}"; do "tai_$w"; done
log "== Tổng dung lượng raw"; du -sh "$RAW"/* 2>/dev/null; df -h "$RAW" | tail -1
