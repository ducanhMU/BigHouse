# Thông luồng bronze → silver → gold (mọi nguồn)

Thiết kế: [data_design/](../../data_flow/data_design/) 00–05. Code: `data_flow/lakehouse/spark_jobs/ecom_*.py`, `dbt/models/*`, `dags/ecom__*.py`.

## 1. Bản đồ

| DAG | Lịch | Job Spark | bronze → silver |
|---|---|---|---|
| `ecom__silver__ref` | Asset `bronze/ecb__fx_daily` | `dbt seed` + `ecom_silver__ref.py` | ECB (+ seed VND) → `ecom__fx_rates` (đủ mọi ngày, `decimal(18,12)`) |
| `ecom__p0__olist_batch` | chạy tay | `ecom_silver__olist.py` (có sẵn) | `olist__*` → customers, sellers, products, orders, items, payments, reviews, geolocation, category_map |
| `ecom__silver__uci` | Asset `bronze/uci_retail__invoices` | `ecom_silver__uci.py` | hoá đơn UK → customers, products, category_map, orders, order_items, returns |
| `ecom__silver__amazon` | Asset `bronze/amazon__*` | `ecom_silver__amazon.py` | metadata → products (`amazon:<asin>`, catalog shop), category_map; review → reviews (EXT, tăng dần) |
| `ecom__silver__shop` | `10 * * * *` | `ecom_silver__shop.py` | `shop__*` + Kafka trạng thái → customers, orders, items, payments, returns, reviews, sellers, order_status_history |
| `ecom__silver__events` | `25 * * * *` | `ecom_silver__events.py` | GA4 → events, event_items, event_receipts, sessions |
| `ecom__silver__support` | `40 * * * *` | `ecom_silver__support.py` | ticket, Bitext, manifest → support_tickets, support_kb, generator_runs/injected/ticket_labels |
| `ecom__gold__chu_de` | Asset silver bất kỳ | `dbt build` | gold: sales, ops, funnel, journey, cx, search, ml, dq |

Hàm dùng chung: `spark_jobs/ecom_chung.py` (đọc bronze, cờ, cách ly, MERGE, đối soát, tỷ giá, `_checkpoint`).

- **Đọc toàn bộ** mỗi lần: ECB, UCI, Amazon metadata, ticket, Bitext, manifest. Đây là các nguồn nhỏ hoặc lịch sử; mỗi file lấy lô mới nhất.
- **Đọc tăng dần** theo `_ingest_ts`: shop, GA4, review Amazon. Mốc lưu ở `silver._checkpoint` và đọc chồng 1 giờ, vì MERGE theo khoá nên đọc lại không sinh trùng. Thêm `--lam-lai` để đọc lại toàn bộ.
- Mỗi job in dòng đối soát `OK`/`LỆCH` (bronze = silver + cách ly). Có dòng `LỆCH` thì task lỗi.
- Bảng silver mới so với thiết kế:
  - `ecom__event_receipts`: (topic, partition, offset) → event_id, dùng để đếm S-DUP.
  - `ecom__generator_runs`, `ecom__generator_injected`, `ecom__generator_ticket_labels`: manifest generator.
- R-EVT-08 (purchase không có đơn) tính ở `gold.dq__reconciliation`, vì phải chờ đơn về.
- Chưa có: reco__*, cx__complaint_topics, ml__model_runs, và cột `sentiment_*`/`intent_*` (để NULL). Các phần này cần job Spark ML (M1–M6), làm ở bước sau.

## 2. Lần đầu trên server (root, `/opt/lakehouse`)

Thứ tự này quan trọng: tỷ giá và catalog Amazon phải có trước đơn shop và sự kiện.

```bash
cd /opt/lakehouse && git pull --ff-only
AF="docker compose exec -T airflow-apiserver airflow"
for d in ecom__silver__ref ecom__silver__amazon ecom__silver__uci ecom__silver__shop \
         ecom__silver__events ecom__silver__support ecom__gold__chu_de; do $AF dags unpause $d </dev/null; done
$AF dags trigger ecom__silver__ref </dev/null       # chờ xong (UI Airflow) rồi mới chạy dòng dưới
$AF dags trigger ecom__silver__amazon </dev/null    # ~5 triệu review lần đầu: lâu
$AF dags trigger ecom__silver__uci </dev/null
$AF dags trigger ecom__p0__olist_batch </dev/null   # chạy lại để Olist có USD (trước đây thiếu tỷ giá -> R-ALL-08)
```

Từ lúc này, shop, events và support tự chạy hằng giờ, còn gold tự chạy mỗi khi có silver mới. Muốn có kết quả ngay thì trigger tay `ecom__silver__shop`, rồi `ecom__silver__events`, rồi `ecom__silver__support`.

Kiểm tra (Trino, user `admin`):

```sql
SELECT market, source_system, count(*), count_if(fx_rate_to_usd IS NULL) FROM iceberg.silver.ecom__orders GROUP BY 1, 2;
SELECT * FROM iceberg.gold.dq__injected_vs_detected ORDER BY run_date DESC, scenario;
SELECT * FROM iceberg.gold.dq__freshness;
```

## 3. Chạy thử từ clone riêng (ghi `dev_<tên>`)

```bash
J=~/lakehouse/data_flow/lakehouse/spark_jobs
sudo lh dbt seed
for j in ref amazon uci shop events support; do sudo lh spark-submit $J/ecom_silver__$j.py; done
sudo lh dbt build --exclude smoke
```

Job đọc silver theo thứ tự `dev_<tên>` rồi mới đến `silver`, nên không cần chạy lại Olist trong dev.

## 4. Lưu ý

- `ecom__orders` và các bảng giao dịch khác do job Olist tạo trước trên server mang `fx_rate_to_usd decimal(18,8)`, nên tỷ giá VND chỉ còn 4 chữ số có nghĩa (sai khoảng 0,01 %). Muốn đúng `decimal(18,12)` thì job Olist cast `decimal(18,12)` và tạo lại bảng.
- Lần đầu chạy events với vài triệu sự kiện: DAG đặt 2 core, 3 GB/executor. `lh spark-submit` chỉ có 1 core, 1 GB nên rất chậm. Lần đầu nên chạy qua DAG.
- Đã thử trên stack cô lập (lhtest) bằng output thật của generator: live-shop 6,5 phút (372 đơn, 773 phiên bản đơn, 17 nghìn sự kiện), replay BR/UK, cùng bronze giả cho Olist/UCI/Amazon/ECB/Bitext. Kết quả:
  - Mọi job silver đối soát `OK`, `dbt build` đạt 131/131.
  - `dq__injected_vs_detected` bắt đủ các kịch bản đã về: S-BADNAME 19/19, S-BOT 9/9, S-FUTURE 17/17, S-NOID 13/13, S-ORPHAN 20/20, S-UNKPROD 20/20, S-DUP 144/144.
  - S-LATE chưa về vì gửi trễ tới 48 giờ.
