# Thông luồng bronze → silver → gold (mọi nguồn)

Thiết kế: [data_design/](../../data_flow/data_design/) 00–05. Code: `data_flow/lakehouse/spark_jobs/ecom_*.py`, `dbt/models/*`, `dags/ecom__*.py`.

## 1. Bản đồ

| DAG | Lịch | Job Spark | bronze → silver |
|---|---|---|---|
| `ecom__silver__ref` | Asset `bronze/ecb__fx_daily` | `dbt seed` + `ecom_silver__ref.py` | ECB (+ seed VND) → `ecom__fx_rates` (đủ mọi ngày, `decimal(18,12)`) |
| `ecom__p0__olist_batch` | chạy tay | `ecom_silver__olist.py` (có sẵn) | `olist__*` → customers, sellers, products, orders, items, payments, reviews, geolocation, category_map |
| `ecom__silver__uci` | Asset `bronze/uci_retail__invoices` | `ecom_silver__uci.py` | hoá đơn UK → customers, products, category_map, orders, order_items, returns |
| `ecom__silver__amazon` | Asset `bronze/amazon__*` | `ecom_silver__amazon.py` | metadata → products (`amazon:<asin>`, catalog shop), category_map; review → reviews (EXT, tăng dần) |
| `ecom__silver__shop` | `10 * * * *` (bronze shop nạp phút 05, tag `Ingest.Hourly`) | `ecom_silver__shop.py` | `shop__*` + Kafka trạng thái → customers, orders, items, payments, returns, reviews, sellers, order_status_history |
| `ecom__silver__events` | `25 * * * *` | `ecom_silver__events.py` | GA4 → events, event_items, event_receipts, sessions |
| `ecom__silver__support` | `40 * * * *` | `ecom_silver__support.py` | ticket, Bitext, manifest → support_tickets, support_kb, generator_runs/injected/ticket_labels |
| `ecom__gold__chu_de` | Asset silver bất kỳ | `dbt build` (pool `trino`, 1 slot) | gold: sales, ops, funnel, journey, cx, search, ml, dq |

Hàm dùng chung: `spark_jobs/ecom_chung.py` (đọc bronze, cờ, cách ly, MERGE, đối soát, tỷ giá, `_checkpoint`).

- **Đọc toàn bộ** mỗi lần: ECB, UCI, Amazon metadata, ticket, Bitext, manifest. Đây là các nguồn nhỏ hoặc lịch sử; mỗi file lấy lô mới nhất.
- **Đọc tăng dần** theo `_ingest_ts`: shop, GA4, review Amazon. Mốc lưu ở `silver._checkpoint` và đọc chồng 1 giờ, vì MERGE theo khoá nên đọc lại không sinh trùng. Thêm `--lam-lai` để đọc lại toàn bộ.
- Mỗi job in dòng đối soát `OK`/`LỆCH` (bronze = silver + cách ly). Có dòng `LỆCH` thì task lỗi.
- Bảng silver mới so với thiết kế:
  - `ecom__event_receipts`: (topic, partition, offset) → event_id, dùng để đếm S-DUP.
  - `ecom__generator_runs`, `ecom__generator_injected`, `ecom__generator_ticket_labels`: manifest generator.
- R-EVT-08 (purchase không có đơn) tính ở `gold.dq__reconciliation`, vì phải chờ đơn về.
- ML (M1–M6, lexicon-pt): DAG `ecom__ml__mo_hinh`, xem §7. Gold `reco__interactions` (dbt) là đầu vào của M6.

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

- `fx_rate_to_usd` là `decimal(18,12)` ở mọi bảng silver. Trước 24/12 job Olist tạo `ecom__orders`, `ecom__order_items`, `ecom__payments` với `decimal(18,8)`: tỷ giá VND (~0,0000393) chỉ còn 3–4 chữ số có nghĩa, 68 đơn VN trượt kiểm `order_value_usd_consistent`. Đã sửa: job Olist cast `decimal(18,12)`; trên server đổi kiểu cột bằng Trino (Iceberg không tăng scale tại chỗ được nên `DROP COLUMN` + `ADD COLUMN`, rồi `MERGE` lại tỷ giá as-of từ `ecom__fx_rates` theo `purchase_date_local`), sau đó 0 đơn lệch ở cả 4 loại tiền. Snapshot trước khi sửa chỉ còn tới khi bảo trì 02:00 xoá snapshot cũ hơn 7 ngày (tức khoảng 31/12/2026).
- Lần đầu chạy events với vài triệu sự kiện: DAG đặt 2 core, 3 GB/executor. `lh spark-submit` chỉ có 1 core, 1 GB nên rất chậm. Lần đầu nên chạy qua DAG.
- Đã thử trên stack cô lập (lhtest) bằng output thật của generator: live-shop 6,5 phút (372 đơn, 773 phiên bản đơn, 17 nghìn sự kiện), replay BR/UK, cùng bronze giả cho Olist/UCI/Amazon/ECB/Bitext. Kết quả:
  - Mọi job silver đối soát `OK`, `dbt build` đạt 131/131.
  - `dq__injected_vs_detected` bắt đủ các kịch bản đã về: S-BADNAME 19/19, S-BOT 9/9, S-FUTURE 17/17, S-NOID 13/13, S-ORPHAN 20/20, S-UNKPROD 20/20, S-DUP 144/144.
  - S-LATE chưa về vì gửi trễ tới 48 giờ.
- Thứ tự lần đầu quan trọng thật: 23/12 events chạy lúc 12:4x, trước khi có tỷ giá (13:07) và sản phẩm Amazon (13:05), nên 1,4 triệu sự kiện bị gắn R-ALL-08 và 3,4 triệu item bị gắn R-EVT-07. Bảng events chỉ thêm mới (PR-12), nên cờ không tự gỡ. 24/12 đã dựng lại: `DELETE` 4 bảng `ecom__events`, `ecom__event_items`, `ecom__event_receipts`, `ecom__sessions`, xoá dòng `ecom_silver__events` trong `silver._checkpoint`, rồi trigger DAG.

## 5. Hiệu năng Trino (sự cố 23/12)

23/12 Trino chết 6 lần vì hết heap (`OutOfMemoryError: Java heap space`). Lúc đó heap là 3G, dbt chạy 4 luồng, và DAG Olist với DAG gold chạy dbt cùng lúc. Thủ phạm là `cx__review_sentiment` và `ml__review_training`: mỗi model chép 4,2–4,7 triệu review kèm text. Chạy riêng một model, heap đã lên khoảng 3,1 GB; chạy song song hai model thì lên khoảng 4,9 GB. Bộ nhớ query mà Trino quản lý chỉ ghi nhận khoảng 1,5 GB, phần còn lại là bộ đệm ghi Parquet nằm ngoài giới hạn.

Đã sửa:

| Việc | Giá trị |
|---|---|
| Heap / container | `-Xmx6G`, `mem_limit: 8g` (`infra/trino`) |
| Bộ nhớ 1 query | `query.max-memory(-per-node)=2GB` |
| Luồng dbt (prod) | 4 → 2 |
| Pool Airflow `trino` | 1 slot cho mọi task dbt (gold, Olist, seed): không bao giờ có 2 lượt dbt cùng lúc |
| 2 model review | `incremental` merge theo `review_key`, lọc `_silver_ts` mới: lượt hằng giờ MERGE vài dòng trong 4–7 s thay vì CTAS 40–60 s |

Đo 24/12 (đã sửa): toàn bộ gold 29 model với 2 luồng có heap đỉnh 3,75/6 GB; 8 dashboard (71 chart, `force`) có heap đỉnh 3,3 GB.

Dựng lại toàn bộ 2 model review (chạy riêng, đừng để chung lượt với gold đang chạy):

```bash
docker compose exec -T airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && /opt/dbt-venv/bin/dbt run -s cx__review_sentiment ml__review_training --full-refresh'
```

Job ML (M1) điền `sentiment_*` vào `ecom__reviews` thì phải ghi lại `_silver_ts`, nếu không gold incremental sẽ không thấy thay đổi.

Khi silver đổi hàng loạt (lần đầu chấm ML, hoặc sau mỗi lần huấn luyện lại vì M1 chấm lại mọi review khi đổi version), MERGE incremental vượt `query.max-memory` 2 GB (`EXCEEDED_LOCAL_MEMORY_LIMIT`, HashBuilder ~1,6 GB). Trino **không chết** — chỉ query đó bị huỷ. Task `dbt_nang` tự bắt lỗi này và chạy lại 2 model bằng `--full-refresh` (CTAS) rồi build tiếp, không cần làm tay.

Theo dõi: Grafana/Prometheus có `JMX_java_lang_TYPE_Memory_ATTRIBUTE_HeapMemoryUsage_used` (job `trino`). Lưu ý giá trị này gồm cả rác chưa GC, nên cao hơn mức thực cần. Trino chết thì log có `Terminating due to java.lang.OutOfMemoryError`.

## 6. Dashboard Superset

8 dashboard theo `data_design/05 §11`. Script dựng lại được, chỉ sửa chart có tên trong script và không đụng dashboard P0 của Olist:

```bash
make superset-dashboards      # = infra/superset/dashboards/tao_dashboard.py + kiem_chart.py (chạy truy vấn của mọi chart)
```

| Slug | Nội dung |
|---|---|
| `tong-quan` | Doanh thu USD, số đơn, AOV, % giao trễ; doanh thu theo tháng × thị trường; top danh mục; tóm tắt thị trường |
| `ban-hang-thi-truong` | Đơn theo tuần, khách mới, top sản phẩm/người bán, % giao trễ theo tháng, đơn theo vùng |
| `pheu-tim-kiem` | Phễu 6 bước, tỷ lệ chuyển đổi theo thị trường × thiết bị, nguồn truy cập, từ khoá (cả không ra kết quả), sản phẩm xem nhiều mua ít |
| `hanh-trinh-khach` | RFM, nguồn chạm đầu, ngày từ phiên đầu tới khi mua, top khách |
| `tieng-noi-khach-hang` | Review theo tháng/cảm xúc, danh mục bị chê, giao trễ ↔ đánh giá, ticket theo intent/mức khẩn |
| `giao-hang-tra-hang` | Ngày giao TB/P90, % trễ theo vùng, trả hàng theo danh mục/lý do, trạng thái và thời gian xử lý đơn |
| `chat-luong-du-lieu` | Độ tươi bảng silver, đối soát chưa đạt, luật DQ, lỗi chèn ↔ phát hiện (generator) |
| `mo-hinh-ml` | Tập huấn luyện M1–M3, đặc trưng phiên, độ chính xác M2 trên ticket thật, các lần huấn luyện, M5 đặc trưng quan trọng + tỷ lệ mua thật theo nhóm điểm, M6 sản phẩm được gợi ý nhiều nhất + sản phẩm tương tự |

Bộ lọc gốc "Thị trường" và "Thời gian" áp lên mọi chart có cột cùng tên. Cache chart là 1 giờ. Ba dataset ảo (`v_funnel_buoc`, `v_review_thang`, `v_ml_tap_huan_luyen`) và `v_dq_kich_ban_moi_nhat` được khai trong script.

Đặc điểm dữ liệu khi đọc biểu đồ: UK nằm trong 2009–2011, BR trong 2016–2018, còn VN/US là dữ liệu sống từ 23/12/2026. Biểu đồ theo thời gian vì vậy có ba cụm rời nhau; chọn một thị trường để xem gọn. Intent ticket hiện là `unclassified` và `sentiment_*` để trống cho tới khi có job ML M1/M2.

## 7. Spark ML (`ecom__ml__mo_hinh`, `spark_jobs/ecom_ml.py`)

Chạy hằng ngày 04:50 UTC. Huấn luyện khi chưa có bản active, hoặc bản active quá tuổi: M1–M4 học trên dữ liệu tĩnh (Amazon, Bitext) nên không tự học lại; M5 7 ngày; M6 mỗi lượt. Trigger tay với conf `{"huan_luyen": true}` thì học lại tất cả. Muốn học lại riêng một mô hình: `UPDATE iceberg.gold.ml__model_runs SET is_active = false WHERE model_name = '<tên>' AND is_active` rồi trigger thường.

Chấm review: chỉ review **chưa có điểm M1** (mọi phiên bản). Học lại M1 không tự chấm lại 4,6 triệu review cũ; muốn chấm lại thì conf `{"cham_lai": true}` (Spark > 1 giờ, gold `dbt_nang` sẽ tự full-refresh, §5). Mọi lần chấm ghi lại `_silver_ts` để gold incremental thấy thay đổi.

| Mô hình | Huấn luyện | Áp vào | Kết quả 24/12 |
|---|---|---|---|
| M1 `m1-lr` | 198k review Amazon cân bằng 3 lớp (tối đa 60k/lớp từ split train), 1-gram + 2-gram hashing 2×2¹⁸, IDF, LR | `ecom__reviews` (en), `ecom__support_tickets.sentiment_*` | F1 macro 0,766, accuracy 0,725 (tập test tự nhiên) |
| M2 `m2-lr` | Bitext 22k, 27 intent | `ecom__support_tickets.intent_*` | 0,99 trên Bitext; **93,9 %** trên ticket sinh so với nhãn manifest (476/507) |
| M3 `m3-lr` | 112k tiêu đề Amazon → 15 danh mục | **không áp** (`--ap-m3` mặc định tắt) | 0,768 trên Amazon. Kiểm tay 25 mẫu UCI phần lớn sai (lệch miền: Amazon nhiều sách, UCI là mô tả hàng sỉ viết hoa) |
| M4 `m4-lda` | 15k review 1–2 sao × 10 danh mục, LDA k=5 | `gold.cx__complaint_topics` | top 10 từ mỗi chủ đề, số review, ví dụ |
| `lexicon-pt-v1` | luật, từ điển trong `ecom_ml.py` | `ecom__reviews` (pt, Olist) | 99.224 review; review không có từ nào trong từ điển thì nhãn NULL |
| M5 `m5-gbt` | `gold.ml__session_features` 80 % (giảm mẫu phiên không mua 1:4), GBT 40 cây sâu 5 | `gold.ml__session_purchase_scores` (phiên 3 ngày gần nhất), `gold.ml__m5_feature_importance` | AUC 0,976, AUC-PR 0,58 (tỷ lệ mua gốc 2,1 %) trên 20 % giữ lại. Tỷ lệ mua thật tăng đều theo nhóm điểm (0,1 % → 50–99 %). Điểm là để **xếp hạng**: vì giảm mẫu nên xác suất cao hơn thực tế |
| M6 `m6-als` | `gold.reco__interactions` (xem 1, giỏ 3, mua 5, review ≥ 4 sao +2; trọng số `log1p`), khách ≥ 2 sản phẩm, ALS implicit rank 32 | `gold.reco__user_top_n` (top 10 chưa mua), `gold.reco__item_similar` (cosine vector ALS, 2.000 sản phẩm nhiều tương tác nhất) | precision@10 0,078 so với 0,025 của gợi ý "bán chạy nhất" (16,5k khách, giấu 20 % sản phẩm của khách ≥ 5 sản phẩm) |

Mô hình lưu ở `s3a://warehouse/models/<tên>/<phiên bản>/`; mỗi lần huấn luyện ghi một dòng vào `gold.ml__model_runs` (`metrics` là map, `is_active`).

M5 bản đầu (24/12) dùng cả `n_events`, `n_page_views`, `duration_s`, `is_logged_in` và cho AUC 0,999: đó là rò rỉ nhãn, vì các cột này đếm cả checkout/thanh toán/purchase của chính phiên và mua thì bắt buộc đăng nhập. Bản hiện tại chỉ dùng tín hiệu có trước lúc mua (giờ, thứ, tìm kiếm, xem, thêm giỏ, khách quay lại, thị trường, thiết bị, nguồn).

UCI: thay vì M3, đã bổ sung luật từ khoá trong `ecom_silver__uci.py` (nhóm luật mới đặt sau nhóm cũ, không đổi sản phẩm đã gán): `unknown` giảm từ 1.441 xuống 784 / 5.070 sản phẩm; soát 25 mẫu đều hợp lý. Phần còn lại phần lớn là mô tả mơ hồ (bộ quà, màu sắc, hàng hiệu riêng).

Những điều đã gặp khi chạy trên cụm (Python ở executor là 3.10, ở driver là 3.12):
- `spark.createDataFrame(list)` và `PipelineModel.load` của PySpark đều chạy RDD Python trên executor nên lỗi `PYTHON_VERSION_MISMATCH`. Đã dựng DataFrame nhỏ bằng `F.lit`/`explode` và nạp mô hình bằng JVM (`PipelineModel._from_java(spark._jvm....load)`).
- `StringIndexerModel` đòi cột nhãn khi `transform`, nên lúc chấm phải bỏ stage này ra.
- MERGE copy-on-write của Iceberg không nhận nguồn có UDF mô hình (không tất định) hay `current_timestamp()`. Đã ghi kết quả chấm ra bảng tạm `_tam_ml__<bảng>` rồi mới MERGE, và dùng hằng thời điểm.
