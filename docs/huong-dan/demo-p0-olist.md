# Demo P0 — luồng batch Olist, 2 bảng (orders, order_items)

Nguồn → bronze → silver → gold → dashboard, đúng tên bảng và quy ước trong [data_design](../../data_flow/data_design/README.md). Chạy toàn bộ khoảng 15–20 phút.

```
src-olist-db ──NiFi──► bronze.olist__orders          ──Spark──► silver.ecom__orders       ──dbt──► gold.sales__orders_wide ──► Superset
 (olist.*)              bronze.olist__order_items              silver.ecom__order_items           gold.sales__daily
                                                               silver.ecom__rejected
```

| Bước | Thành phần | File |
|---|---|---|
| Nguồn → bronze | NiFi (dựng bằng script) | `data_flow/ingestion/nifi_flows/olist_bronze_demo.py` |
| bronze → silver | Spark | `data_flow/lakehouse/spark_jobs/ecom_silver__olist_orders.py` |
| silver → gold | dbt trên Trino | `data_flow/lakehouse/dbt/models/sales/` |
| Điều phối silver + gold | Airflow DAG `ecom__p0__olist_batch` | `data_flow/lakehouse/dags/ecom__p0__olist_batch.py` |

## 0. Chuẩn bị (một lần)

Trên server, root:

```bash
sudo -s
cd /opt/lakehouse && git pull
make env                      # sinh PG_NIFI_SRC_PASSWORD (user chỉ đọc của NiFi vào DB nguồn)
```

## 1. Nguồn → bronze (NiFi)

```bash
python3 data_flow/ingestion/nifi_flows/olist_bronze_demo.py
```

Script tự làm:
1. Tạo user PostgreSQL `nifi_src` **chỉ đọc** schema `olist`.
2. Tạo bảng `iceberg.bronze.olist__orders`, `olist__order_items` (cột nguồn dạng chuỗi nguyên văn + `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`).
3. Dựng process group **`bronze__olist_demo`** trong NiFi: mỗi bảng một chuỗi `GenerateFlowFile → ExecuteSQLRecord → PutIcebergRecord`, nhánh lỗi dồn vào hàng đợi "LỖI …" (không bỏ dữ liệu).
4. Kích hoạt một lần nạp, chờ đến khi số dòng lô mới ở bronze = số dòng nguồn, in kết quả.

Kỳ vọng: `olist.orders: nguồn 99441 dòng → bronze.olist__orders lô mới nhất 99441`, tương tự `order_items` (112650).

Nạp thêm một lô (để demo bronze append, silver khử trùng): `python3 … --chi-chay`. Dựng lại từ đầu: `--tao-lai`.

## 2. bronze → silver → gold (Airflow)

```bash
cd /opt/lakehouse
docker compose exec -T airflow-apiserver airflow dags unpause ecom__p0__olist_batch
docker compose exec -T airflow-apiserver airflow dags trigger ecom__p0__olist_batch
```

DAG mới cần khoảng 1 phút để Airflow nhận. Theo dõi trên UI Airflow (http://localhost:8081): `spark_silver` (2–4 phút) → `dbt_gold` → `check_gold` đều xanh. Log của `spark_silver` in bảng đối soát: số đơn bronze = silver + rejected, số dòng dính từng rule.

Kiểm nhanh bằng Trino:

```bash
docker compose exec -T trino trino --server https://localhost:8443 --insecure --user admin --password \
  --execute "SELECT * FROM iceberg.gold.sales__daily ORDER BY sale_date DESC LIMIT 5"
```

(nhập mật khẩu `TRINO_ADMIN_PASSWORD` khi được hỏi)

## 3. Dashboard (Superset, http://localhost:8088)

1. **Datasets → + Dataset**: database *Lakehouse (Trino)*, schema `gold`, bảng `sales__daily` → *Create dataset and create chart*.
2. Chart **Line Chart**: X = `sale_date` (time grain: Week), Metric = `SUM(order_value_local)`, thêm metric `SUM(n_orders)` → Save vào dashboard mới **"Bán hàng — Brazil (P0)"**.
3. Thêm chart **Big Number** trên `sales__orders_wide`: `COUNT(*)` với filter `is_valid_sale = true`; và **Bar Chart** `status` × `COUNT(*)`.
4. (Tuỳ chọn) dataset `silver.ecom__rejected` (schema `silver`): bảng các dòng bị chặn kèm mã rule — minh hoạ chất lượng dữ liệu.

## 4. Gợi ý trình bày

| Nói gì | Chỉ vào đâu |
|---|---|
| Nguồn là DB nghiệp vụ, lakehouse chỉ **đọc** (user `nifi_src`) | NiFi: controller service *src-olist-db (nifi_src, chỉ đọc)* |
| Bronze giữ **nguyên văn** nguồn + cột kỹ thuật để truy vết; mỗi lần nạp là một lô (`_batch_id`) | Trino: `SELECT _batch_id, count(*) FROM iceberg.bronze.olist__orders GROUP BY 1` |
| Silver: ép kiểu, đổi giờ Brazil → UTC, trạng thái chung cho 4 thị trường, khử trùng (PR-01/PR-03), rule chất lượng P1/P2/P3 | Log `spark_silver`; `SELECT dq_flags, count(*) FROM iceberg.silver.ecom__orders GROUP BY 1` |
| "Không dòng nào biến mất": bronze = silver + rejected | Log `spark_silver` (bảng đối soát) |
| Gold theo chủ đề (`sales__*`), có test dbt; dashboard đọc gold | Airflow `dbt_gold`, Superset |
| Lặp lại được, có điều phối và giám sát | Airflow (Asset bronze → silver → gold), Grafana dashboard Job |
| Bước tiếp: điều khiển bằng OpenMetadata, INCREMENTAL, thêm 3 thị trường, streaming, text | data_design README §6 |

## Khi lỗi

| Hiện tượng | Xem / làm |
|---|---|
| Script NiFi báo "CÓ LỖI trong luồng" | In sẵn bulletin; mở NiFi UI → process group `bronze__olist_demo` → chuột phải hàng đợi trước "LỖI …" → *List queue* để xem FlowFile |
| `Không tìm thấy thuộc tính …` | Tên thuộc tính NiFi khác bản dự kiến: gửi dòng lỗi (có danh sách thuộc tính thật) để sửa script |
| `spark_silver` lỗi | Log task trên Airflow; Spark UI http://localhost:8090 |
| `dbt_gold` lỗi test | Log task chỉ rõ test nào; bảng gold cũ giữ nguyên |
