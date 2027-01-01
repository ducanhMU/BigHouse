# Tra cứu sự cố

> Gặp triệu chứng gì → nguyên nhân thường gặp → cách xử lý. Mọi mục ở đây là **lỗi đã gặp thật** khi dựng hệ thống (12/2026).
> Lệnh chạy trên server, root, trong `/opt/lakehouse`. Viết tắt dùng dưới đây:
> ```bash
> AF="docker compose exec -T airflow-apiserver airflow"
> # Trino CLI với user admin; mật khẩu lấy từ .env, truyền qua biến môi trường (không hiện trên dòng lệnh / ps)
> TQ() { ( set -a; . ./.env; set +a; export TRINO_PASSWORD="$TRINO_ADMIN_PASSWORD"
>          docker compose exec -T -e TRINO_PASSWORD trino trino --server https://localhost:8443 --insecure \
>            --user admin --password --execute "$1" ); }
> ```

## 0. Kiểm sức khoẻ nhanh (5 phút)

| # | Kiểm | Lệnh / nơi xem | Bình thường |
|---|---|---|---|
| 1 | Container | `docker compose ps` | mọi service `running`/`healthy` |
| 2 | Generator | `docker ps --filter name=src-generator` | đang chạy (nếu muốn dữ liệu sống) |
| 3 | Lượt gold gần nhất | `$AF dags list-runs ecom__gold__chu_de -o plain \| head -3` | `success` |
| 4 | Độ tươi | Dashboard 7, hoặc `TQ "select * from iceberg.gold.dq__freshness"` | mọi `is_fresh = true` |
| 5 | Lần nạp lỗi | `TQ "select * from ops.public.ingest_log where status <> 'SUCCESS' order by finished_at desc limit 10"` | rỗng |
| 6 | Heap Trino | Grafana, metric `JMX_java_lang_TYPE_Memory_ATTRIBUTE_HeapMemoryUsage_used` | dưới 5 GB lúc chạy gold |
| 7 | Đĩa | Grafana → Hệ thống → "Đĩa đã dùng" | dưới 80 % |

## 1. Trino

### Trino chết, restart liên tục khi chạy gold
- **Dấu hiệu:** log Trino có `Terminating due to java.lang.OutOfMemoryError`; dbt báo mất kết nối; `docker stats` thấy Trino gần chạm giới hạn RAM.
- **Nguyên nhân (23/12):** hết **heap JVM**, không phải container hết RAM. Hai model review 4,6 triệu dòng chạy song song cần 4,9 GB trên heap 4 GB.
- **Đã sửa:** heap 8 GB (`infra/trino/etc/jvm.config`, từ 01/01/2027; trước là 6 GB), container 10 GB, 3 GB/query, dbt 2 luồng, model nặng (tag `nang`) chạy 1 luồng trước, pool Airflow `trino` 1 slot.
- **Nếu lặp lại:** xem ai đang chạy query song song (Trino Web UI → Queries); không chạy dbt tay khi DAG gold đang chạy; đo heap bằng metric ở mục 0.

### dbt báo `EXCEEDED_LOCAL_MEMORY_LIMIT ... per-node memory limit of 3GB`
- **Nguyên nhân:** một query vượt giới hạn mỗi query (3 GB từ 01/01/2027, trước là 2 GB). Hay gặp khi MERGE incremental `cx__review_sentiment` / `ml__review_training` sau khi silver đổi hàng loạt (ML chấm lại toàn bộ review).
- **Đây là giới hạn bảo vệ:** chỉ query đó bị huỷ, Trino vẫn sống.
- **Model lớn dần theo dữ liệu (26/12–01/01/2027):** `dq__injected_vs_detected` gom cả `ecom__events` + `ecom__event_receipts` (~29 triệu dòng) theo `event_id` rồi mới join ⇒ vượt 2 GB ở **mọi** lượt gold suốt 6 ngày (304 lượt `failed`; 100/102 model khác vẫn cập nhật). Sửa: lọc bảng lớn theo tập mã bị chèn trước khi gom (semi-join), chỉ xét lượt sinh 14 ngày gần nhất ⇒ đỉnh 458 MB. **Quy tắc:** model đọc bảng sự kiện phải lọc trước rồi mới `group by`/join; không nới giới hạn để chữa.
- **"Trino chết" ban đêm:** máy ảo `friends-vm` **tắt theo lịch 16:00 UTC (23:00 VN) và bật 01:00 UTC (08:00 VN)** hằng ngày (`journalctl --list-boots`). Trong khoảng đó mọi dịch vụ đều không có, không phải Trino sập.
- **Tự xử lý:** task `dbt_nang` thấy lỗi này sẽ tự chạy lại 2 model bằng `--full-refresh`.
- **Làm tay:**
  ```bash
  docker compose exec -T airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && /opt/dbt-venv/bin/dbt run -s cx__review_sentiment ml__review_training --full-refresh --threads 1'
  ```

### Bảng lạ `*__dbt_tmp` còn sót trong `gold`
- **Nguyên nhân:** task dbt bị dừng giữa chừng (clear task, restart Airflow).
- **Xử lý:** `TQ "drop table iceberg.gold.<tên>__dbt_tmp"` rồi chạy lại DAG.

### MERGE lỗi `Timestamp precision (3) not supported`
- **Nguyên nhân:** model incremental ghi `current_timestamp` (độ chính xác 3) vào cột `timestamp(6)`.
- **Xử lý:** dùng `current_timestamp(6)` trong model.

## 2. Airflow

### File DAG mới không hiện trên giao diện
- Airflow 3 chỉ nhận DAG sau khi DAG processor đọc lại:
  ```bash
  docker compose exec -T airflow-dag-processor airflow dags reserialize
  ```
- DAG mới **tạm dừng mặc định** (`DAGS_ARE_PAUSED_AT_CREATION`): `$AF dags unpause <dag_id>`.
- Lỗi import: `$AF dags list-import-errors`.

### `check_gold` fail nhưng dbt thành công
- **Nguyên nhân:** đơn mới vào silver giữa lúc dbt chạy (silver shop chạy mỗi giờ), nên số đơn silver lệch `sales__daily`.
- **Đã sửa:** kiểm theo khoảng (đơn đến sau mốc dbt được chấp nhận). Fail thật thì lệch nằm ngoài khoảng đó: đối chiếu `dq__reconciliation`.

### Gold không tự chạy
- Gold chạy theo Asset silver. Kiểm DAG silver có chạy và có `outlets` không; DAG gold có bị pause không.
- Asset event đến khi gold đang chạy được gộp vào lượt sau, không mất.

### `airflow` không có trong PATH khi exec
- Dùng đúng container: `docker compose exec -T airflow-apiserver airflow ...` (hoặc `airflow-scheduler`).

## 3. Spark

### Job Spark đứng ở `WAITING`, không chạy
- **Nguyên nhân:** worker chỉ có 3 core; một job khác (thường là ML dùng 2 core) đang giữ core.
- **Xem:** Spark master UI (cổng 8090) → Running Applications.
- **Xử lý:** chờ; không kill job ML giữa chừng nếu đang MERGE (bảng tạm `_tam_ml__*` có thể sót, xoá bằng `drop table`).

### `PYTHON_VERSION_MISMATCH` (Python 3.12 driver vs 3.10 worker)
- **Nguyên nhân:** code tạo RDD Python: `spark.createDataFrame(list)`, UDF Python, `PipelineModel.load` của PySpark.
- **Xử lý:** chỉ dùng API DataFrame/ML chạy trên JVM. Dựng DataFrame nhỏ bằng `F.lit` + `explode` (hàm `bang_nho` trong `ecom_ml.py`); nạp mô hình bằng `PipelineModel._from_java(spark._jvm....load(uri))`.

### MERGE Iceberg lỗi `INVALID_NON_DETERMINISTIC_EXPRESSIONS`
- **Nguyên nhân:** nguồn MERGE chứa biểu thức không tất định (dự đoán mô hình, `current_timestamp()`, `rand()`).
- **Xử lý:** ghi nguồn ra bảng tạm trước rồi MERGE từ bảng tạm; thời điểm dùng hằng `TIMESTAMP '...'`.

### `StringIndexer` đòi cột nhãn khi chấm điểm
- Bỏ stage `StringIndexerModel` khỏi pipeline lúc chấm (hàm `tai()` trong `ecom_ml.py`).

## 4. Nạp dữ liệu (NiFi, generator)

### Bảng silver/gold "không tươi" (dashboard 7 đỏ)
1. **Generator có chạy không?** Nếu dừng thì VN/US không có dữ liệu mới. Bật lại:
   ```bash
   docker start lakehouse-src-generator-1
   ```
   Không dùng `docker compose --profile sources up`: nó ghi đè `COMPOSE_PROFILES` trong `.env` và làm lệch các service khác.
2. NiFi có nạp không: `ingest_log` (mục 0, dòng 5).
3. DAG silver có chạy không: `$AF dags list-runs ecom__silver__shop -o plain | head`.

### Đơn shop vào chậm hơn dự kiến
- Nạp DB chạy phút 05 mỗi giờ và **lùi 5 phút** (dòng vừa ghi chưa COMMIT thì chưa thấy). Đơn lúc 13:58 sẽ vào lượt 15:05.
- Bảng shop phải có tag `Ingest.Hourly` trên OpenMetadata. Đổi tag xong phải dựng lại luồng: `python3 data_flow/ingestion/nifi_flows/om_db.py --tao-lai`.

### Bronze shop rỗng / không nạp bảng mới
- Bảng chưa có tag trên OpenMetadata, hoặc chưa chạy `infra/postgres/tao_shop_db.py` + `data_flow/ingestion/openmetadata/dang_ky_nguon.py`.

### `purchase_has_order` lệch vài đơn
- Sự kiện purchase (Kafka, 5 phút) đến trước đơn (DB, mỗi giờ): lệch tạm thời, tự hết ở lượt sau. Lệch kéo dài nhiều ngày mới cần xem (có thể là lỗi mồ côi generator cố ý chèn, đối chiếu dashboard 7).

## 5. Dữ liệu sai

### Hàng triệu dòng sự kiện dính cờ `R-ALL-08` (thiếu tỷ giá) hoặc `R-EVT-07`
- **Nguyên nhân (23/12):** silver events chạy lần đầu **trước khi** có tỷ giá và sản phẩm, nên gắn cờ sai; các lượt sau chỉ xử lý dòng mới nên cờ cũ không được sửa.
- **Xử lý:** dựng lại events: xoá `silver.ecom__events`, `ecom__event_items`, `ecom__event_receipts`, `ecom__sessions` và dòng checkpoint của job events trong `silver._checkpoint`, rồi chạy `ecom__silver__events` (khoảng 15 phút).
- **Bài học:** thứ tự khởi tạo là tỷ giá → sản phẩm → giao dịch → sự kiện.

### `order_value_usd_consistent` fail ở VN
- **Nguyên nhân (24/12):** cột `fx_rate_to_usd` là `decimal(18,8)` do job Olist tạo bảng trước; tỷ giá VND chỉ còn 3–4 chữ số có nghĩa.
- **Đã sửa:** mọi bảng `decimal(18,12)`. Nếu thấy lại: kiểm `information_schema.columns` xem có bảng nào bị tạo lại với kiểu cũ.

### Sản phẩm UCI `unknown` nhiều
- UCI không có danh mục; gán bằng luật từ khoá trong `spark_jobs/ecom_silver__uci.py` (`KEYWORDS`). Thêm từ khoá vào **cuối** danh sách (luật đầu thắng), rồi trigger `ecom__silver__uci`.
- Không bật `--ap-m3`: M3 đoán sai phần lớn hàng UCI.

## 6. Học máy

### Lượt ML chạy hơn 1 giờ, sau đó gold fail
- **Nguyên nhân:** M1 chấm lại toàn bộ 4,6 triệu review (bật `cham_lai`, hoặc code cũ chấm lại khi đổi phiên bản).
- **Hiện tại:** chỉ chấm review chưa có điểm M1. Gold tự full-refresh khi MERGE quá lớn (mục 1).

### Chỉ số mô hình đẹp bất thường (AUC ≈ 1)
- Nghi **rò rỉ nhãn**: đặc trưng chứa thông tin của chính kết quả (vd đếm cả sự kiện thanh toán khi đoán "có mua"). Bản M5 đầu có AUC 0,999 vì lý do này. Xem bảng `ml__m5_feature_importance`; đặc trưng nào chiếm áp đảo thì kiểm nó có tồn tại **trước** thời điểm dự đoán không.

### Học lại một mô hình
```bash
# một mô hình: bỏ active rồi chạy thường
TQ "update iceberg.gold.ml__model_runs set is_active = false where model_name = 'm5-gbt' and is_active"
$AF dags trigger ecom__ml__mo_hinh
# tất cả
$AF dags trigger ecom__ml__mo_hinh --conf '{"huan_luyen": true}'
```

## 7. Superset

### Chart báo lỗi hoặc trống sau khi đổi bảng gold
- Dựng lại toàn bộ và tự kiểm mọi chart: `make superset-dashboards` (in `== N chart, 0 lỗi` là đạt).
- Trống: bấm *Force refresh* (cache 1 giờ); kiểm bộ lọc thị trường/thời gian.

### Tỷ lệ luôn hiện 0,0 %
- `AVG(CASE WHEN … THEN 1.0 ELSE 0 END)` trên Trino ra `decimal(2,1)` và làm tròn mất. Dùng `1e0` / `0e0` (kiểu double).

### Lỗi `EXPRESSION_NOT_AGGREGATE` ở bảng dạng raw
- Bảng raw không sắp được theo cột không hiển thị. Thêm cột đó vào danh sách cột, hoặc gộp dữ liệu trong dataset ảo.

## 8. Truy cập

### ssh tunnel mở nhưng `localhost:<cổng>` không vào được
- Host `lakehouse` trong `~/.ssh/config` có sẵn nhiều `LocalForward`; thêm `-o ClearAllForwardings=yes` sẽ xoá **cả** `-L` trên dòng lệnh.
- Mở tunnel riêng không đọc config:
  ```bash
  ssh -F /dev/null -p 8443 -o "ProxyCommand=openssl s_client -quiet -connect %h:%p -servername %h" \
      -N -L 18088:localhost:8088 <user>@<host-tailscale>
  ```

### ssh treo, không trả lời
- Kết nối Tailscale chập chờn (đã gặp 24/12): server vẫn bình thường. Thử lại sau 1–2 phút với `-o ConnectTimeout=30`.
