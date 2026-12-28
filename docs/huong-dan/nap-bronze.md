# Nạp bronze bằng NiFi + OpenMetadata, và đầu vào cho serving

```
bucket landing ─► NiFi bronze__file_landing ────┐                              ┌─► Airflow (Asset event)
Kafka ─────────► NiFi bronze__kafka_stream ─────┤
DB nguồn ──────► NiFi bronze__db_openmetadata ──┴─► bronze.* ─► ingest_log ────┤
                     ▲ hỏi "bảng nào có tag Ingest.Daily?"                      └─► Trino catalog ops (chatbot vận hành)
                 OpenMetadata ◄── dbt (mô tả, lineage) ─────────────────────────────► chatbot catalog
```

| Luồng | Nguồn | Script | Khi nào chạy |
|---|---|---|---|
| File | ECB, UCI, Bitext, Amazon metadata, Amazon reviews; ticket và manifest của generator | `data_flow/ingestion/nifi_flows/file_landing.py` | Quét `landing` mỗi 5 phút, chỉ nạp file mới |
| DB | Bảng có tag `Ingest.Daily` (9 bảng Olist) hoặc `Ingest.Hourly` (6 bảng `shop`, từ 24/12) trên OpenMetadata | `data_flow/ingestion/nifi_flows/om_db.py` | Daily 03:30 UTC = 10:30 giờ VN; Hourly phút 05 mỗi giờ |
| Kafka | `web.ga4.events`, `shop.oms.order_status` | `data_flow/ingestion/nifi_flows/kafka_stream.py` | Liên tục, gom lô 5 phút |

## Cài lần đầu

Chạy trên server, root, trong `/opt/lakehouse`. Đúng thứ tự.

```bash
# 1. Cấu hình mới: user S3 chỉ đọc, driver Trino cho NiFi, log task Airflow, tag OpenMetadata
make env
docker compose up -d object-storage-init nifi-jdbc-init openmetadata-init filebeat

# 2. Token chỉ đọc cho NiFi và serving (tự ghi vào .env, không in ra), rồi tạo lại NiFi để nhận token
python3 infra/openmetadata/tao_bot.py
docker compose up -d nifi

# 3. Luồng file
python3 data_flow/ingestion/nifi_flows/file_landing.py ecb uci
python3 data_flow/ingestion/nifi_flows/file_landing.py bitext meta
python3 data_flow/ingestion/nifi_flows/file_landing.py reviews

# 4. Luồng DB điều khiển bằng OpenMetadata 
python3 infra/postgres/tao_shop_db.py
python3 data_flow/ingestion/openmetadata/dang_ky_nguon.py
python3 data_flow/ingestion/nifi_flows/om_db.py

# 4b. Đầu ra của generator: topic, ticket, manifest (chưa có generator vẫn cài được)
python3 infra/scripts/kafka_topics.py
python3 data_flow/ingestion/nifi_flows/kafka_stream.py
python3 data_flow/ingestion/nifi_flows/file_landing.py tickets manifest

# 5. Catalog cho serving: bật DAG (tự chạy một lượt khi bật), chờ success, rồi nạp vào OpenMetadata
docker compose exec -T airflow-scheduler airflow dags unpause infra__dbt__openmetadata
docker compose exec -T airflow-scheduler airflow dags list-runs infra__dbt__openmetadata -o plain
python3 infra/openmetadata/lam_giau_catalog.py
```

Kiểm toàn bộ phần file bất cứ lúc nào: `python3 data_flow/ingestion/nifi_flows/file_landing.py --kiem`. Số dòng phải đạt:

| Bảng | Số file | Số dòng |
|---|---|---|
| `bronze.ecb__fx_daily` | 1 | tuỳ ngày tải (một dòng = một ngày × một đồng tiền) |
| `bronze.uci_retail__invoices` | 25 | 1.067.371 |
| `bronze.bitext__corpus` | 1 | 26.872 |
| `bronze.amazon__item_metadata` | 34 | 247.721 |
| `bronze.amazon__reviews` | ≥ 34 | 4.630.032 |

## Cho người viết silver

- **Mọi cột bronze là chuỗi**, giữ nguyên văn nguồn; tên cột viết thường, ký tự lạ thành `_` (`Customer ID` → `customer_id`). Ép kiểu ở silver, kể cả `to_timestamp(_ingest_ts)`.
- Ô trống trong CSV thành `NULL`.
- Mảng/dict của Amazon (`features`, `categories`, `details`, `images`…) là **chuỗi JSON**: đọc bằng `json_parse` (Trino) hoặc `from_json` (Spark). `amazon__item_metadata._raw` là nguyên văn dòng gốc.
- `amazon__reviews.timestamp` là epoch **mili giây**.
- `ecb__fx_daily`: đã xoay dọc, 1 EUR = `rate_per_eur` × `currency`. Không có ngày nghỉ và không có VND (dùng seed `ref__vnd_usd_monthly`).
- Bảng từ file và bảng INCREMENTAL **chỉ nối thêm**: file bị thay nội dung sẽ được nạp lại thành lô mới ⇒ khử trùng theo khoá, lấy `_ingest_ts` mới nhất. Bảng FULL chỉ có một lô mới nhất.
- `web__ga4_events`, `shop__order_status_events`: phần lồng nhau (`event_params`, `items`…) là chuỗi JSON, `_raw` là nguyên văn message. Khử trùng theo `event_id`. Hai bảng này **không** phát Asset event (5 phút một lô): DAG silver streaming chạy theo lịch, lọc theo `_ingest_ts`.
- `shop__*` nạp tăng dần theo `updated_at`: một đơn đổi trạng thái là thêm một dòng, silver `MERGE` theo PR-01. Dòng mới cập nhật dưới 5 phút để lượt sau.
- Lên lịch DAG theo dữ liệu mới thay vì chạy tay: `schedule=[Asset("iceberg://lakehouse/bronze/<bảng>")]`. NiFi phát event sau mỗi lần ghi xong.

## Thêm nguồn

**Thêm bảng của DB đã có** — không sửa code. OpenMetadata → Explore → bảng nguồn → thêm tag `Ingest.Daily` (hoặc `Ingest.Hourly`) và điền Custom Properties:

| Property | Giá trị |
|---|---|
| `nifi_connection` | tên DB, ví dụ `src-olist-db` |
| `ingest_mode` | `FULL` hoặc `INCREMENTAL` |
| `increment_column` | cột mốc, bắt buộc với `INCREMENTAL` (dòng có cột này `NULL` không được nạp) |
| `target_table` | tên bảng bronze, không kèm `bronze.` |
| `fetch_filter` | điều kiện `WHERE` thêm, có thể bỏ trống |

Lượt 10:30 kế tiếp tự nạp; muốn nạp ngay thì chạy `om_db.py`. 9 bảng Olist phải để `FULL`, vì job silver coi lô mới nhất là ảnh đầy đủ của bảng.

**Thêm topic Kafka**: khai trong `kafka_topics.yaml` và `TOPIC` của `kafka_stream.py`, chạy `kafka_topics.py` rồi `kafka_stream.py --tao-lai` (đọc tiếp từ offset cũ).

**Thêm DB mới**: thêm một mục vào `NGUON` trong `dang_ky_nguon.py`, thêm tên DB vào `KET_NOI` trong `om_db.py`, chạy `dang_ky_nguon.py` rồi `om_db.py --tao-lai`.

**Thêm loại file mới** ở `landing`: thêm một mục vào `NGUON` trong `file_landing.py`, chạy với `--tao-lai`.

## Khi có lỗi

Lần nạp lỗi ghi `FAILED` kèm lý do vào sổ, dữ liệu nằm lại ở hàng đợi `LỖI …` trong NiFi. Xem sổ:

```sql
-- Trino, catalog ops
SELECT finished_at, table_key, status, row_count, message FROM ops.public.ingest_log ORDER BY id DESC LIMIT 20;
```

Sửa nguyên nhân rồi chạy lại đúng script kèm `--tao-lai`: chỉ phần chưa nạp được mới nạp lại, không trùng dữ liệu cũ.

**Luồng Kafka thì khác**: message đã đọc không lấy lại từ nguồn được, lô lỗi chỉ còn ở hàng đợi. Đừng bấm *Empty queue*; sửa nguyên nhân rồi chạy `kafka_stream.py --nap-lai`. Đối chiếu từng offset: `kafka_stream.py --kiem`.

| Thấy | Nghĩa là |
|---|---|
| `Nguồn có cột mới chưa có ở bronze: x` | `ALTER TABLE iceberg.bronze.<bảng> ADD COLUMN x varchar` (Trino, user `etl`), báo nhóm silver, nạp lại |
| `Cau hinh OpenMetadata sai: …` | Sửa custom property của bảng trên OpenMetadata |
| Theo dõi đứng yên, in "cảnh báo gần nhất" | Lakekeeper hoặc MinIO chưa sẵn sàng. NiFi giữ dữ liệu và tự thử lại, không cần làm gì trong NiFi |
| `--kiem` báo `NiFi KHÔNG đang đọc Kafka` | NiFi không hiện lỗi trên giao diện khi không nối được Kafka. Xem `docker compose ps kafka` và log NiFi |
| `offset hổng` | Generator gửi message rỗng, hoặc lô đang ở hàng đợi LỖI, hoặc luồng dừng quá 72 giờ nên Kafka đã xoá |
| Hàng đợi `LỖI báo Airflow` | Dữ liệu đã ghi đủ, chỉ thiếu event cho DAG. Kiểm `airflow-apiserver` |

OpenMetadata tắt thì luồng DB vẫn chạy, bằng bản chụp cấu hình của lượt gần nhất (`nifi.ingest_config_snapshot`).
