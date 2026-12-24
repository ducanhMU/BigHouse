# OpenMetadata 2.1

**Vai trò:** catalog + lineage cho cả nhóm; **bộ điều khiển ingestion** (tag `Ingest.*` + custom property trên bảng nguồn); nguồn tri thức cho chatbot (MCP có sẵn).
**Phụ thuộc:** postgres (DB `openmetadata`, `om_airflow`), elasticsearch (index `om_*`), trino.

## Truy cập
| Cổng | Dùng để | Đăng nhập |
|---|---|---|
| 8585 | UI + REST API | `admin@open-metadata.org` / `OM_ADMIN_PASSWORD` |
| 8083 | Airflow riêng chạy ingestion của OM | `OM_AIRFLOW_USER` / `OM_AIRFLOW_PASSWORD` |

## Được tạo sẵn
| Job | Tạo gì |
|---|---|
| `openmetadata-init` | Đổi mật khẩu admin mặc định; classification `Ingest` (tag `Daily`, `Hourly`); custom property trên bảng: `nifi_connection`, `ingest_mode`, `increment_column`, `fetch_filter`, `target_table` |
| `openmetadata-register` | Service `lakehouse_trino` (Trino, user `openmetadata`) + pipeline quét metadata bronze/silver/gold **hằng ngày 03:00 UTC**, chạy ngay một lần |

Khoá ký JWT riêng ở `secrets/om_*.der`; `OM_FERNET_KEY` mã hoá mật khẩu nguồn trong DB — **sao lưu cùng `.env`**.

## Mở rộng
- **Thêm nguồn DB để gắn tag điều khiển ingestion:** thêm vào `data_flow/ingestion/openmetadata/dang_ky_nguon.py` rồi chạy (dùng tài khoản **chỉ đọc** `nifi_src`). Chỉ bật Metadata ingestion; **không** bật Profiler/Data Quality lên DB nguồn production.
- **Bot cho NiFi / chatbot:** `python3 infra/openmetadata/tao_bot.py` tạo `nifi-bot`, `serving-catalog-bot` (chỉ đọc) và ghi token vào `.env`.
- **Mô tả + lineage cho chatbot:** `python3 infra/openmetadata/lam_giau_catalog.py` (quét lakehouse, đọc kết quả dbt từ `s3://warehouse/dbt-artifacts/`, nối lineage nguồn → bronze → silver, ghi mô tả bảng không qua dbt).
- **Sửa mô tả bảng/cột:** gold (model dbt), silver (source `models/sales/sources.yml`) và seed sửa ở yml của dbt, lên OpenMetadata sau lượt `infra__dbt__openmetadata` (02:45) + pipeline dbt (03:20). Bronze và bảng gold do Spark ML ghi sửa ở `infra/openmetadata/mo_ta_cot.py`, rồi chạy `python3 infra/openmetadata/nap_mo_ta.py` (`--xem` để chỉ đếm).
