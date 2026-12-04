# data_flow/ — Luồng dữ liệu

Nguồn → ingest → bronze → silver → gold → BI. Mỗi đoạn có chủ:

| Thư mục | Phụ trách | Làm gì |
|---|---|---|
| [sources/](sources/) | thu_hien, luu_ly | Producer, DB nguồn (thật hoặc giả lập) |
| [ingestion/](ingestion/) | duc_anh | Nguồn/Kafka → **bronze** bằng NiFi + OpenMetadata |
| [lakehouse/](lakehouse/) | thu_hien, luu_ly | bronze → silver (Spark) → gold (dbt-trino), DAG Airflow |
| [bi/](bi/) | thu_hien, luu_ly | Dashboard Superset (export lưu ở đây) |
| [data_design/](data_design/) | cả nhóm | **Thiết kế dữ liệu chung**: bài toán, 3 luồng, bronze/silver/gold, chất lượng dữ liệu, phục vụ |

## Hạ tầng cấp cho bạn

| Thứ | Giá trị | Ghi chú |
|---|---|---|
| Iceberg catalog | `iceberg` (Trino và Spark cùng tên) | Namespace `bronze`, `silver`, `gold`; thử nghiệm: `dev_<tên>` |
| Trino | `trino:8443` (HTTPS, user `etl` trong Airflow) | Cá nhân: user riêng, đọc mọi namespace, ghi `dev_<tên>` |
| Spark | `spark://spark-master:7077`, mỗi job mặc định 2 core / executor 2 GB | Pool Airflow `spark` 2 slot |
| Airflow | conn `trino_default`, `spark_default`; dbt `/opt/dbt-venv/bin/dbt` | DAG mới mặc định tạm dừng |
| Tín hiệu bronze mới | Asset `iceberg://lakehouse/bronze/<bảng>` do NiFi phát | DAG silver lên lịch theo Asset này |
| Nhật ký nạp | Trino catalog `ops`: `ops.public.ingest_log` | Xem bảng nào nạp lỗi / lúc nào |
| Giám sát | Grafana dashboard **Job**; log trong Grafana Explore | |
| Giới hạn | Mỗi người 3 query Trino cùng lúc; job nặng chạy 00:00–06:00 | [quy tắc dùng chung](../docs/quy-tac-dung-chung.md) |

## Hợp đồng bronze (ingestion → lakehouse)
Tên `bronze.<nguồn>__<bảng>`; giữ nguyên cột nguồn + `_ingest_ts`, `_source`, `_batch_id`, `_op`, `_op_ts`; INCREMENTAL/CDC chỉ append, FULL ghi đè trong một giao dịch. Chi tiết: [QĐ-003](../docs/quyet-dinh/003-metadata-driven-openmetadata.md).

## Quy trình thêm luồng
1. Cập nhật thiết kế trong `data_design/` (luồng mới: thêm file theo [mẫu](../docs/mau-thiet-ke-luong-du-lieu.md)).
2. Cần nạp bảng/topic mới → issue **"Yêu cầu nạp dữ liệu"** (duc_anh làm phần bronze).
3. Viết job silver (`lakehouse/spark_jobs/`), model gold (`lakehouse/dbt/`), DAG (`lakehouse/dags/`).
4. Chạy thử vào `dev_<tên>`: `sudo lh dbt build --select ...`, `sudo lh spark-submit ...`.
5. PR → duyệt → merge `main` → lên server `sudo -s`, `cd /opt/lakehouse && git pull`.

Hướng dẫn: [thêm DAG](../docs/huong-dan/them-dag-airflow.md) · [thêm job Spark](../docs/huong-dan/them-job-spark.md) · [thêm model dbt](../docs/huong-dan/them-model-dbt.md).
