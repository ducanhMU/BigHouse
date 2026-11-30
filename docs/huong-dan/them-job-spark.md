# Thêm job Spark

1. Tạo `data_flow/lakehouse/spark_jobs/<tầng>_<miền>_<việc>.py` (mẫu: `smoke_bronze_to_silver.py`).
2. Catalog tên `iceberg` (cùng Trino): `spark.table("iceberg.bronze.x")`, `MERGE INTO iceberg.silver.y ...`. Không cần cấu hình S3/catalog trong code.
3. Chạy thử trên server từ clone riêng, **ghi vào `dev_<tên>`** (đọc tên schema từ biến `LH_DEV_SCHEMA`):
   ```bash
   sudo lh spark-submit ~/lakehouse/data_flow/lakehouse/spark_jobs/silver_sales_orders.py --target-schema dev_thu_hien
   ```
4. Xem chi tiết job: Spark History http://localhost:18080 (stage chậm, skew, spill).
5. Tài nguyên mặc định 2 core / executor 2 GB; job lớn tự đặt `conf` trong `SparkSubmitOperator` và chạy 00:00–06:00.
