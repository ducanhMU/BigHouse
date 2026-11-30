# Thêm luồng NiFi (duc_anh)

1. Bảng đích bronze phải **tạo trước** (Trino, user `etl`/`admin`) theo hợp đồng bronze.
2. Dùng controller service mẫu trong `data_flow/ingestion/nifi_flows/mau_put_iceberg.json` (Import → Upload flow definition): `RESTIcebergCatalog` → `S3IcebergFileIOProvider` → `ParquetIcebergWriter`; reader **có schema rõ ràng**.
3. Gom lô bằng `MergeRecord` trước `PutIcebergRecord`; nhánh `failure` không auto-terminate, đi về chỗ ghi nhật ký `ingest_log`.
4. Sau commit: POST Asset event lên Airflow (user `nifi`), ghi `ingest_log`, cập nhật checkpoint **sau** khi ghi thành công.
5. Export flow (Download flow definition) → lưu vào `nifi_flows/` qua PR.
6. Dựng bằng script: `infra/scripts/kiem-tra/nifi_api.py` có sẵn hàm tạo process group, controller service, processor, kết nối.
