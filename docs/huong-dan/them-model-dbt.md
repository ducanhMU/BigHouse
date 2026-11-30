# Thêm model dbt (silver → gold)

1. Model đặt trong `data_flow/lakehouse/dbt/models/<miền>/`; khai schema đích bằng `+schema: gold` trong `dbt_project.yml` hoặc `{{ config(schema='gold') }}`.
2. Nguồn silver khai trong `sources.yml`; thêm test (`not_null`, `unique`...) và mô tả cột trong `schema.yml` — mô tả sẽ lên OpenMetadata.
3. Chạy thử vào `dev_<tên>` (target dev, mọi model ghi vào schema cá nhân):
   ```bash
   sudo lh dbt build --select <model>
   ```
4. Vào DAG: `BashOperator(bash_command="/opt/dbt-venv/bin/dbt build --select <model> --project-dir $DBT_PROJECT_DIR")`.
