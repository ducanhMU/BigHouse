# QĐ-001: Iceberg catalog dùng Lakekeeper

- Ngày: 30/11/2026
- Trạng thái: **Đề xuất** (chốt sau khi chạy thử ở P1)
- Người đề xuất: duc_anh

## Bối cảnh

Iceberg cần một catalog để Spark, Trino, dbt (qua Trino) và OpenMetadata nhìn thấy cùng một bộ bảng. Bản phác ban đầu chưa có thành phần này.

## Các lựa chọn

| | **Lakekeeper** | Hive Metastore 4.x | Apache Polaris | Nessie |
|---|---|---|---|---|
| Giao thức | Iceberg REST (chuẩn) | Thrift (HMS) | Iceberg REST | Iceberg REST + API riêng |
| Ngôn ngữ / tải | Rust, 1 binary, ~100–200 MB RAM | JVM, ~1 GB RAM, image nặng | JVM | JVM |
| Lưu trữ metadata | PostgreSQL (**dùng PG chung**) | PostgreSQL | PostgreSQL / JDBC | PostgreSQL / JDBC |
| Spark, Trino, PyIceberg, DuckDB | Có (REST) | Có | Có | Có |
| OpenMetadata | Quét qua Trino; connector Iceberg hỗ trợ REST catalog | Có | Có (REST) | Có (REST) |
| Phân quyền | OIDC + OpenFGA (bật khi cần) | Không (phải thêm Ranger) | Có sẵn RBAC | Hạn chế |
| Cấp credential cho engine | Vended credentials / remote signing | Không | Vended credentials | Không |
| Điểm khác | Nhiều warehouse/project, có UI, quản lý qua REST API | Lâu đời, ổn định nhất | Dự án Apache, cấu hình phức tạp hơn | Branch/tag dữ liệu kiểu git |

## Quyết định

Chọn **Lakekeeper**. Lý do:
- Theo chuẩn **Iceberg REST**, hướng mà cả hệ sinh thái Iceberg đang đi. Nếu sau này cần đổi sang Polaris hay catalog REST khác thì engine chỉ phải đổi URL.
- Nhẹ: không phải chạy thêm một JVM. Dùng luôn PostgreSQL chung (DB `lakekeeper`), không thêm hạ tầng.
- Có sẵn đường nâng cấp bảo mật cho giai đoạn 2 (OIDC, OpenFGA, vended credentials) mà không phải thay catalog.

## Cái giá phải trả / rủi ro

- Dự án còn trẻ (phiên bản 0.x), API quản trị có thể đổi ⇒ **ghim phiên bản**, đọc changelog trước khi nâng cấp.
- Phải bootstrap và tạo warehouse qua API ⇒ viết container `lakekeeper-init` gọi `POST /management/v1/bootstrap` rồi tạo warehouse trỏ MinIO (endpoint `http://minio:9000`, path-style). Chạy lại nhiều lần không được tạo trùng.
- Cần một khoá mã hoá (`LAKEKEEPER__PG_ENCRYPTION_KEY`) để mã hoá credential lưu trong PG. Khoá này nằm trong `.env`, **mất khoá là mất truy cập warehouse** ⇒ phải sao lưu.
- Giai đoạn 1 **không bật xác thực**, chỉ dùng trong mạng nội bộ của Docker.
- **Phải bật vended credentials (MinIO STS) ngay giai đoạn 1**, vì bộ ghi Iceberg của NiFi bắt buộc dùng cơ chế này ([QĐ-002](002-nifi-ghi-thang-iceberg.md)). Spark và Trino có thể dùng vended credentials luôn, hoặc dùng access key MinIO riêng nếu gặp trục trặc.

## Tiêu chí nghiệm thu (P1)

1. Trino (`iceberg.catalog.type=rest`) tạo namespace + bảng Iceberg qua Lakekeeper, ghi dữ liệu lên MinIO, đọc lại đúng.
2. NiFi `PutIcebergRecord` ghi được vào bảng đó (POC của [QĐ-002](002-nifi-ghi-thang-iceberg.md)); Spark (nếu bật) đọc được.
3. dbt-trino tạo được một model.
4. Restart toàn bộ (`down` rồi `up`), bảng vẫn còn.

Không đạt ⇒ quay về **Hive Metastore** (phương án dự phòng). Phần còn lại của kiến trúc không đổi, vì engine chỉ đổi cấu hình catalog.
