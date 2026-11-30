# QĐ-006: Object storage — dùng Silo (fork được duy trì của MinIO), dự phòng SeaweedFS

- Ngày: 30/11/2026
- Trạng thái: **Đề xuất**, chốt sau kiểm STS ở B0

## Bối cảnh

MinIO bản community đã bị thu hẹp dần qua nhiều đợt. Các nguồn tin không khớp nhau về ngày cụ thể, nhưng cùng chỉ ra:

- Ngừng phát hành image Docker chính thức (khoảng 10/2025).
- Repo chuyển sang chế độ bảo trì (12/2025), sau đó bị archive (đầu năm 2026).
- Image `minio/minio` biến mất khỏi Docker Hub.
- Có CVE mới mà không có bản vá cho bản community.

⇒ Không dùng image `minio/minio` cho hệ thống mới.

## Yêu cầu bắt buộc

1. Hỗ trợ S3 API đủ cho Iceberg (multipart, path-style).
2. **Có STS** để Lakekeeper cấp vended credentials. Bộ ghi Iceberg của NiFi chỉ chạy với cơ chế này ([QĐ-002](002-nifi-ghi-thang-iceberg.md)).
3. Chạy được 1 node trong Docker, có image đang được duy trì.

## Các lựa chọn

| | **Silo** (`pgsty/silo`) | SeaweedFS | RustFS | Garage |
|---|---|---|---|---|
| Là gì | Fork của MinIO, cộng đồng duy trì | Hệ lưu trữ phân tán, có S3 gateway | Viết lại kiểu MinIO bằng Rust | S3 nhẹ, hướng nhiều site |
| Giấy phép | AGPL (như MinIO) | Apache 2.0 | Apache 2.0 | AGPL |
| STS / vended credentials với Lakekeeper | ✅ Lakekeeper chạy thử chính thức | ✅ Lakekeeper chạy thử chính thức (từng có lỗi STS với session policy, cần kiểm lại) | Có nhắc tới, chưa thấy kiểm chính thức | ❌ không có STS (chỉ remote signing ⇒ NiFi không dùng được) |
| Thay MinIO | Gần như nguyên vẹn: cùng API, cùng `mc`, cùng biến môi trường | Phải học mô hình mới (master/volume/filer) | Tương tự MinIO | — |
| Rủi ro | Phụ thuộc nhóm duy trì fork nhỏ | Vận hành phức tạp hơn | Dự án còn non | Loại |

## Quyết định

- **Giai đoạn 1 dùng Silo.** Chuyển đổi ít nhất, mọi tài liệu và kinh nghiệm MinIO vẫn dùng được, và Lakekeeper đã kiểm vended credentials trên nó.
- **SeaweedFS là phương án dự phòng.** Chuyển sang SeaweedFS nếu Silo ngừng được duy trì, hoặc cần giấy phép Apache 2.0.

## Giữ cho việc thay thế rẻ

Mọi service chỉ biết storage qua **biến môi trường chung** trong `.env`: `S3_ENDPOINT`, `S3_REGION`, `S3_PATH_STYLE`, các cặp access key. Không service nào được ghi cứng tên `minio`. Đổi storage chỉ phải sửa thư mục `infra/object-storage/` và `.env`.

## Kiểm ở B0

1. Container lên được, `mc` tạo được bucket, user, policy.
2. `AssumeRole` qua STS trả về credential tạm.
3. (Ở B1) Lakekeeper tạo được warehouse có STS, Trino ghi/đọc được bằng credential do Lakekeeper cấp.

Bước 2 hoặc 3 không đạt thì thử SeaweedFS trước khi đi tiếp.
