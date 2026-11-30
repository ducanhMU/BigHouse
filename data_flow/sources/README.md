# sources/ — Nguồn dữ liệu (thu_hien, luu_ly)

Producer và DB nguồn giả lập chạy cùng hệ thống: khai service trong `compose.yml` ở thư mục này (đã được `include` sẵn, không cần sửa `infra/`).

- Đặt tên service bắt đầu bằng `src-` (vd `src-demo-db`, `src-producer-orders`), `profiles: [sources]`, thêm `sources` vào `COMPOSE_PROFILES` khi cần bật.
- Producer gửi vào `kafka:9092` (trong network) hoặc `<server>:9094` (ngoài Docker). Topic phải được khai trong `../ingestion/kafka_topics.yaml` trước (Kafka tắt tự tạo topic).
- Định dạng message: JSON, schema khai cùng topic (hợp đồng với phần ingestion).
