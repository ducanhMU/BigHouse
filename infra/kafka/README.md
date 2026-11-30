# Kafka (KRaft, 1 broker) + Kafka UI

**Vai trò:** nhận dữ liệu streaming từ producer; NiFi đọc ra ghi vào bronze.
**Ai dùng:** producer (thu_hien, luu_ly), NiFi (duc_anh).

## Truy cập
| Địa chỉ | Dùng cho |
|---|---|
| `kafka:9092` | Container trong network |
| `${KAFKA_EXTERNAL_HOST}:9094` | Producer ngoài Docker (chốt sau họp; hiện bind 127.0.0.1) |
| 8082 | Kafka UI **chỉ xem** (`KAFKA_UI_USER`) |

## Cấu hình
- `auto.create.topics.enable=false` — topic tạo có chủ đích, khai trong `data_flow/ingestion/kafka_topics.yaml`.
- Retention **72 giờ và 1 GB/partition** (cái nào tới trước) — chống đầy đĩa.

## Vận hành
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```
