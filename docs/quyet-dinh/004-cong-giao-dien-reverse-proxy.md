# QĐ-004: Cổng giao diện — không dùng Apache Knox; giai đoạn 1 dùng ssh tunnel, giai đoạn 2 Traefik + SSO

- Ngày: 30/11/2026
- Trạng thái: **Đề xuất**

## Bối cảnh

Cần một cổng duy nhất để mở mọi UI (NiFi, Airflow, Superset, OpenMetadata, Grafana, Kibana, MinIO, Trino, Kafka UI, Lakekeeper, chatbot). Đã cân nhắc Apache Knox vì cụm tham chiếu đang dùng.

## So sánh

| | Apache Knox | Reverse proxy theo tên miền con (Traefik/Caddy) |
|---|---|---|
| Cách định tuyến | **Đường dẫn con**: `/gateway/<topology>/<app>/...` | **Tên miền con**: `nifi.localhost`, `airflow.localhost`… |
| UI kiểu SPA (OpenMetadata, Superset, Airflow 3, Kibana, MinIO console, Kafka UI, Lakekeeper) | App phải tự hỗ trợ chạy dưới đường dẫn con, hoặc Knox viết lại nội dung (rewrite) — SPA hiện đại gần như không viết lại hết được ⇒ vỡ CSS/JS/link | App đứng ở gốc `/` như chạy trực tiếp ⇒ **không phải sửa gì** |
| Ứng dụng có sẵn định nghĩa dịch vụ | Chủ yếu là hệ Hadoop (HDFS/YARN UI, Hive, Ranger, Zeppelin…) và một số app như NiFi | Không cần định nghĩa — app nào cũng được |
| Thêm UI mới (vd chatbot) | Viết `service.xml` + `rewrite.xml`, sửa topology, restart Knox | Thêm vài nhãn (label) vào service trong compose |
| WebSocket, upload lớn | Phải chỉnh riêng (đã gặp lỗi cắt WebSocket ở cụm tham chiếu) | Hỗ trợ sẵn |
| Xác thực tập trung (SSO) | KnoxSSO + LDAP/OIDC | Keycloak + `oauth2-proxy` (forward-auth), hoặc OIDC có sẵn của từng app |
| Hợp nhất khi nào | Cụm Hadoop + Kerberos (Knox lo luôn phần Kerberos phía sau) | Stack container, không Kerberos — **đúng trường hợp của mình** |
| Tài nguyên | JVM, ~0,5–1 GB | Vài chục MB |

## Kinh nghiệm từ cụm tham chiếu khi đưa UI vào Knox

- Đưa NiFi vào Knox phải sửa cấu hình NiFi (proxy context path, host) và **restart NiFi**.
- Dispatch whitelist làm hỏng UI khi topology khai IP thay vì FQDN.
- Phải chỉnh riêng cho WebSocket (Zeppelin bị cắt) và chứng chỉ cho Safari.
- Grafana, Airflow, Kafka UI bị xếp vào các đợt sau, vì vướng chuyện chạy dưới đường dẫn con.

Ở đó dùng Knox là đáng, vì đã có sẵn Hadoop và Kerberos. Repo này không có cả hai thứ đó.

## Quyết định

- **Giai đoạn 1 (cập nhật 30/11):** chưa dùng proxy. Mỗi UI một cổng trên `127.0.0.1`, mọi người vào qua ssh tunnel với file `~/.ssh/config` mẫu. Mỗi UI tự đăng nhập bằng tài khoản riêng. Cách này đơn giản nhất, không phải cấu hình proxy cho từng app.
- **Khi nào thêm Traefik:** cùng lúc với SSO, hoặc khi số UI/người dùng làm việc khai cổng thành phiền. Traefik định tuyến theo tên miền con, đọc nhãn Docker.
- **Giai đoạn 2:** thêm **Keycloak** làm SSO. App nào hỗ trợ OIDC sẵn thì nối thẳng (Grafana, Superset, Airflow, OpenMetadata, MinIO, NiFi, Lakekeeper). App nào không hỗ trợ thì đặt `oauth2-proxy` chặn trước (middleware forward-auth của Traefik). Keycloak cũng là nơi cấp danh tính cho chatbot theo vai trò.

Nếu sau này stack có thêm Hadoop/Kerberos thì đánh giá lại Knox.
