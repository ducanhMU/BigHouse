# Đánh giá kiến trúc & phương án triển khai (giai đoạn 1)

> Mục tiêu giai đoạn 1: **dựng đủ hạ tầng để chạy được luồng end-to-end** trên Docker Compose, để team bắt đầu thiết kế & vận hành luồng dữ liệu. HA, bảo mật đầy đủ, hiệu năng: để giai đoạn 2.

## 1. Kiến trúc theo hình vẽ

| Khối | Thành phần | Người phụ trách |
|---|---|---|
| Nguồn | producer 01..n (streaming), DBMS (batch, dữ liệu (bán) cấu trúc) | thu_hien, luu_ly |
| Ingest | Kafka → NiFi (streaming), DBMS → NiFi (batch), OpenMetadata điều khiển luồng (metadata-driven) | duc_anh |
| Lakehouse | MinIO + Iceberg + Spark + dbt, Airflow điều phối, bronze → silver → gold | luu_ly, thu_hien |
| BI | Superset | luu_ly, thu_hien |
| Vận hành / phục vụ | Prometheus + Grafana (metrics), Elasticsearch (logging), serving system | xuan_kien |

## 2. Nhận xét — chỗ ổn, chỗ thiếu

**Ổn:** phân lớp rõ ràng (nguồn → ingest → lakehouse → BI), chia việc theo khối hợp lý, bộ công cụ đều là open-source phổ biến, chạy được trên Docker.

**Còn thiếu / cần làm rõ (quan trọng):**

1. **Thiếu Iceberg catalog.** Iceberg cần một catalog để Spark, Trino, OpenMetadata cùng nhìn thấy một bộ bảng. Hình không có. → Đề xuất **Hive Metastore (standalone) dùng PostgreSQL chung** — được mọi công cụ trong hình hỗ trợ (Spark, Trino, OpenMetadata). Phương án thay thế: Iceberg REST catalog (Lakekeeper/Polaris) — hiện đại hơn, có thể chuyển ở giai đoạn 2.
2. **Thiếu query engine cho Superset/serving.** Superset không đọc trực tiếp Iceberg trên MinIO; Spark không phải engine tốt cho truy vấn tương tác. → Đề xuất **thêm Trino**: Superset → Trino → Iceberg; dbt cũng chạy qua Trino (`dbt-trino`) nên không cần Spark Thrift Server.
3. **NiFi ghi thẳng Iceberg là điểm rủi ro.** Bộ processor Iceberg của NiFi 2.x phụ thuộc phiên bản và catalog. → Đề xuất NiFi chỉ **đổ dữ liệu thô vào MinIO** (`s3://bronze-raw/...`, JSON/Parquet/Avro), sau đó **Spark (Airflow lên lịch)** nạp vào bảng Iceberg bronze. Hai khối tách rời, lỗi bên nào sửa bên đó.
4. **"Metadata-driven" cần định nghĩa cụ thể.** OpenMetadata là catalog, nó không tự đẩy cấu hình xuống NiFi. Cần chọn một trong hai:
   - NiFi đọc danh sách bảng/topic từ **bảng điều khiển trong PostgreSQL** (`ctl.ingest_config`), OpenMetadata chỉ làm catalog + lineage; hoặc
   - NiFi gọi API OpenMetadata (lọc theo tag/custom property) để lấy danh sách cần kéo.
   Giai đoạn 1 khuyến nghị **cách đầu** (đơn giản, dễ debug), đồng bộ dần sang OpenMetadata sau.
5. **"Serving system" chưa rõ là gì** (API phục vụ dữ liệu gold? cổng truy vấn? trang tổng hợp vận hành?). Cần xuan_kien chốt. Tạm hiểu: lớp phục vụ = Trino (SQL) + Grafana/Kibana (vận hành).
6. **Logging cần thêm bộ thu gom** — Elasticsearch chỉ là kho; cần Filebeat/Fluent Bit đọc log container + Kibana để xem.
7. **Thiếu Kafka UI / Schema Registry** — giai đoạn 1 chỉ cần Kafka UI để debug; Schema Registry để giai đoạn 2.

## 3. Dùng chung (reuse) thành phần

| Thành phần | Dùng chung cho | Giai đoạn 1 | Lưu ý / khi nào tách |
|---|---|---|---|
| **PostgreSQL** (1 instance) | Airflow, Superset, Hive Metastore, OpenMetadata, Airflow riêng của OpenMetadata ingestion, bảng điều khiển `ctl` | **Dùng chung** — mỗi ứng dụng **1 database + 1 role riêng**, không dùng chung user | Tách khi tải lớn hoặc cần HA. Không dùng PG này làm "nguồn DBMS" giả lập — nguồn đặt ở container riêng để không lẫn |
| **Elasticsearch** (1 node) | Search index của OpenMetadata + logging | **Dùng chung được** — OpenMetadata dùng index riêng, log dùng `logs-*` có ILM xoá sau N ngày | Rủi ro: log dồn đầy đĩa/heap làm OpenMetadata chậm theo. **Tách đầu tiên ở giai đoạn 2** |
| **Redis** | Superset cache; Airflow nếu sau này chuyển CeleryExecutor | Dùng chung, mỗi app 1 DB index | Giai đoạn 1 Airflow dùng LocalExecutor, chưa cần Redis |
| **MinIO** | Lakehouse (bronze/silver/gold), NiFi landing, Spark/Trino, backup | Dùng chung, **bucket + access key riêng** cho từng dịch vụ | — |
| **Prometheus/Grafana** | Toàn bộ | Dùng chung | — |

Kết luận: **PostgreSQL và Elasticsearch đều dùng chung được ở giai đoạn 1**, miễn là tách theo database/role/index và có giới hạn dung lượng. Không dùng chung: OpenMetadata ingestion là một Airflow riêng (đi kèm image của OpenMetadata) — **không** gộp vào Airflow của lakehouse vì xung đột thư viện; nhưng DB của nó vẫn nằm trên PG chung.

## 4. Kiến trúc đề xuất cho giai đoạn 1

```
producers ──► Kafka ──┐
                      ├─► NiFi ──► MinIO s3://bronze-raw  (thô)
DBMS nguồn ───────────┘      ▲                 │
                  bảng ctl (PG) / OpenMetadata │ Spark (Airflow lên lịch)
                                               ▼
                   Hive Metastore ◄── Iceberg: bronze ─dbt(Trino)─► silver ─► gold
                     (PG chung)                         │
                                                   Trino ──► Superset / serving
OpenMetadata ◄── quét metadata + lineage từ Trino, Kafka, NiFi, Airflow, Superset
Prometheus+Grafana ◄── metrics mọi dịch vụ;  Filebeat ──► Elasticsearch ──► Kibana
```

## 5. Phân nhóm dịch vụ & tài nguyên

Toàn bộ chạy ~ 18–22 GB RAM — **vượt máy 16 GB**. Vì vậy chia Compose **profiles** để bật theo nhu cầu:

| Profile | Dịch vụ | RAM ước tính |
|---|---|---|
| `core` | postgres, redis, minio (+ khởi tạo bucket), hive-metastore, trino | ~4 GB |
| `processing` | spark-master, spark-worker, airflow (api-server, scheduler, dag-processor, triggerer) | ~5 GB |
| `ingest` | kafka (KRaft, 1 broker), kafka-ui, nifi, DB nguồn mẫu | ~4 GB |
| `bi` | superset | ~1 GB |
| `catalog` | elasticsearch, openmetadata-server, openmetadata-ingestion | ~4–5 GB |
| `observability` | prometheus, grafana, cadvisor, exporters, filebeat, kibana | ~2–3 GB |

Máy dev: bật `core` + 1–2 profile đang làm. Môi trường dùng chung cho team: nên là 1 server ≥ 32 GB RAM, 8 vCPU, ≥ 200 GB SSD.

### Server dùng chung của nhóm (khảo sát 30/11/2026)

| Mục | Hiện trạng | Đánh giá |
|---|---|---|
| CPU | 8 vCPU (Skylake, 1 thread/core) | Vừa đủ. Spark worker giới hạn 3 core, Trino 2 core để không giành CPU của nhau |
| RAM | 43 GiB, swap 4 GiB | Bật được toàn bộ profile cùng lúc (~22 GB), còn dư |
| Đĩa | 279 GB, 1 phân vùng `/` (trống 253 GB) | Đủ giai đoạn 1. Docker chung phân vùng với OS ⇒ **bắt buộc** giới hạn log/retention |
| OS | Ubuntu 24.04.3, kernel 6.8, giờ UTC | Tốt. Giữ UTC cho server và Airflow; hiển thị giờ VN ở tầng UI |
| Docker | **Chưa cài**; user chưa có sudo/nhóm docker | Quản trị chạy `scripts/server/cai-docker.sh <user...>` |
| `vm.max_map_count` | 1048576 | Đã đủ cho Elasticsearch (≥ 262144) |
| `vm.swappiness` | 60 | Nên hạ về 10 cho Elasticsearch/Kafka (hỏi quản trị) |
| `ulimit -n` | 1024 | Không đổi máy; đặt `ulimits.nofile=65536` trong compose cho ES/Kafka/NiFi |
| Mạng | IP nội bộ 192.168.236.10, chỉ mở cổng 22; vào qua ssh (Tailscale) | Giao diện web mở bằng `ssh -L`; dồn về **1 reverse proxy** để mỗi người chỉ cần 1 tunnel |

## 6. Quy ước kỹ thuật

- Một repo, `docker-compose.yml` gốc dùng `include:` từng file trong `compose/`; cấu hình mỗi dịch vụ ở `services/<tên>/`.
- **Ghim phiên bản image** (không dùng `latest`); kiểm tương thích chéo Spark ↔ Iceberg runtime ↔ Trino ↔ Hive Metastore ↔ OpenMetadata ↔ Elasticsearch trước khi chốt.
- **Không dùng image Bitnami** (đã chuyển sang mô hình trả phí/legacy từ 2025) — dùng image chính chủ (`apache/kafka`, `apache/nifi`, `postgres`, ...).
- **MinIO**: bản community đã ngừng phát hành image dựng sẵn từ cuối 2025 → ghim bản phát hành cuối cùng, hoặc cân nhắc thay bằng SeaweedFS/Garage nếu cần cập nhật bảo mật. Chốt ở P0.
- Bí mật chỉ nằm trong `.env` (không commit); repo có `.env.example`. Không truyền mật khẩu trên dòng lệnh.
- Mọi dịch vụ có `healthcheck`, `depends_on: condition: service_healthy`, giới hạn `mem_limit`.
- Dữ liệu ở named volume; có lệnh `make down` (giữ dữ liệu) và `make clean` (xoá sạch) tách biệt.
- Các bài học vận hành đưa vào cấu hình mặc định ngay từ đầu:
  - Kafka: đặt `retention.bytes` + `retention.ms` hợp lý — retention chỉ theo thời gian dài dễ làm đầy đĩa broker.
  - NiFi: giới hạn content archive (`nifi.content.repository.archive.max.usage.percentage`, retention ngắn); repo NiFi đặt trên volume thật, không symlink.
  - Elasticsearch: ILM xoá log cũ; Prometheus: `--storage.tsdb.retention.time`.
  - Docker: giới hạn kích thước log container (`max-size`, `max-file`).

## 7. Lộ trình triển khai

Mỗi bước có **tiêu chí xong** — kiểm được bằng lệnh/script trong `scripts/`.

| Bước | Nội dung | Tiêu chí xong |
|---|---|---|
| **P0 Nền tảng** | Khung repo, `.env.example`, Makefile, network, postgres (init tạo DB+role), redis, minio (+ tạo bucket) | `make up-core` lên healthy; mỗi app login được DB của mình; thấy bucket |
| **P1 Lakehouse lõi** | hive-metastore, trino (catalog `iceberg`), spark master/worker có Iceberg runtime | Spark tạo bảng Iceberg → Trino đọc được, dữ liệu nằm trên MinIO |
| **P2 Điều phối + biến đổi** | Airflow (LocalExecutor, image tự build có providers Spark/Trino + dbt-trino), khung dự án dbt bronze/silver/gold, 1 DAG mẫu | DAG mẫu chạy Spark nạp bronze → dbt build silver/gold thành công |
| **P3 Ingest** | Kafka KRaft + Kafka UI, NiFi 2.x, DB nguồn mẫu, bảng `ctl.ingest_config`, 2 luồng mẫu (Kafka→MinIO, DB→MinIO) | Producer mẫu đẩy topic → file xuất hiện ở `bronze-raw` → DAG nạp vào Iceberg |
| **P4 BI** | Superset kết nối Trino, 1 dashboard mẫu trên gold | Mở dashboard có số |
| **P5 Catalog** | Elasticsearch, OpenMetadata server + ingestion; connector Trino, Kafka, NiFi, Airflow, Superset | Thấy bảng bronze/silver/gold + lineage trong OpenMetadata |
| **P6 Quan sát** | Prometheus (cadvisor, postgres/kafka/es exporter, metrics NiFi/Trino/MinIO/Airflow statsd), Grafana dashboard, Filebeat → ES, Kibana | Dashboard tổng thể có dữ liệu; tìm được log của mọi container trong Kibana |

P0–P2 là xương sống, cần làm trước để team (luu_ly, thu_hien) bắt đầu viết luồng. P3 có thể làm song song với P2. P5, P6 có thể làm song song sau P1.

## 8. Để giai đoạn 2 (nâng cấp)

- Tách Elasticsearch logging khỏi OpenMetadata; cân nhắc OpenSearch.
- Kafka 3 broker + Schema Registry; CDC bằng Debezium thay cho NiFi polling DB.
- NiFi cluster; Airflow CeleryExecutor (dùng Redis chung) hoặc chuyển K8s.
- Iceberg REST catalog thay Hive Metastore; bảo trì bảng (compaction, expire snapshots) định kỳ.
- SSO (Keycloak), TLS, quản lý bí mật (Vault), phân quyền Trino/MinIO.
- Sao lưu PG + metadata, kiểm khôi phục định kỳ.
- Chuyển từ Compose sang Kubernetes nếu cần mở rộng.

## 9. Câu hỏi cần chốt

1. ~~Hệ thống chạy ở đâu?~~ **Đã chốt:** server chung của nhóm (xem mục 5).
2. "Serving system" cụ thể là gì? (xuan_kien)
3. Metadata-driven: bảng điều khiển trong PG (đề xuất) hay đọc trực tiếp từ OpenMetadata?
4. DBMS nguồn mẫu là loại gì (PostgreSQL/MySQL/Oracle/SQL Server)? Để dựng container giả lập + driver cho NiFi.
