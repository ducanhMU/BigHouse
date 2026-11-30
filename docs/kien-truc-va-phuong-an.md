# Đánh giá kiến trúc & phương án triển khai (giai đoạn 1)

> Mục tiêu giai đoạn 1: **dựng đủ hạ tầng để chạy được luồng end-to-end** trên Docker Compose, để team bắt đầu thiết kế & vận hành luồng dữ liệu. HA, bảo mật đầy đủ, hiệu năng: để giai đoạn 2.

## 1. Kiến trúc theo hình phác ban đầu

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

1. **Thiếu Iceberg catalog.** Iceberg cần một catalog để Spark, Trino, OpenMetadata cùng nhìn thấy một bộ bảng. → Chọn **Lakekeeper** (Iceberg REST catalog, dùng PostgreSQL chung), dự phòng Hive Metastore. Xem [QĐ-001](quyet-dinh/001-iceberg-catalog-lakekeeper.md).
2. **Thiếu query engine cho Superset/serving.** Superset không đọc trực tiếp Iceberg trên MinIO; Spark không phải engine tốt cho truy vấn tương tác. → **Thêm Trino**: Superset → Trino → Iceberg; dbt cũng chạy qua Trino (`dbt-trino`) nên không cần Spark Thrift Server.
3. **NiFi ghi thẳng Iceberg là điểm rủi ro.** Bộ processor Iceberg của NiFi 2.x phụ thuộc phiên bản và catalog. → NiFi chỉ **đổ dữ liệu thô vào MinIO** (`s3://bronze-raw/...`, JSON/Parquet/Avro), sau đó **Spark (Airflow lên lịch)** nạp vào bảng Iceberg bronze. Hai khối tách rời, lỗi bên nào sửa bên đó.
4. **"Metadata-driven" cần định nghĩa cụ thể.** OpenMetadata là catalog, nó không tự đẩy cấu hình xuống NiFi. Có hai cách:
   - NiFi đọc danh sách bảng/topic từ **bảng điều khiển trong PostgreSQL** (`ctl.ingest_config`), OpenMetadata chỉ làm catalog + lineage; hoặc
   - NiFi gọi API OpenMetadata (lọc theo tag/custom property) để lấy danh sách cần kéo.
   Giai đoạn 1 khuyến nghị **cách đầu** (đơn giản, dễ debug), đồng bộ dần sang OpenMetadata sau.
5. **"Serving system" chưa rõ là gì** (API phục vụ dữ liệu gold? cổng truy vấn? trang tổng hợp vận hành?). Cần xuan_kien chốt. Tạm hiểu: lớp phục vụ = Trino (SQL) + Grafana/Kibana (vận hành).
6. **Logging cần thêm bộ thu gom** — Elasticsearch chỉ là kho; cần Filebeat/Fluent Bit đọc log container + Kibana để xem.
7. **Thiếu Kafka UI / Schema Registry** — giai đoạn 1 chỉ cần Kafka UI để debug; Schema Registry để giai đoạn 2.
8. **Thiếu lối vào giao diện web** — server chỉ mở cổng ssh. → Một **reverse proxy** (Caddy/Traefik) gom mọi UI về một cổng, mỗi người mở một `ssh -L`.

## 3. Kiến trúc đề xuất

### 3.1 Luồng dữ liệu

```mermaid
flowchart LR
  subgraph SRC["Nguồn · thu_hien, luu_ly"]
    P["Producers 01..n"]
    DB[("DBMS nguồn")]
  end

  subgraph ING["Ingest · duc_anh"]
    K["Kafka<br/>KRaft"]
    N["NiFi 2.x"]
    CTL[("ctl.ingest_config<br/>PostgreSQL")]
  end

  subgraph LH["Lakehouse · luu_ly, thu_hien"]
    RAW[("MinIO<br/>s3://bronze-raw<br/>file thô")]
    SP["Spark<br/>nạp bronze"]
    subgraph ICE["Iceberg trên MinIO"]
      B["bronze"] --> S["silver"] --> G["gold"]
    end
    LK["Lakekeeper<br/>Iceberg REST catalog"]
    TR["Trino<br/>query engine"]
    DBT["dbt-trino<br/>silver, gold"]
    AF["Airflow<br/>điều phối"]
  end

  subgraph SRV["Phục vụ"]
    SS["Superset"]
    SV["Serving system<br/>xuan_kien chốt"]
  end

  OM["OpenMetadata<br/>catalog + lineage"]

  P -->|streaming| K --> N
  DB -->|batch JDBC| N
  CTL -.->|cấu hình luồng| N
  N -->|ghi file| RAW
  RAW --> SP -->|ghi bảng| B
  DBT -->|SQL| TR
  TR <-->|đọc / ghi| ICE
  SP -.->|metadata bảng| LK
  TR -.->|metadata bảng| LK
  AF -.->|lên lịch| SP
  AF -.->|lên lịch| DBT
  TR --> SS
  TR --> SV
  OM -.->|quét metadata, lineage| TR
  OM -.-> K
  OM -.-> N
  OM -.-> AF
  OM -.-> SS
```

Nét liền: dữ liệu đi qua. Nét đứt: điều khiển / metadata.

### 3.2 Hạ tầng dùng chung và vận hành

```mermaid
flowchart LR
  subgraph APPS["Ứng dụng"]
    AF["Airflow"]
    SS["Superset"]
    LK["Lakekeeper"]
    OMS["OpenMetadata server"]
    OMI["OpenMetadata ingestion<br/>Airflow riêng"]
    N["NiFi"]
    SP["Spark / Trino"]
  end

  subgraph SHARED["Hạ tầng dùng chung"]
    PG[("PostgreSQL<br/>1 DB + 1 role mỗi app")]
    ES[("Elasticsearch<br/>index OM + logs-*")]
    RD[("Redis<br/>cache Superset")]
    M[("MinIO<br/>bucket + key riêng")]
  end

  subgraph OBS["Vận hành · xuan_kien"]
    PR["Prometheus"] --> GF["Grafana"]
    FB["Filebeat"]
    KB["Kibana"]
  end

  AF --> PG
  SS --> PG
  LK --> PG
  OMS --> PG
  OMI --> PG
  N -->|đọc ctl| PG
  OMS --> ES
  SS --> RD
  SP --> M
  N --> M
  PR -.->|scrape metrics| APPS
  PR -.->|scrape metrics| SHARED
  FB -.->|log mọi container| ES
  ES --> KB
```

### 3.3 Truy cập giao diện

```mermaid
flowchart LR
  U["Thành viên<br/>laptop"] -->|"ssh -L 8080:localhost:80"| SSH["Server nhóm<br/>chỉ mở cổng ssh"]
  SSH --> RP["Reverse proxy<br/>cổng 80, chỉ nghe localhost"]
  RP --> UI1["airflow.localhost"]
  RP --> UI2["nifi.localhost"]
  RP --> UI3["superset.localhost"]
  RP --> UI4["grafana / kibana / minio / trino / kafka-ui / openmetadata .localhost"]
```

Trình duyệt tự trỏ `*.localhost` về máy mình, nên mỗi người chỉ cần một tunnel là mở được mọi UI theo tên miền con, không phải nhớ từng cổng.

## 4. Dùng chung (reuse) thành phần

| Thành phần | Dùng chung cho | Giai đoạn 1 | Lưu ý / khi nào tách |
|---|---|---|---|
| **PostgreSQL** (1 instance) | Airflow, Superset, Lakekeeper, OpenMetadata, Airflow riêng của OpenMetadata ingestion, bảng điều khiển `ctl` | **Dùng chung** — mỗi ứng dụng **1 database + 1 role riêng**, không dùng chung user | Tách khi tải lớn hoặc cần HA. Không dùng PG này làm "nguồn DBMS" giả lập — nguồn đặt ở container riêng để không lẫn |
| **Elasticsearch** (1 node) | Search index của OpenMetadata + logging | **Dùng chung được** — OpenMetadata dùng index riêng, log dùng `logs-*` có ILM xoá sau N ngày | Rủi ro: log dồn đầy đĩa/heap làm OpenMetadata chậm theo. **Tách đầu tiên ở giai đoạn 2** |
| **Redis** | Superset cache; Airflow nếu sau này chuyển CeleryExecutor | Dùng chung, mỗi app 1 DB index | Giai đoạn 1 Airflow dùng LocalExecutor, chưa cần Redis |
| **MinIO** | Lakehouse (bronze/silver/gold), NiFi landing, Spark/Trino, backup | Dùng chung, **bucket + access key riêng** cho từng dịch vụ | — |
| **Prometheus/Grafana** | Toàn bộ | Dùng chung | — |

Kết luận: **PostgreSQL và Elasticsearch đều dùng chung được ở giai đoạn 1**, miễn là tách theo database/role/index và có giới hạn dung lượng. Ngoại lệ: OpenMetadata ingestion là một Airflow riêng (đi kèm image của OpenMetadata), **không** gộp vào Airflow của lakehouse vì xung đột thư viện; nhưng DB của nó vẫn nằm trên PG chung.

## 5. Phân nhóm dịch vụ & tài nguyên

Toàn bộ chạy ~ 18–22 GB RAM. Chia Compose **profiles** để bật theo nhu cầu (trên server chung thì bật hết; profile hữu ích khi chạy thử trên laptop):

| Profile | Dịch vụ | RAM ước tính |
|---|---|---|
| `core` | postgres, redis, minio (+ khởi tạo bucket), lakekeeper (+ init), trino, reverse proxy | ~3 GB |
| `processing` | spark-master, spark-worker, airflow (api-server, scheduler, dag-processor, triggerer) | ~5 GB |
| `ingest` | kafka (KRaft, 1 broker), kafka-ui, nifi, DB nguồn mẫu | ~4 GB |
| `bi` | superset | ~1 GB |
| `catalog` | elasticsearch, openmetadata-server, openmetadata-ingestion | ~4–5 GB |
| `observability` | prometheus, grafana, cadvisor, exporters, filebeat, kibana | ~2–3 GB |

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
| Mạng | IP nội bộ, chỉ mở cổng 22; vào qua ssh (Tailscale) | Giao diện web mở bằng `ssh -L` qua reverse proxy (mục 3.3) |

## 6. Quy ước kỹ thuật

- Một repo, `docker-compose.yml` gốc dùng `include:` từng file trong `compose/`; cấu hình mỗi dịch vụ ở `services/<tên>/`.
- **Ghim phiên bản image** (không dùng `latest`); kiểm tương thích chéo Spark ↔ Iceberg runtime ↔ Trino ↔ Lakekeeper ↔ OpenMetadata ↔ Elasticsearch trước khi chốt.
- **Không dùng image Bitnami** (đã chuyển sang mô hình trả phí/legacy từ 2025) — dùng image chính chủ (`apache/kafka`, `apache/nifi`, `postgres`, ...).
- **MinIO**: bản community đã ngừng phát hành image dựng sẵn từ cuối 2025 → ghim bản phát hành cuối cùng, hoặc cân nhắc thay bằng SeaweedFS/Garage nếu cần cập nhật bảo mật. Chốt ở P0.
- Bí mật chỉ nằm trong `.env` (không commit); repo có `.env.example`. Không truyền mật khẩu trên dòng lệnh.
- Mọi dịch vụ có `healthcheck`, `depends_on: condition: service_healthy`, giới hạn `mem_limit`.
- Cổng các dịch vụ chỉ bind `127.0.0.1` trên server; ra ngoài duy nhất qua reverse proxy + ssh tunnel.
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
| **P0 Nền tảng** | Khung repo, `.env.example`, Makefile, network, postgres (init tạo DB+role), redis, minio (+ tạo bucket), reverse proxy | `make up-core` lên healthy; mỗi app login được DB của mình; thấy bucket |
| **P1 Lakehouse lõi** | lakekeeper (+ init bootstrap/warehouse), trino (catalog `iceberg` kiểu REST), spark master/worker có Iceberg runtime | Đạt 4 tiêu chí trong [QĐ-001](quyet-dinh/001-iceberg-catalog-lakekeeper.md) |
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
- Lakekeeper bật OIDC + OpenFGA, vended credentials; bảo trì bảng Iceberg (compaction, expire snapshots) định kỳ.
- SSO (Keycloak) cho mọi UI, TLS, quản lý bí mật (Vault), phân quyền Trino/MinIO.
- Sao lưu PG (gồm DB `lakekeeper` + khoá mã hoá) và kiểm khôi phục định kỳ.
- Chuyển từ Compose sang Kubernetes nếu cần mở rộng.

## 9. Câu hỏi cần chốt

1. ~~Hệ thống chạy ở đâu?~~ **Đã chốt:** server chung của nhóm (xem mục 5).
2. "Serving system" cụ thể là gì? (xuan_kien)
3. Metadata-driven: bảng điều khiển trong PG (đề xuất) hay đọc trực tiếp từ OpenMetadata?
4. DBMS nguồn mẫu là loại gì (PostgreSQL/MySQL/Oracle/SQL Server)? Để dựng container giả lập + driver cho NiFi.
