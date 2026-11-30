# Đánh giá kiến trúc & phương án triển khai (giai đoạn 1)

> Mục tiêu giai đoạn 1: **dựng đủ hạ tầng để chạy được luồng end-to-end** trên Docker Compose, để team bắt đầu thiết kế & vận hành luồng dữ liệu. HA, bảo mật đầy đủ, hiệu năng: để giai đoạn 2.
>
> Phạm vi của repo này: **hạ tầng** (duc_anh). Luồng dữ liệu, mô hình dbt, dashboard, chatbot do các thành viên phụ trách tự làm trên hạ tầng này.

## 1. Kiến trúc theo hình phác ban đầu

| Khối | Thành phần | Người phụ trách |
|---|---|---|
| Nguồn | producer 01..n (streaming), DBMS (batch, dữ liệu (bán) cấu trúc) | thu_hien, luu_ly |
| Ingest | Kafka → NiFi (streaming), DBMS → NiFi (batch), OpenMetadata điều khiển luồng (metadata-driven) | duc_anh |
| Lakehouse | MinIO + Iceberg + Spark + dbt, Airflow điều phối, bronze → silver → gold | luu_ly, thu_hien |
| BI | Superset | luu_ly, thu_hien |
| Vận hành / phục vụ | Prometheus + Grafana (metrics), Elasticsearch (logging), serving system (chatbot multi-agent) | xuan_kien |

## 2. Các quyết định chính

| # | Vấn đề | Quyết định | Chi tiết |
|---|---|---|---|
| 1 | Thiếu Iceberg catalog | **Lakekeeper** (Iceberg REST, dùng PG chung); dự phòng Hive Metastore | [QĐ-001](quyet-dinh/001-iceberg-catalog-lakekeeper.md) |
| 2 | Thiếu query engine cho Superset/chatbot | **Trino**; dbt chạy qua Trino (`dbt-trino`) | mục 2.1 |
| 3 | Spark và Trino | **Chạy song song, chia vai**: Spark xử lý nặng (bronze→silver, bảo trì bảng, backfill, ML), Trino truy vấn (dbt gold, Superset, chatbot) | mục 2.1, [QĐ-005](quyet-dinh/005-spark-va-trino-chia-vai.md) |
| 4 | NiFi ghi thế nào | **Ghi thẳng Iceberg bronze** (`PutIcebergRecord`); POC trước, dự phòng ghi file thô + Spark | [QĐ-002](quyet-dinh/002-nifi-ghi-thang-iceberg.md) |
| 5 | "Metadata-driven" | Theo mẫu cụm tham chiếu: **tag + custom property trên OpenMetadata**, NiFi đọc qua REST API | [QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md) |
| 6 | Serving system | **Chatbot multi-agent theo vai trò**; hạ tầng cấp điểm truy cập chỉ đọc theo vai trò | mục 3.4 |
| 7 | Giám sát | Prometheus + Grafana + Filebeat **trong core**, theo dõi hiệu năng job; Grafana xem cả log (không dùng Kibana) | [thiết kế §15](thiet-ke-ha-tang-core.md) |
| 8 | Lối vào UI | Giai đoạn 1: **cổng 127.0.0.1 + ssh tunnel** (file `~/.ssh/config` mẫu). Giai đoạn 2: Traefik + SSO Keycloak. Không dùng Knox | mục 3.3, [QĐ-004](quyet-dinh/004-cong-giao-dien-reverse-proxy.md) |

### 2.1 Spark và Trino

Dữ liệu chỉ có một bản (Iceberg trên MinIO, đăng ký ở Lakekeeper), nên mình chọn engine theo loại tải: **Spark lo phần ghi nặng, Trino lo phần đọc nhanh**.

- **Spark:** bronze → silver (làm sạch, dedupe, `MERGE` CDC, join lớn), bảo trì bảng Iceberg, backfill, ML.
- **Trino:** silver → gold bằng dbt-trino, Superset, SQL ad-hoc, chatbot, OpenMetadata quét.

Lập luận đầy đủ ở [QĐ-005](quyet-dinh/005-spark-va-trino-chia-vai.md).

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
  end

  OM["OpenMetadata<br/>tag + custom property<br/>catalog, lineage"]

  subgraph LH["Lakehouse · luu_ly, thu_hien"]
    LK["Lakekeeper<br/>Iceberg REST catalog"]
    subgraph ICE["Iceberg trên MinIO"]
      B["bronze"] --> S["silver"] --> G["gold"]
    end
    TR["Trino<br/>query engine"]
    DBT["dbt-trino"]
    AF["Airflow"]
    SP["Spark<br/>bronze→silver, bảo trì"]
  end

  subgraph SRV["Phục vụ"]
    SS["Superset"]
    SV["Chatbot multi-agent<br/>xuan_kien"]
  end

  P -->|streaming| K --> N
  DB -->|batch JDBC| N
  OM -.->|danh sách bảng, cách nạp| N
  N -->|PutIcebergRecord| B
  N -.->|Dataset event| AF
  AF -.->|lên lịch| DBT
  AF -.->|bảo trì bảng| TR
  AF -.->|SparkSubmit| SP
  DBT -->|SQL| TR
  TR <-->|đọc / ghi| ICE
  SP <-->|MERGE, compaction| ICE
  N -.->|metadata bảng| LK
  TR -.->|metadata bảng| LK
  TR --> SS
  TR --> SV
  OM -.->|quét metadata, lineage| TR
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
    SV["Chatbot"]
    TR["Trino / Spark"]
  end

  subgraph SHARED["Hạ tầng dùng chung"]
    PG[("PostgreSQL + pgvector<br/>1 DB + 1 role mỗi app")]
    ES[("Elasticsearch<br/>index OM + logs-*")]
    RD[("Redis")]
    M[("MinIO<br/>bucket + key riêng")]
  end

  subgraph OBS["Vận hành · xuan_kien"]
    PR["Prometheus"] --> GF["Grafana"]
    FB["Filebeat"]
  end

  AF --> PG
  SS --> PG
  LK --> PG
  OMS --> PG
  OMI --> PG
  N -->|checkpoint| PG
  SV -->|lịch sử chat, vector| PG
  OMS --> ES
  SS --> RD
  TR --> M
  LK -->|cấp credential| M
  PR -.->|scrape metrics| APPS
  PR -.->|scrape metrics| SHARED
  FB -.->|log mọi container| ES
  GF -->|xem log| ES
```

### 3.3 Truy cập giao diện

Giai đoạn 1: mỗi UI mở một cổng trên `127.0.0.1` của server. Mỗi người dán file `~/.ssh/config` mẫu (khai `LocalForward` cho các cổng), sau đó chỉ cần `ssh lakehouse` rồi mở `http://localhost:<cổng>`. Bảng cổng ở [thiết kế §4](thiet-ke-ha-tang-core.md).

Giai đoạn 2: thêm Traefik và SSO Keycloak. Không dùng Apache Knox ([QĐ-004](quyet-dinh/004-cong-giao-dien-reverse-proxy.md)).

### 3.4 Serving system — chatbot multi-agent theo vai trò

Chatbot do xuan_kien thiết kế, **tự lo guardrail và phân quyền theo người dùng**. Mỗi vai trò người hỏi được phục vụ bởi một agent, mỗi agent gọi vào đúng hệ thống của mình:

```mermaid
flowchart LR
  U1["BA / DA / DS<br/>hỏi về dữ liệu"] --> CB
  U2["Quản trị<br/>hỏi về hệ thống, job"] --> CB
  U3["Người dùng thường<br/>hỏi về xu hướng"] --> CB
  CB["Chatbot multi-agent<br/>guardrail + phân quyền<br/>(xuan_kien)"]
  CB -->|"agent catalog · MCP"| OM["OpenMetadata"]
  CB -->|"agent vận hành"| OPS["Prometheus · Elasticsearch (log)<br/>Airflow API · Trino catalog ops"]
  CB -->|"agent dữ liệu"| SS["Superset API<br/>(dataset đã duyệt)"]
  CB -.->|"dự phòng: SQL trên gold"| TR["Trino"]
  CB -->|"lịch sử, vector"| PG[("PostgreSQL<br/>DB serving")]
```

Hạ tầng cấp **một tài khoản chỉ đọc cho mỗi agent**, không dùng chung một tài khoản. Nhờ vậy, dù guardrail của chatbot có lọt, agent của vai trò này cũng không với tới được dữ liệu của vai trò khác. Hệ thống tự chặn.

| Agent | Hệ thống | Tài khoản | Quyền |
|---|---|---|---|
| Catalog (BA/DA/DS) | OpenMetadata (MCP có sẵn) | bot `serving-catalog-bot` | Data Consumer: xem metadata, lineage, mô tả |
| Vận hành (quản trị) | Prometheus | — | API vốn chỉ đọc, chỉ gọi trong network |
| | Elasticsearch | `serving_ops` | Đọc `logs-*` |
| | Airflow REST API | `serving_ops` | Viewer: trạng thái DAG run, task |
| | Trino catalog `ops` (đọc bảng `ingest_log`, checkpoint trong DB `nifi`) | `serving_ops` | `SELECT` catalog `ops` |
| Dữ liệu (người dùng thường) | Superset API | `serving_user` | Gamma, chỉ các dataset/dashboard được chia sẻ; lọc dòng (row level security) nếu cần |
| | Trino (dự phòng) | `serving_user` | Chỉ `SELECT` `gold` |
| Chung | PostgreSQL | `serving` | Đọc/ghi riêng DB `serving` |

Đề xuất agent dữ liệu **đi qua Superset trước**: dataset và chart đã được duyệt, số khớp với dashboard người dùng đang xem, và Superset có sẵn phân quyền theo dòng. Để LLM tự viết SQL thẳng vào Trino thì linh hoạt hơn nhưng dễ ra số sai, nên chỉ dùng làm dự phòng, giới hạn trong `gold`.

Trino bật xác thực mật khẩu ngay từ B1. Không xác thực thì Trino tin mọi tên user client tự khai, các quyền ở trên sẽ vô nghĩa.

Danh tính người dùng thật (SSO Keycloak, truyền tới từng hệ thống) để giai đoạn 2. Giai đoạn 1, chatbot tự ánh xạ người dùng sang vai trò.

### 3.5 OpenMetadata nối vào đâu

```mermaid
flowchart LR
  subgraph PULL["OM ingestion kéo metadata từ"]
    SRCDB[("DB nguồn")]
    TR["Trino<br/>bảng bronze/silver/gold"]
    KF["Kafka<br/>topic"]
    NF["NiFi<br/>luồng"]
    AF["Airflow<br/>DAG"]
    SS["Superset<br/>dashboard"]
    DBT["dbt<br/>manifest → lineage"]
  end
  OM["OpenMetadata"]
  SRCDB --> OM
  TR --> OM
  KF -.-> OM
  NF -.-> OM
  AF -.-> OM
  SS -.-> OM
  DBT -.-> OM
  OM -->|"danh sách bảng cần nạp<br/>(tag + custom property)"| NFR["NiFi"]
  NFR -->|"kết quả nạp<br/>(Activity Feed)"| OM
  OM -->|MCP, chỉ đọc| CB["Chatbot"]
  OM --> PG[("PostgreSQL<br/>openmetadata, om_airflow")]
  OM --> ES[("Elasticsearch")]
```

| OM làm gì | Thiếu OM thì sao |
|---|---|
| **Bộ điều khiển ingestion**: tag và custom property trên bảng nguồn quyết định bảng nào được nạp, nạp thế nào ([QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md)) | Phải tự dựng bảng điều khiển trong PG và giao diện để sửa nó |
| **Catalog + lineage** cho cả nhóm: nguồn → bronze → silver → gold → dashboard | Mỗi người phải hỏi nhau bảng nào ở đâu, từ đâu ra |
| **Nguồn tri thức cho chatbot** qua MCP: bảng nào có gì, ý nghĩa cột, ai sở hữu | Agent catalog không có gì để đọc |

**Giữ OM**, nhưng giai đoạn 1 chỉ bật những connector cần thiết:
- **Bắt buộc:** DB nguồn (để gắn tag điều khiển luồng nạp) và Trino (bảng lakehouse).
- **Thêm khi luồng chạy:** Kafka, NiFi, Airflow, Superset, dbt (lineage).
- **Không bật:** profiler, data quality (chạy truy vấn thật lên nguồn).

Chi phí khoảng 4 GB RAM cho OM server + Airflow ingestion, cộng ES (dùng chung với log).

**Rủi ro khi đặt OM làm bộ điều khiển:** OM chết thì NiFi không lấy được danh sách bảng, ingestion dừng theo.
⇒ Mỗi lần đọc OM thành công, NiFi ghi **bản chụp cấu hình** vào PG (`nifi.ingest_config_snapshot`). Lần sau OM không trả lời thì dùng bản chụp gần nhất và ghi cảnh báo vào `ingest_log`. Như vậy OM trục trặc không làm dừng việc nạp dữ liệu.

## 4. Dùng chung (reuse) thành phần

| Thành phần | Dùng chung cho | Giai đoạn 1 | Lưu ý / khi nào tách |
|---|---|---|---|
| **PostgreSQL** (1 instance, image có pgvector) | Airflow, Superset, Lakekeeper, OpenMetadata, Airflow của OM ingestion, NiFi checkpoint, chatbot | **Dùng chung** — mỗi ứng dụng **1 database + 1 role riêng**, có `CONNECTION LIMIT` | Tách khi tải lớn hoặc cần HA. DB nguồn mẫu đặt ở container riêng để không lẫn |
| **Elasticsearch** (1 node) | Search index của OpenMetadata + logging + chatbot đọc log | **Dùng chung được** — OM dùng index riêng, log `logs-*` có ILM xoá sau N ngày, user theo vai trò | Rủi ro: log dồn đầy đĩa/heap làm OM chậm theo. **Tách đầu tiên ở giai đoạn 2** |
| **Redis** | Superset cache; Airflow nếu sau này chuyển CeleryExecutor; chatbot nếu cần hàng đợi | Dùng chung, mỗi app 1 DB index | — |
| **MinIO** | Iceberg warehouse, Spark, backup | Dùng chung, **bucket + access key riêng**; Lakekeeper cấp credential tạm (STS) cho NiFi/Trino | — |
| **Prometheus/Grafana** | Toàn bộ + chatbot | Dùng chung | — |

Ngoại lệ không gộp: Airflow của OpenMetadata ingestion là **một Airflow riêng** (đi kèm image OM), không cài vào Airflow của lakehouse vì xung đột thư viện. DB của nó vẫn nằm trên PG chung.

## 5. Phân nhóm dịch vụ & tài nguyên

Danh sách dịch vụ, nhóm (profile), trần RAM/CPU và giới hạn đĩa: xem [thiết kế hạ tầng core §2, §16](thiet-ke-ha-tang-core.md). Tổng trần khoảng 35 GB / 43 GB.

### Server dùng chung của nhóm (khảo sát 30/11/2026)

| Mục | Hiện trạng | Đánh giá |
|---|---|---|
| CPU | 8 vCPU (Skylake, 1 thread/core) | Vừa đủ. Spark worker giới hạn 3 core, Trino 2 core để không giành CPU của nhau |
| RAM | 43 GiB, swap 4 GiB | Bật được toàn bộ profile cùng lúc, còn dư |
| Đĩa | 279 GB, 1 phân vùng `/` (trống 253 GB) | Đủ giai đoạn 1. Docker chung phân vùng với OS ⇒ **bắt buộc** giới hạn log/retention |
| OS | Ubuntu 24.04.3, kernel 6.8, giờ UTC | Tốt. Giữ UTC cho server và Airflow; hiển thị giờ VN ở tầng UI |
| GPU | Không có | LLM của chatbot gọi API bên ngoài |
| Docker | **Chưa cài**; user chưa có sudo/nhóm docker | Quản trị chạy `scripts/server/cai-docker.sh <user...>` |
| `vm.max_map_count` | 1048576 | Đã đủ cho Elasticsearch (≥ 262144) |
| `vm.swappiness` | 60 | Nên hạ về 10 cho Elasticsearch/Kafka (hỏi quản trị) |
| `ulimit -n` | 1024 | Không đổi máy; đặt `ulimits.nofile=65536` trong compose cho ES/Kafka/NiFi |
| Mạng | IP nội bộ, chỉ mở cổng 22; vào qua ssh (Tailscale) | Giao diện web mở bằng ssh tunnel (mục 3.3) |

## 6. Quy ước kỹ thuật

- Một repo, `docker-compose.yml` gốc dùng `include:` từng file trong `compose/`; cấu hình mỗi dịch vụ ở `services/<tên>/`.
- **Ghim phiên bản image** (không dùng `latest`); kiểm tương thích chéo NiFi ↔ Lakekeeper ↔ Trino ↔ Spark/Iceberg runtime ↔ OpenMetadata ↔ Elasticsearch trước khi chốt.
- **Không dùng image Bitnami** (đã chuyển sang mô hình trả phí/legacy từ 2025) — dùng image chính chủ (`apache/kafka`, `apache/nifi`, `postgres`/`pgvector`, ...).
- **Object storage**: image MinIO community đã ngừng phát hành, repo đã archive → dùng **Silo** (fork được duy trì), dự phòng SeaweedFS ([QĐ-006](quyet-dinh/006-object-storage-silo.md)). Tên "MinIO" trong các sơ đồ hiểu là object storage S3 này.
- Bí mật chỉ nằm trong `.env` (không commit); repo có `.env.example`. Không truyền mật khẩu trên dòng lệnh. Khoá mã hoá (Lakekeeper, Fernet của OM, khoá ký JWT của OM) **tự sinh riêng**, không dùng giá trị mặc định trong compose mẫu, và phải sao lưu.
- Mọi dịch vụ có `healthcheck`, `depends_on: condition: service_healthy`, giới hạn `mem_limit`.
- Cổng các dịch vụ chỉ bind `127.0.0.1` trên server; ra ngoài duy nhất qua ssh tunnel.
- Dữ liệu ở named volume; có lệnh `make down` (giữ dữ liệu) và `make clean` (xoá sạch) tách biệt.
- Các bài học vận hành đưa vào cấu hình mặc định ngay từ đầu:
  - Kafka: đặt `retention.bytes` + `retention.ms` hợp lý — retention chỉ theo thời gian dài dễ làm đầy đĩa broker.
  - NiFi: giới hạn content archive (`nifi.content.repository.archive.max.usage.percentage`, retention ngắn); repo NiFi trên volume thật, không symlink; back-pressure thật; heap giới hạn rõ.
  - OpenMetadata: chỉ bật metadata ingestion; profiler/data quality chạy truy vấn thật lên nguồn — chỉ bật có chủ đích.
  - Elasticsearch: ILM xoá log cũ; Prometheus: `--storage.tsdb.retention.time`.
  - Docker: giới hạn kích thước log container (`max-size`, `max-file`).

## 7. Lộ trình triển khai

Hạ tầng core giai đoạn 1 build theo các bước B0–B6, mỗi bước có bài kiểm riêng. Chi tiết ở [thiết kế hạ tầng core §20](thiet-ke-ha-tang-core.md):

| Bước | Nội dung |
|---|---|
| B0 | Nền |
| B1 | Lakekeeper + Trino + Spark |
| B2 | Giám sát |
| B3 | Airflow + dbt |
| B4 | Kafka + NiFi |
| B5 | Superset |
| B6 | OpenMetadata |

Sau core:
- **Luồng thật:** nguồn → Kafka/NiFi → bronze, metadata-driven qua OpenMetadata ([QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md)). Chốt sau buổi họp 01/12.
- **Hạ tầng cho chatbot:** user/role chỉ đọc theo vai trò trên Trino, OM (bot + MCP) và ES; DB `serving` + pgvector (mục 3.4).

## 8. Để giai đoạn 2 (nâng cấp)

- Tách Elasticsearch logging khỏi OpenMetadata; cân nhắc OpenSearch.
- SSO (Keycloak) cho mọi UI và chatbot, truyền danh tính người dùng thật xuống Trino/OM/ES; Lakekeeper bật OIDC + OpenFGA.
- Kafka 3 broker + Schema Registry; CDC bằng Debezium thay cho NiFi polling DB.
- NiFi cluster; Airflow CeleryExecutor (dùng Redis chung) hoặc chuyển K8s.
- TLS, quản lý bí mật (Vault).
- Sao lưu PG (gồm DB `lakekeeper`, `openmetadata` + các khoá mã hoá) và kiểm khôi phục định kỳ.
- Spark: chuyển sang Spark Connect hoặc Kubernetes khi tải tăng.
- Chuyển từ Compose sang Kubernetes nếu cần mở rộng.

## 9. Câu hỏi cần chốt

1. ~~Hệ thống chạy ở đâu?~~ **Đã chốt:** server chung của nhóm (mục 5).
2. ~~"Serving system" là gì?~~ **Đã chốt:** chatbot multi-agent theo vai trò (mục 3.4). Còn cần xuan_kien chốt: danh sách vai trò, nhà cung cấp LLM.
3. ~~Metadata-driven làm thế nào?~~ **Đã chốt:** theo OpenMetadata ([QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md)).
4. DBMS nguồn mẫu là loại gì (PostgreSQL/MySQL/Oracle/SQL Server)? Để dựng container giả lập + driver cho NiFi.

## 10. Rà soát kiến trúc đề xuất — điểm cần cân nhắc (30/11/2026)

| # | Điểm | Vì sao đáng lo | Xử lý |
|---|---|---|---|
| 1 | **Chuỗi NiFi → Lakekeeper (vended credentials) → Silo (STS)** | Ba thành phần còn mới nối với nhau. Đây là chỗ dễ gãy nhất của cả kiến trúc (bug endpoint S3 của NiFi, STS của fork) | **Làm POC ngay ở B1** bằng một container NiFi tạm, không đợi đến B4. Gãy thì biết sớm để chuyển sang phương án dự phòng (QĐ-002, QĐ-006) |
| 2 | **PostgreSQL là điểm chết chung** | PG dừng ⇒ Lakekeeper dừng (mất toàn bộ catalog Iceberg), Airflow, Superset, OM dừng theo | Chấp nhận ở giai đoạn 1. Bù lại: `restart: unless-stopped`, healthcheck, dump hằng ngày. HA (Patroni) để giai đoạn 2 |
| 3 | **Sao lưu nằm cùng máy thì không phải sao lưu** | Bucket `backup` nằm chung đĩa với dữ liệu: hỏng đĩa hay mất server là mất cả hai | ✅ Đã chốt: **rclone đẩy ra cloud**, có mã hoá ([thiết kế §17.1](thiet-ke-ha-tang-core.md)) |
| 4 | **Dung lượng đĩa** | 253 GB trống, dùng chung cho OS, image (~30–40 GB), Iceberg, Kafka, ES. Dữ liệu thật chưa biết là bao nhiêu | Ước lượng sau khi chốt dữ liệu: dung lượng nguồn × số bản (bronze + silver + gold + snapshot). Vượt ~150 GB thì xin thêm đĩa. 🗣 |
| 5 | **Môi trường dùng chung, dễ dẫm chân nhau** | Một người `make clean` là mất dữ liệu cả nhóm; job nặng của một người làm chậm người khác | ✅ duc_anh đề xuất bộ quy tắc: [quy-tac-dung-chung.md](quy-tac-dung-chung.md) (tài khoản, quyền, lệnh `lh`, chia tài nguyên, quy trình yêu cầu) |
| 6 | **Code đi từ repo lên server thế nào** | Airflow đọc DAG từ thư mục trên server. Nếu mỗi người sửa thẳng trên server thì không ai biết bản nào đang chạy | Server giữ **một bản clone chỉ theo `main`**, tự `git pull` mỗi phút (git-sync). Mọi thay đổi đi qua nhánh, rồi PR, merge là tự lên. **Không sửa file trực tiếp trên server** |
| 7 | **Hai Airflow** (lakehouse + OM ingestion) | Thêm một bộ dịch vụ phải vận hành, khoảng 2 GB RAM | Giữ như thiết kế ở giai đoạn 1. Nếu thiếu tài nguyên: chạy ingestion OM bằng `ExternalPythonOperator` (venv riêng) trong Airflow chính, đổi lại mất nút chạy ingestion trên UI OM |
| 8 | **Bảo mật tối thiểu** | Lakekeeper không xác thực trong network; ai có ssh vào server là có toàn quyền | Chấp nhận cho nhóm nội bộ. Trino bật xác thực mật khẩu ngay từ B1 để tài khoản chỉ đọc của chatbot có hiệu lực (mục 3.4) |
| 9 | **Dữ liệu đi ra LLM bên ngoài** | Chatbot gửi nội dung truy vấn và kết quả cho nhà cung cấp LLM | ✅ Guardrail của chatbot lo (xuan_kien). Hạ tầng giới hạn phạm vi đọc của từng agent (mục 3.4) |
| 10 | **Kafka 1 broker (RF=1), NiFi 1 node** | Hỏng đĩa là mất phần dữ liệu chưa vào lake | Chấp nhận ở giai đoạn 1. Retention 72 giờ cho phép nạp lại |
| 11 | **Mới giám sát hệ thống, chưa giám sát chất lượng dữ liệu** | Job chạy xanh nhưng dữ liệu có thể sai, thiếu hoặc trễ | Thuộc `data_flow/`: dùng `dbt test` + `source freshness` ngay từ luồng đầu tiên, kết quả lên dashboard Job |
| 12 | **Định dạng message Kafka từ producer chưa có** | NiFi cần biết schema để ghi Iceberg. JSON để NiFi tự đoán schema thì dễ vỡ khi producer đổi trường | 🗣 Giai đoạn 1: JSON, schema khai **cùng topic trong `kafka_topics.yaml`**, NiFi nạp schema đó (AvroSchemaRegistry nội bộ, không thêm service). Giai đoạn 2: Schema Registry (Karapace/Apicurio) |
| 13 | **Batch từ DBMS là polling, chưa phải CDC** | NiFi chỉ thấy dữ liệu mới theo chu kỳ và theo cột mốc. Bản ghi bị xoá ở nguồn sẽ không được biết | 🗣 Họp xác nhận polling (full/incremental) có đủ không. Cần thời gian thực hoặc bắt được delete thì dùng Debezium (giai đoạn 2) |
| 14 | **OM là điểm phụ thuộc của ingestion** | OM chết thì NiFi không biết nạp bảng nào | Bản chụp cấu hình trong PG (mục 3.5) |
| 15 | **NiFi gọi Airflow** để phát Asset event | Airflow 3 dùng JWT: phải lấy token trước, token hết hạn thì phải lấy lại | Tạo user dịch vụ `nifi` trong Airflow (quyền chỉ phát Asset event). Flow lấy token mới trước mỗi lần gọi. Kiểm ở B3 |
| 16 | **Ghi đồng thời vào cùng bảng Iceberg** | NiFi append bronze trong lúc Spark compaction viết lại cùng bảng ⇒ commit có thể xung đột | Iceberg tự thử lại commit. Compaction xếp giờ thấp điểm, bật `partial-progress` |

🗣 = mang ra buổi họp 01/12.
