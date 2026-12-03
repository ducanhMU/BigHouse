# Quy tắc dùng chung hạ tầng Lakehouse

> Người đề xuất và quản lý hạ tầng: **duc_anh**. Áp dụng cho mọi thành viên dùng server chung.
> Bản này để cả nhóm góp ý, chốt rồi áp dụng. Cần sửa quy tắc thì mở issue như mọi yêu cầu khác.

## 1. Nguyên tắc

1. **Chia việc theo vùng:**
   - duc_anh dựng và vận hành nền tảng (`infra/`), **và lo đồng bộ dữ liệu từ nguồn/Kafka về bronze** bằng NiFi + OpenMetadata (`data_flow/ingestion/`);
   - nhóm data flow (thu_hien, luu_ly) lo nguồn/producer (`data_flow/sources/`), biến đổi bronze → silver → gold (`data_flow/lakehouse/`) và BI (`data_flow/bi/`);
   - nhóm giám sát/serving (xuan_kien) làm trong `observability/` và `serving_system/`.
2. **Mỗi người một tài khoản riêng trên từng hệ thống.** Không dùng chung tài khoản (trừ chỗ hệ thống chưa hỗ trợ, ghi rõ ở mục 3), để biết ai đã làm gì.
3. **Quyền vừa đủ dùng.** Thiếu quyền thì mở yêu cầu (mục 7), không mượn tài khoản người khác.
4. **Dữ liệu chính thức chỉ do luồng tự động ghi.** `bronze` chỉ do NiFi ghi; `silver`, `gold` chỉ do Airflow ghi (user `etl`). Người thì thử nghiệm trong namespace riêng `dev_<tên>`.
5. **Mọi thay đổi đi qua git.** Không sửa file trực tiếp trên server. Merge vào `main` là lên hệ thống.

## 2. Tài khoản trên server (Linux)

### Giai đoạn phát triển (hiện tại, đến khi hệ thống ổn định)

**Cả nhóm có quyền Docker** (nhóm `lh-infra` + `docker`). Ai cũng tự build image, chạy container, thử thành phần mới được. Lệnh `lh` vẫn còn nhưng chỉ để tiện, không bắt buộc.

Đổi lại, mọi người giữ **5 quy tắc** để không làm hỏng việc của nhau:

1. **Stack chung chỉ chạy từ `/opt/lakehouse`.** Không `make up/down` trong clone cá nhân. Makefile tự chặn, vì clone cá nhân dùng cùng tên project `lakehouse` nên sẽ đè lên container của cả nhóm.
2. **Thử nghiệm riêng thì đặt tên project riêng** và nối vào network `lakehouse` để gọi được Trino, Kafka, PG…:
   ```bash
   cd ~/lakehouse/serving_system      # compose.yml của bạn
   docker compose -p dev_<tên> up -d  # container tên dev_<tên>-..., không đụng stack chung
   docker compose -p dev_<tên> down   # tắt phần của mình
   ```
   Trong `compose.yml` riêng: `networks: {default: {name: lakehouse, external: true}}`, đặt `mem_limit` cho từng service, và cổng chỉ bind `127.0.0.1` với số **khác** các cổng trong [infra/README.md](../infra/README.md).
3. **Không sửa file trong `/opt/lakehouse`.** Server tự `git pull` từ `main` mỗi 2 phút; sửa tay sẽ làm việc tự kéo code dừng lại. Muốn đổi thì commit vào `main` (hoặc PR).
4. **Không xoá thứ không phải của mình:** không `docker volume rm`, `docker system prune -a --volumes`, `make clean`. Dữ liệu chính (PostgreSQL, object storage, Kafka, Grafana, NiFi) nằm trên **volume ngoài**, nên `docker compose down -v` không xoá được. Nhưng `docker volume rm lakehouse_...` vẫn xoá được.
5. **Restart service chung thì báo trong kênh nhóm** (`docker compose restart trino` trong `/opt/lakehouse`). Đổi cấu hình trong `infra/` thì qua PR để duc_anh xem.

Dùng chung tài nguyên (8 vCPU, 43 GB, stack chung đã dùng khoảng 30 GB): xem `docker stats --no-stream` trước khi bật thứ nặng, tắt container thử nghiệm khi xong.

### Giai đoạn vận hành (sau này, khi có người dùng thật)

Thu lại quyền: chỉ người vận hành có Docker, thành viên chuyển sang nhóm `lh-dev` và làm qua lệnh `lh`. Lệnh này chạy bằng `sudo` nhưng chỉ cho phép một danh sách việc cố định:

| Lệnh | Tác dụng |
|---|---|
| `lh status` / `lh logs <service>` | Trạng thái, log |
| `lh spark-submit <file.py>` / `lh dbt <lệnh>` | Chạy thử job từ clone của mình, ghi vào `dev_<tên>` |
| `lh restart <service>` | Restart service trong vùng của mình |
| `lh deploy serving` | Áp `serving_system/` từ `main` |

Chuyển bằng: `sudo gpasswd -d <user> docker && sudo gpasswd -d <user> lh-infra`, rồi chạy `thiet-lap-server.sh --dev <user>`.

Thành viên mới nhận tài khoản thế nào:
1. Gửi SSH public key cho duc_anh.
2. duc_anh tạo user Linux và thêm vào nhóm `lh-infra` + `docker` (giai đoạn phát triển).
3. duc_anh tạo tài khoản trên các hệ thống bên dưới và đặt file `~/.lakehouse-credentials` (chỉ người đó đọc được) trong home. **Mật khẩu không gửi qua chat.**
4. Làm theo `docs/huong-dan/bat-dau.md`.

## 3. Tài khoản và quyền trên từng hệ thống

| Hệ thống | duc_anh | thu_hien, luu_ly (data flow) | xuan_kien (giám sát, serving) | Tài khoản dịch vụ |
|---|---|---|---|---|
| **Trino** | `admin`: toàn quyền | Tài khoản riêng: đọc mọi namespace; **ghi chỉ `dev_<tên>`** | Tài khoản riêng: đọc `silver`, `gold`; ghi `dev_<tên>` | `etl` (ghi bronze/silver/gold), `superset`, `openmetadata`, `serving_ops` (chỉ đọc catalog `ops`), `serving_user` (chỉ `SELECT` gold) |
| **Airflow** | Admin | **Op**: chạy, dừng, chạy lại DAG; sửa Variables | **Viewer** | — |
| **NiFi** | Admin, vận hành luồng ingestion (NiFi giai đoạn 1 chỉ có một tài khoản) | Không cần đăng nhập. Theo dõi tình trạng nạp qua bảng `nifi.ingest_log` và dashboard Ingest | — | — |
| **Superset** | Admin | **Alpha + sql_lab**: tạo dataset, chart, dashboard | **Gamma + sql_lab**: xem, truy vấn | — |
| **OpenMetadata** | Admin; quản lý tag `Ingest.*` và custom property điều khiển luồng nạp | **Data Steward**: mô tả, glossary, owner cho bảng silver/gold. Muốn nạp thêm bảng thì mở yêu cầu (mục 7) | **Data Consumer**: xem | `nifi-bot` (đọc), `serving-catalog-bot` (đọc), `ingestion-bot` |
| **Grafana** | Admin | **Editor** | **Editor**, chủ thư mục dashboard | — |
| **Kafka UI** | Toàn quyền | **Chỉ xem** (một tài khoản chung). Producer cần topic mới thì mở yêu cầu; topic được khai trong `data_flow/ingestion/kafka_topics.yaml` (duc_anh duyệt) | Chỉ xem | — |
| **Object storage console** | root | User riêng: đọc `warehouse`; đọc/ghi `landing` | User riêng: đọc `warehouse` | `lakekeeper`, `spark`, `backup` |
| **PostgreSQL** | `postgres` | Tài khoản riêng: **đọc** DB `nifi` (nhật ký nạp `ingest_log`, checkpoint) | Tài khoản riêng: đọc/ghi DB `serving` | Mỗi app 1 role (thiết kế §5) |
| **Elasticsearch** (log) | `elastic` | Không cần: xem log qua Grafana | Tài khoản riêng: đọc `logs-*` | `filebeat`, `grafana`, `openmetadata`, `serving_ops` |
| **Lakekeeper** | Toàn quyền | ⚠️ Giai đoạn 1 chưa có xác thực ⇒ **quy ước**: chỉ xem, không tạo/xoá warehouse/namespace qua UI | như bên trái | — |
| **Spark UI, History, Prometheus** | Xem | Xem | Xem | — |

## 4. Chia sẻ tài nguyên

Server có 8 vCPU và 43 GB RAM, cả nhóm dùng chung.

| Quy tắc | Cụ thể |
|---|---|
| Truy vấn Trino theo nhóm ưu tiên (resource groups) | `etl` ưu tiên cao nhất; mỗi người dùng tối đa **3 query chạy cùng lúc**; tài khoản `serving_*` tối đa 5 query, giới hạn bộ nhớ mỗi query |
| Spark | Mọi job chạy qua Airflow pool `spark` (2 slot) hoặc `lh spark-submit` (mỗi người 1 job cùng lúc) |
| Job nặng (backfill, xử lý lại lịch sử) | Chạy **00:00–06:00**, báo trước trong nhóm |
| Namespace `dev_<tên>` | Chỉ để thử. Bảng không đụng tới quá **14 ngày** sẽ bị dọn (báo trước 2 ngày) |
| Bucket `landing` | File > 5 GB: báo trước |
| Bảo trì hạ tầng (nâng cấp, restart lớn) | duc_anh báo trước **1 ngày**, làm ngoài giờ làm việc của nhóm |

## 5. Quy ước đặt tên

Topic và bảng bronze do duc_anh quản (phía ingestion). Silver, gold, DAG, job do nhóm data flow chốt.

| Đối tượng | Mẫu | Ví dụ |
|---|---|---|
| Topic Kafka | `<nguồn>.<schema>.<bảng>` | `crm.public.orders` |
| Bảng bronze | `bronze.<nguồn>__<bảng>` | `bronze.crm__orders` |
| Bảng silver / gold | `silver.<miền>__<thực thể>`, `gold.<miền>__<chủ đề>` | `gold.sales__daily_revenue` |
| DAG Airflow | `<vùng>__<miền>__<việc>`, kèm `tags=[owner]` | `lakehouse__sales__silver_build` |
| Job Spark | `<tầng>_<miền>_<việc>.py` | `silver_sales_dedupe_orders.py` |
| Dashboard Grafana | thư mục theo vùng: `Hạ tầng`, `Data flow`, `Serving` | — |

## 6. Quy trình làm việc

```mermaid
flowchart LR
  A["Clone riêng<br/>~/lakehouse hoặc laptop"] --> B["Nhánh mới"]
  B --> C["Thử: lh dbt / lh spark-submit<br/>ghi vào dev_&lt;tên&gt;"]
  C --> D["Pull Request"]
  D --> E["Chủ vùng duyệt<br/>(CODEOWNERS)"]
  E --> F["Merge main"]
  F --> G["Server tự git pull<br/>DAG, dbt, job, dashboard có hiệu lực"]
```

- `infra/` thay đổi thì duc_anh áp (`make up`) và báo nhóm.
- `serving_system/` thay đổi thì xuan_kien chạy `lh deploy serving`.

## 7. Yêu cầu và báo lỗi

| Loại | Kênh | Phản hồi |
|---|---|---|
| **Sự cố đang làm tê liệt** (service chết, mọi DAG lỗi, đầy đĩa) | Nhắn thẳng duc_anh + mở issue nhãn `su-co` | Xử lý ngay trong giờ làm việc |
| **Yêu cầu nạp dữ liệu** (thêm nguồn DB, thêm bảng, thêm topic cho producer, đổi chế độ nạp) | Issue mẫu **"Yêu cầu nạp dữ liệu"** (nhãn `ingestion`) | 1–2 ngày làm việc |
| **Yêu cầu hạ tầng** (thêm quyền, thêm thư viện vào image Airflow/Spark, thêm driver NiFi, thêm catalog Trino, tăng tài nguyên, thêm exporter…) | Issue mẫu **"Yêu cầu hạ tầng"** (nhãn `infra`) | 1–2 ngày làm việc |
| **Lỗi không gấp** | Issue mẫu **"Báo lỗi"** | Xếp lịch theo mức ảnh hưởng |

Khi báo lỗi, ghi đủ: **lúc nào** (giờ), **service nào**, **bạn đã làm gì**, **thấy gì** (nguyên văn thông báo lỗi, link log trên Grafana hoặc ảnh chụp). Đã thử cách nào rồi cũng ghi vào.

## 8. Không được làm

- Sửa file trong bản clone chạy chính trên server (`/opt/lakehouse`).
- Dùng hoặc chia sẻ tài khoản của người khác. Đưa mật khẩu vào git, chat nhóm, hay ảnh chụp màn hình.
- Ghi tay vào `bronze`, `silver`, `gold`.
- Tạo/xoá topic, warehouse, namespace chính thức ngoài quy trình PR.
- Cài phần mềm lên server, hoặc chạy tiến trình nặng ngoài Docker.
- Đưa dữ liệu không được phép vào chatbot hay dịch vụ bên ngoài.
