# Bài học từ cụm tham chiếu — giữ gì, sửa gì

Kiến trúc này lấy ý tưởng từ một cụm dữ liệu production đang vận hành. Cụm đó gồm: Hadoop (HDFS, YARN, Hive), Kafka, NiFi, Airflow, Spark, Trino, OpenMetadata, Grafana, Knox. Tài liệu này ghi lại **cái gì đáng giữ**, **cái gì đã gây sự cố**, và **mình sửa thế nào** ngay từ thiết kế.

## 1. Giữ nguyên ý tưởng

| Ý tưởng ở cụm tham chiếu | Ở đây |
|---|---|
| Ingestion điều khiển bằng metadata trên OpenMetadata (tag + custom property, NiFi đọc qua REST API) | Giữ ([QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md)) |
| Phân tầng raw → warehouse → gold, mỗi tầng một job | Giữ, đổi tên thành bronze → silver → gold |
| NiFi báo Airflow có dữ liệu mới bằng Dataset/Asset event, DAG chạy theo sự kiện | Giữ |
| Luồng đối soát: chụp bảng nguồn để so với dữ liệu đã nạp | Giữ, đưa vào ngay từ demo (mục 3) |
| Trino phân quyền bằng `rules.json` | Giữ, **thêm xác thực** |
| OpenMetadata có Airflow ingestion riêng, không cài chung vào Airflow chính | Giữ |

## 2. Sửa — vì từng gây sự cố

| Ở cụm tham chiếu | Hậu quả đã gặp | Ở đây |
|---|---|---|
| Raw là file Parquet thô trên HDFS; Spark gộp file nhỏ lần lượt từng topic | Thư mục chạm giới hạn 1 triệu file, ghi lỗi hàng loạt; một job gộp file chậm chặn mọi topic khác | **Iceberg**: ghi có giao dịch, gộp file bằng procedure, chạy song song từng bảng |
| Full load: xoá thư mục rồi mới ghi | Có khoảng trống bảng không tồn tại; lỗi giữa chừng là mất bảng | Iceberg ghi đè trong một giao dịch |
| Checkpoint incremental ghi **trước** khi ghi đích | Ghi đích lỗi thì mất khoảng dữ liệu, không ai biết | Checkpoint chỉ ghi **sau** khi đích commit xong |
| Processor ghi tự huỷ (auto-terminate) nhánh `failure` | Mất bản ghi âm thầm | Mọi `failure` đi về nhật ký + cảnh báo |
| Kafka retention 90 ngày, chỉ theo thời gian | Broker đầy đĩa, 3/5 broker chết | Retention theo **cả** thời gian và dung lượng |
| NiFi content archive không giới hạn | Mỗi node chiếm ~500 GB | Archive 6 giờ / 20 % |
| Cấu hình job (`application.conf`) nằm **cục bộ trên từng worker** | Các worker lệch phiên bản cấu hình, job chạy khác nhau tuỳ worker | Cấu hình nằm trong git, đóng vào image hoặc mount từ một chỗ |
| DAG sinh động gọi `Variable.get` ở top-level | Mỗi lần parse đều gọi DB; DB chập chờn ⇒ khoảng 3.000 task lỗi mỗi ngày | Quy tắc viết DAG: **không gọi DB/API ở top-level**, CI kiểm (mục 4) |
| DAG nghe Dataset/topic **không tồn tại**; DAG R/W lệch nhau | Job không bao giờ chạy mà không ai phát hiện | CI đối chiếu: mỗi Asset được nghe phải có nơi phát (mục 4) |
| Hai luồng của hai nhóm cùng ghi một bảng | Dữ liệu ghi đè lẫn nhau; phải quy ước "chỉ sửa job của mình" | **Mỗi bảng một luồng ghi duy nhất**, owner ghi trên OpenMetadata |
| Dev và chạy thật chung một chỗ | Lỗi do đang dev lẫn với lỗi thật | Namespace `dev_<tên>`; `main` mới lên hệ thống |
| Giám sát thêm sau, từng mảng một | Sự cố chỉ biết khi người dùng báo | Giám sát dựng ở B2, trước các thành phần nghiệp vụ |
| Knox + Kerberos cho mọi UI | Mỗi UI vào được là phải sửa riêng (đường dẫn con, whitelist, WebSocket) | Không dùng Knox ([QĐ-004](quyet-dinh/004-cong-giao-dien-reverse-proxy.md)) |
| Script vận hành nằm trên đĩa từng node | Đổi node chính là luồng gãy | Mọi script nằm trong repo |

## 3. Bổ sung — cụm tham chiếu chưa có

1. **CI trên GitHub Actions** (chạy ở mọi PR):
   - `docker compose config`: compose hợp lệ;
   - parse mọi DAG, báo lỗi import và lệnh gọi DB/API ở top-level;
   - `dbt compile` + `dbt test` trên dữ liệu mẫu;
   - kiểm `kafka_topics.yaml` (schema hợp lệ, tên đúng quy ước);
   - đối chiếu Asset: mỗi Asset được nghe phải có nơi phát.
2. **Hợp đồng dữ liệu viết thành code:**
   - topic + schema trong `kafka_topics.yaml`;
   - hợp đồng bronze ([QĐ-003](quyet-dinh/003-metadata-driven-openmetadata.md));
   - `dbt` contract cho model gold.
3. **Đối soát số dòng nguồn ↔ bronze ↔ silver** là một DAG chuẩn, kết quả lên dashboard. Bắt nguồn từ luồng đối soát của cụm tham chiếu, nhưng làm chung cho mọi bảng.
4. **Một luồng ghi cho mỗi bảng:** CI kiểm không có hai DAG/job cùng khai ghi một bảng.
