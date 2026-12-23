# generator/ — Sinh dữ liệu GlobalMart

Theo hợp đồng [data_design/07](../../data_design/07-hop-dong-generator.md), hành vi theo [02 §2, §5](../../data_design/02-luong-streaming.md).

| Chế độ | Thị trường | Đọc | Ghi |
|---|---|---|---|
| `replay-olist` | BR, 11/2017 | đơn thật `bronze.olist__*` | Kafka `web.ga4.events`, manifest mỗi ngày |
| `replay-uci` | UK, 11/2010 | hoá đơn thật `bronze.uci_retail__invoices` | như trên |
| `live-shop` (mặc định) | VN, US, giờ thật | catalog/review `bronze.amazon__*`, câu `bronze.bitext__corpus` | `src-shop-db`, Kafka 2 topic, ticket + manifest mỗi giờ vào `landing` |

Đọc bronze qua Trino bằng user `generator` (chỉ `SELECT` schema `bronze`). Kết quả đọc được lưu đệm trong `/state/cache`, lần sau không đọc lại (`--lam-moi` để đọc lại).

## Chạy trên server

```bash
docker compose build src-generator
docker compose run --rm src-generator kiem                 # thử 4 kết nối: Trino, Kafka, shop DB, S3
docker compose run --rm src-generator replay-olist         # BR cả tháng 11/2017, xong thì thoát
docker compose run --rm src-generator replay-uci
docker compose up -d src-generator                         # live-shop chạy nền, tự bật lại sau khi máy khởi động
docker compose logs -f --tail 20 src-generator
```

Muốn `make up` quản lý luôn generator: thêm `sources` vào `COMPOSE_PROFILES` trong `.env`.

Khối lượng với `config.yaml` mặc định:
- `replay-olist`: khoảng 7,5 nghìn đơn, tức khoảng 1,9 triệu sự kiện, mất khoảng 16 phút.
- `replay-uci`: khoảng 0,6 triệu sự kiện.
- `live-shop`: khoảng 50 sự kiện/giây (khoảng 190 nghìn mỗi giờ, cao điểm buổi tối gấp đôi) và khoảng 600 đơn/giờ.

Máy chịu không nổi thì giảm `live.scale`.

## Tuỳ chọn

| Cờ | Ý nghĩa |
|---|---|
| `--tu 2017-11-20 --den 2017-11-26` | replay một đoạn của cửa sổ |
| `--toc-do 60` | replay theo đồng hồ: 60 giây mô phỏng mỗi giây thật (mặc định 0 = nhanh nhất, tối đa `max_events_per_sec`) |
| `--ty-le 0.5` | nhân số phiên không mua (replay) hoặc số phiên (live) |
| `--khong-loi` | tắt mọi kịch bản chèn lỗi |
| `--ra-thu-muc /tmp/x` | ghi ra thư mục (`ga4.jsonl`, `status.jsonl`, `landing/…`) thay vì Kafka + S3; live vẫn ghi DB |
| `--lam-lai` | replay lại từ đầu cửa sổ (mặc định chạy tiếp từ điểm dừng) |
| `--trong 600` | live chạy 600 giây rồi dừng |

Tham số (tỷ lệ chuyển đổi, đơn/phút, vòng đời, tỷ lệ lỗi) ở [config.yaml](config.yaml), mount vào container: sửa xong chỉ cần `docker compose restart src-generator`.

## Hành vi cần biết

- **Replay lặp lại được.** Cùng `seed`, cùng cửa sổ thì ra đúng các sự kiện cũ (cùng `event_id`), kể cả lỗi chèn. Điểm dừng ghi sau mỗi ngày mô phỏng. Dừng giữa ngày thì lần sau phát lại cả ngày đó: phần đã gửi bị gửi lại với cùng `event_id`, silver khử trùng.
- **Đơn replay** đúng mã, đúng thời điểm, đúng sản phẩm của Olist/UCI. Phiên không mua sinh thêm theo `conversion_rate`, giờ trong ngày theo phân bố đơn thật của ngày đó.
- **Live: đơn ghi DB và commit trước**, rồi mới gửi `purchase` và `order_status`. Vòng đời đơn (thanh toán, gửi, giao, huỷ, trả hàng) tính lại từ DB và một số băm cố định của mã đơn, không giữ trong bộ nhớ. Máy tắt ban đêm thì khi bật lại, các bước đã đến hạn được bù, với `event_ts` là lúc lẽ ra xảy ra. `lifecycle_scale: 6` cho vòng đời nhanh gấp 6 lần (giao trong khoảng 4–28 giờ) để có dữ liệu trong vài ngày demo.
- **Review** lấy nội dung từ review Amazon cùng sản phẩm, cùng số sao; giao trễ hoặc trả hàng thì điểm thấp hơn.
- **Ticket** sinh từ sự kiện của đơn: giao chậm, huỷ, trả hàng, cộng thêm vài intent ngẫu nhiên. Câu lấy từ Bitext; khoảng 3/4 có mã đơn trong câu. Nhãn thật nằm ở `ticket_labels` của manifest; `order_id` trong nhãn chỉ điền khi mã đơn có trong câu.
- **Lỗi chèn** đúng tỷ lệ trong `config.yaml`; mọi lỗi đều được ghi vào manifest. S-ORPHAN: `purchase` của một mã đơn 7 chữ số `…-9xxxxxx` không có trong DB.
- **SIGTERM** (`docker compose stop`): gửi nốt, đẩy ticket, ghi manifest, lưu các sự kiện bị giữ lại (S-LATE) để lần sau gửi tiếp.

## Kiểm trước khi gửi thật

```bash
mkdir -p /tmp/gen && chmod 777 /tmp/gen                    # container chạy uid 1000
docker compose run --rm -v /tmp/gen:/out src-generator replay-olist --tu 2017-11-24 --den 2017-11-24 --khong-loi --ra-thu-muc /out/br
docker compose run --rm -v /tmp/gen:/out -v ./data_flow:/repo:ro --entrypoint python src-generator \
  /repo/sources/generator/kiem_message.py ga4 /out/br/ga4.jsonl                    # phải 0 SAI
```

Bật lỗi thì số dòng SAI = S-NOID + S-BADNAME trong manifest, số `event_id` trùng = S-DUP.

## Chạy ngoài Docker (máy cá nhân)

```bash
pip install -r requirements.txt
cd data_flow/sources/generator
read -rs TRINO_PASSWORD && export TRINO_PASSWORD           # gõ mật khẩu, không để trên dòng lệnh
TRINO_HOST=<server> python3 -m sinh replay-olist --ra-thu-muc /tmp/br --khong-loi
```

Biến môi trường: `TRINO_HOST/PORT/USER/PASSWORD`, `KAFKA_BOOTSTRAP`, `SHOP_DB_HOST/PORT/NAME/USER/PASSWORD`, `S3_ENDPOINT/ACCESS_KEY/SECRET_KEY`, `GEN_STATE` (mặc định `.state/`), `GEN_SEEDS`, `GEN_CONFIG`.

## Mã nguồn

| File | Nội dung |
|---|---|
| `sinh/chung.py` | thị trường, thời gian, số ngẫu nhiên cố định theo khoá |
| `sinh/nguon.py` | câu SQL đọc bronze + đệm |
| `sinh/thi_truong.py` | catalog, tìm kiếm (tiếng Việt có/không dấu, gõ sai, không ra kết quả), thiết bị, nguồn truy cập, địa lý |
| `sinh/phien.py` | một phiên → chuỗi sự kiện GA4; phiên bot |
| `sinh/loi.py` | chèn lỗi + sổ ghi manifest |
| `sinh/may.py` | hàng đợi theo thời điểm gửi, đóng dấu `sent_ts`/`sent_sim_ts`, giới hạn tốc độ |
| `sinh/dau_ra.py` | Kafka + S3, hoặc thư mục |
| `sinh/replay.py`, `sinh/shop.py` | hai loại chế độ |
