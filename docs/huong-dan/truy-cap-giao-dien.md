# Mở giao diện web (UI) của lakehouse từ laptop

Dành cho mọi thành viên. Làm một lần khoảng 10 phút. Sau đó mỗi lần làm việc bạn chỉ cần một lệnh `ssh -N lakehouse`.

## Vì sao phải đi qua ssh tunnel

Các service trên server chỉ mở cổng trên `127.0.0.1`, tức là chỉ chính server truy cập được. Không có cổng nào mở ra mạng ngoài.

Muốn dùng từ laptop thì phải mở **ssh tunnel**. Tunnel nối một cổng trên laptop, ví dụ `localhost:8081`, tới đúng cổng đó trên server. Khi tunnel đang chạy, mở `http://localhost:8081` trên trình duyệt của laptop là vào được Airflow trên server.

```
Trình duyệt laptop ──► localhost:8081 ══ ssh tunnel ══► server 127.0.0.1:8081 ──► Airflow
```

> **Lỗi hay gặp nhất:** chạy lệnh tunnel ngay trên server. Mọi lệnh ở bước 2 và bước 3 đều chạy trên **laptop**, trong cửa sổ terminal **chưa** ssh vào đâu cả. Chạy trên server sẽ báo `No route to host`.

## Bước 0: chuẩn bị

| Cần | Lấy ở đâu |
|---|---|
| Tài khoản Linux trên server | Gửi **public key** ssh cho người làm hạ tầng (duc_anh), xem bước 1 |
| Tên máy và cổng ssh của server | Hỏi trong kênh riêng của nhóm (không ghi vào repo) |
| `ssh` và `openssl` trên laptop | macOS và Linux có sẵn. Windows: dùng **Git Bash** (cài [Git for Windows](https://git-scm.com/download/win), có sẵn cả hai) |

Server được đưa ra ngoài qua một lớp TLS, nên lệnh ssh phải đi kèm `ProxyCommand openssl s_client …`. File mẫu ở bước 2 đã ghi sẵn dòng này.

## Bước 1: tạo khoá ssh (chỉ làm một lần)

Chạy trên laptop:

```bash
ssh-keygen -t ed25519 -C "<tên_bạn>@lakehouse"
cat ~/.ssh/id_ed25519.pub
```

- Lệnh `ssh-keygen` hỏi passphrase: nên đặt.
- Dòng mà `cat` in ra là public key. Gửi nó cho duc_anh để được tạo tài khoản trên server.
- **Tuyệt đối không gửi** file `id_ed25519`, là file không có đuôi `.pub`.

## Bước 2: khai báo `~/.ssh/config` trên laptop

Chép nội dung file [`infra/scripts/ssh-config.example`](../../infra/scripts/ssh-config.example) vào cuối `~/.ssh/config` trên laptop. Nếu chưa có file đó thì tạo mới. Sau đó thay 3 chỗ:

```
Host lakehouse
  HostName <tên máy server — hỏi trong kênh nhóm>
  Port <cổng ssh — hỏi trong kênh nhóm>
  User <tài khoản Linux của bạn, ví dụ thu_hien>
  ...
```

Kiểm tra bằng cách đăng nhập thử:

```bash
ssh lakehouse
```

Vào được dấu nhắc `<user>@friends-vm` là đúng. Gõ `exit` để thoát.

## Bước 3: mở tunnel

```bash
ssh -N lakehouse
```

- Lệnh này không in ra gì. Đó là bình thường: tunnel đang chạy.
- **Giữ cửa sổ terminal này mở** suốt lúc làm việc. Đóng cửa sổ, hoặc bấm `Ctrl+C`, là tunnel tắt.
- Laptop ngủ hay rớt mạng thì chạy lại `ssh -N lakehouse`.

Trong file mẫu, mỗi dòng `LocalForward` là một cổng được nối. Dòng nào bạn không dùng thì thêm `#` ở đầu dòng để tắt. Nối ít cổng thì ít khả năng trùng cổng trên laptop.

## Bước 4: mở UI

Mật khẩu cá nhân của bạn nằm ở server, trong file `~/.lakehouse-credentials`. Một mật khẩu dùng chung cho mọi hệ thống trong bảng dưới. Xem bằng lệnh `ssh lakehouse cat ~/.lakehouse-credentials`. **Không gửi mật khẩu qua chat.**

| UI | Địa chỉ trên laptop | Đăng nhập | Dùng để |
|---|---|---|---|
| Airflow | http://localhost:8081 | user cá nhân | Xem, chạy DAG; xem log task |
| Superset | http://localhost:8088 | user cá nhân | Dashboard, SQL Lab |
| OpenMetadata | http://localhost:8585 | **email** `<user>@lakehouse.local` | Tra cứu bảng, lineage, mô tả dữ liệu |
| Grafana | http://localhost:3000 | user cá nhân | Dashboard hạ tầng, job; xem log (Explore → Logs) |
| Trino UI | http://localhost:8080 | user cá nhân | Xem truy vấn đang chạy, lý do lỗi |
| Spark master | http://localhost:8090 | không cần | Worker, ứng dụng Spark đang chạy |
| Spark History | http://localhost:18080 | không cần | Ứng dụng Spark đã chạy xong (stage, executor) |
| Kafka UI | http://localhost:8082 | hỏi duc_anh | Xem topic, message (chỉ xem) |
| Prometheus | http://localhost:9090 | không cần | Truy vấn metric thô |
| NiFi | https://localhost:8444/nifi | hạ tầng | Luồng nạp nguồn → bronze (chỉ người làm ingest) |
| Object storage | http://localhost:9001 | hạ tầng | Xem bucket, file (chỉ hạ tầng) |
| Lakekeeper | http://localhost:8181/ui | không cần | Xem warehouse, namespace Iceberg |

Ai nên mở những gì:

- **data_flow** (thu_hien, luu_ly): Airflow, Superset, OpenMetadata, Grafana, Trino, Spark.
- **serving** (xuan_kien): Grafana, OpenMetadata, Superset, Trino, Prometheus.
- **Hạ tầng**: tất cả.

### Lưu ý khi dùng từng UI

- **OpenMetadata:** ô đăng nhập ghi "Email". Nhập `<user>@lakehouse.local`, không nhập tên user.
- **Superset:** muốn dùng SQL Lab mà chưa thấy menu thì nhờ duc_anh thêm role `sql_lab`.
- **NiFi:** dùng chứng chỉ tự ký, nên trình duyệt sẽ cảnh báo. Chọn *Advanced → Proceed* (Chrome) hoặc *Accept the risk* (Firefox).
- **Trino** trong DBeaver/JDBC: dùng `jdbc:trino://localhost:8443/iceberg?SSL=true&SSLVerification=NONE`, user và mật khẩu cá nhân. Trino chỉ nhận mật khẩu qua HTTPS cổng 8443. Cổng 8080 chỉ để mở UI.
- **PostgreSQL** trong DBeaver: `localhost:5432`, database và user ghi trong `~/.lakehouse-credentials`. Nếu trên laptop đã có PostgreSQL chạy sẵn ở 5432, xem mục "Trùng cổng" bên dưới.

## Trùng cổng trên laptop

Nếu ssh báo `bind [127.0.0.1]:5432: Address already in use`, nghĩa là laptop đã có chương trình khác dùng cổng 5432. Đổi **số bên trái** của dòng `LocalForward` tương ứng:

```
LocalForward 15432 localhost:5432    # PostgreSQL -> trên laptop dùng localhost:15432
```

Số bên phải là cổng trên server, giữ nguyên.

## Mở nhanh vài cổng, không cần file config

Dùng khi cần gấp hoặc đang ở máy khác. Ví dụ nối Grafana, Airflow và OpenMetadata:

```bash
ssh -p <cổng ssh> -o 'ProxyCommand=openssl s_client -quiet -connect %h:%p -servername %h' \
  -N -L 3000:127.0.0.1:3000 -L 8081:127.0.0.1:8081 -L 8585:127.0.0.1:8585 \
  <user>@<tên máy server>
```

## Terminal trên trình duyệt (ttyd), không cần ssh

Dùng khi chỉ cần gõ lệnh trên server (git pull, docker compose, xem log) mà không muốn mở ssh. Mở UI web vẫn phải dùng tunnel ở trên.

- Địa chỉ: `https://<tên máy server>:10000`. Chỉ mở được khi máy bạn **đã vào tailnet** của người giữ máy host: cài Tailscale, đăng nhập bằng tài khoản đã được mời.
- Đăng nhập: user `lakehouse`, mật khẩu chung của nhóm. Ai có quyền root lấy bằng `sudo cat /etc/lakehouse/ttyd.env`.
- Vào thẳng shell **root** ở `/opt/lakehouse`. Đóng tab thì shell và lệnh đang chạy cũng mất. Việc chạy lâu (tải dữ liệu, job dài) phải để systemd chạy, vì VM tự tắt lúc 23:00.

Cài và quản trị:

| Việc | Ở đâu | Lệnh |
|---|---|---|
| Cài hoặc cập nhật ttyd | VM, root | `bash infra/scripts/server/cai-ttyd.sh` |
| Đổi mật khẩu | VM, root | `rm /etc/lakehouse/ttyd.env && bash infra/scripts/server/cai-ttyd.sh` |
| Mở ra tailnet (một lần) | **máy host**, người giữ máy | `sudo tailscale serve --bg --https=10000 http://<IP VM>:7681` |
| Đóng lại | máy host | `sudo tailscale serve --https=10000 off` |

Dùng `tailscale serve`, **không** dùng `funnel`. Funnel mở ra internet, và khi đó chỉ còn một lớp mật khẩu giữ quyền root.

## Khi không vào được

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `No route to host` / `connect: errno=113` | Chạy lệnh tunnel **trên server** thay vì trên laptop | Mở terminal mới trên laptop rồi chạy lại |
| `Permission denied (publickey)` | Server chưa có public key của bạn, hoặc sai `User` | Kiểm tra lại `User` trong `~/.ssh/config`; gửi lại `id_ed25519.pub` cho duc_anh |
| `bind … Address already in use` | Trùng cổng trên laptop | Xem mục "Trùng cổng" ở trên |
| Trình duyệt báo *connection refused* / *ERR_EMPTY_RESPONSE* | Tunnel đã tắt, hoặc service trên server đang tắt | Kiểm tra cửa sổ `ssh -N` còn chạy không; chạy `ssh lakehouse sudo lh status` xem service còn "healthy" không |
| ssh in `channel N: open failed: connect failed` | Service đó trên server chưa chạy | `ssh lakehouse sudo lh status`; báo trong kênh nhóm |
| Tunnel cứ tự tắt sau một lúc | Mạng chập chờn | File mẫu đã có `ServerAliveInterval 30`. Vẫn tắt thì chạy lại. Bạn nào hay dùng có thể cài `autossh` |
| Windows: `openssl: command not found` | Đang chạy từ PowerShell/CMD | Chạy bằng Git Bash |

Vẫn không được thì mở issue [Báo lỗi](../../.github/ISSUE_TEMPLATE/bao-loi.md). Ghi rõ lệnh đã chạy và dòng lỗi nguyên văn, **không dán mật khẩu**.
