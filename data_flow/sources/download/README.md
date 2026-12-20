# download/ — Thu thập dữ liệu nguồn

Ba lớp, tách bạch để **không bao giờ mất bản gốc**:

| Lớp | Ở đâu | Nội dung | Ai ghi |
|---|---|---|---|
| **raw** | đĩa server `/opt/lakehouse-data/raw/` | Bản gốc đầy đủ, giữ nguyên định dạng nén. Không sửa, không xoá | `tai_raw.sh` |
| **landing (chuẩn bị)** | `/opt/lakehouse-data/landing/` | File đã tách/lấy mẫu đúng bố cục [data_design/00 §1](../../data_design/00-quy-uoc-chung.md#1-đặt-tên) | `chuan_bi_landing.sh` |
| **landing (bucket)** | object storage, bucket `landing` | Bản sao của lớp trên; NiFi đọc từ đây vào bronze | `day_len_landing.sh` |

| Nguồn | raw | landing |
|---|---|---|
| Olist | `olist/src-olist-db_<ngày>.dump` + `olist/csv/*.csv.gz` (sao từ `src-olist-db`) | — (NiFi đọc thẳng DB) |
| UCI Online Retail II | `uci_retail/online_retail_ii.zip` | `uci_retail/invoices/dt=YYYY-MM-01/part-0.csv` |
| ECB tỷ giá | `ecb/eurofxref-hist_<ngày>.zip` | `ecb/fx_hist/eurofxref-hist.csv` |
| Bitext | `bitext/*.csv` | `bitext/corpus/*.csv` |
| Amazon Reviews 2023 | `amazon/{meta,reviews}/*.jsonl.gz` (34 + 34 tệp, ~98 GB) | `amazon/{meta,reviews}/<danh mục>/part-*.jsonl.gz` (lấy mẫu ~5 triệu review) + `amazon/_manifest/` |

REES46 (P3) cần tài khoản Kaggle, chưa tải.

## Chạy (root trên server, trong tmux)

```bash
sudo -s
tmux new -s data
cd /opt/lakehouse && git pull
bash data_flow/sources/download/tai_raw.sh 2>&1 | tee -a /opt/lakehouse-data/tai_raw.log         # 1. tải gốc (Amazon lâu nhất)
bash data_flow/sources/download/chuan_bi_landing.sh 2>&1 | tee -a /opt/lakehouse-data/landing.log # 2. tách / lấy mẫu
bash data_flow/sources/download/day_len_landing.sh                                               # 3. đẩy lên bucket
```

- Chạy lại bất cứ lúc nào: file đã tải bỏ qua, file dở tải tiếp; danh mục Amazon đã lấy mẫu (có manifest) bỏ qua.
- Chỉ chạy một phần: `tai_raw.sh olist uci ecb bitext`, `chuan_bi_landing.sh uci ecb bitext`.
- Lấy mẫu Amazon: chỉnh `--target` (review mỗi danh mục, mặc định 160.000), `--cap`, `--min-reviews` trong `lay_mau_amazon.py`; `WORKERS=3` mặc định (mỗi worker cần ~0,5–1 GB RAM).

## Kiểm đủ / thiếu / thừa

```bash
python3 data_flow/sources/download/kiem_nguon.py            # tất cả; chỉ đọc
python3 data_flow/sources/download/kiem_nguon.py uci ecb    # vài mục: olist shop uci ecb bitext amazon bucket
```

So dữ liệu thật với [data_design/06](../../data_design/06-nguon-du-lieu.md): số bảng, số dòng, khoảng thời gian, file hỏng, landing đã lên bucket chưa.

Dữ liệu không commit vào git. Thư mục `/opt/lakehouse-data` nằm ngoài repo, chưa có sao lưu tự động (B7): raw tải lại được, nhưng mất công nhiều giờ.
