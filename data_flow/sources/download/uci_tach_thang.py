"""Tách UCI Online Retail II (Excel 2 sheet) thành CSV theo tháng, giữ nguyên cột và giá trị.

Chạy trong container (cần openpyxl), do chuan_bi_landing.sh gọi:
  /raw/uci_retail/online_retail_ii.zip  ->  /out/uci_retail/invoices/dt=YYYY-MM-01/part-0.csv

Không làm sạch gì: 2 sheet có đoạn trùng nhau (đầu 12/2010) — giữ nguyên, silver xử lý (PR-02).
"""
import csv
import datetime as dt
import io
import os
import zipfile

import openpyxl

SRC = "/raw/uci_retail/online_retail_ii.zip"
OUT = "/out/uci_retail/invoices"

with zipfile.ZipFile(SRC) as z:
    name = next(n for n in z.namelist() if n.lower().endswith(".xlsx"))
    data = io.BytesIO(z.read(name))

wb = openpyxl.load_workbook(data, read_only=True, data_only=True)
writers, files, counts = {}, {}, {}
header = None


def fmt(v):
    if v is None:
        return ""
    if isinstance(v, dt.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, float) and v.is_integer():
        return str(int(v))      # Customer ID đọc ra 13085.0
    return str(v)


for ws in wb.worksheets:
    rows = ws.iter_rows(values_only=True)
    h = [str(c) for c in next(rows)]
    header = header or h
    i_date = h.index("InvoiceDate")
    n = 0
    for r in rows:
        if r is None or all(c is None for c in r):
            continue
        d = r[i_date]
        key = d.strftime("%Y-%m-01") if isinstance(d, dt.datetime) else "unknown"
        if key not in writers:
            p = os.path.join(OUT, f"dt={key}")
            os.makedirs(p, exist_ok=True)
            files[key] = open(os.path.join(p, "part-0.csv"), "w", newline="", encoding="utf-8")
            writers[key] = csv.writer(files[key])
            writers[key].writerow(header)
            counts[key] = 0
        writers[key].writerow([fmt(c) for c in r])
        counts[key] += 1
        n += 1
    print(f"sheet '{ws.title}': {n} dòng")

for f in files.values():
    f.close()
for k in sorted(counts):
    print(f"  dt={k}: {counts[k]} dòng")
print("tổng:", sum(counts.values()), "dòng,", len(counts), "tháng")
