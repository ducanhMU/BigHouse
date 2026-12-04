#!/usr/bin/env python3
"""Lấy mẫu Amazon Reviews 2023 theo sản phẩm (data_design/06 §3): đủ mọi danh mục, ~5 triệu review.

Đọc file gốc đã tải bằng tai_raw.sh ($RAW/amazon/{meta,reviews}/), ghi mẫu vào thư mục chuẩn bị landing:
  $STAGE/amazon/meta/<danh mục>/part-00000.jsonl.gz
  $STAGE/amazon/reviews/<danh mục>/part-0000N.jsonl.gz
  $STAGE/amazon/_manifest/<danh mục>.json        (k, số sản phẩm, số review — chạy lại sẽ bỏ qua danh mục đã xong)

Cách chọn (cố định, chạy lại ra đúng tập cũ):
  1. sản phẩm có ít nhất --min-reviews review trong file review của danh mục
  2. bucket = crc32(parent_asin) % 1000; giữ bucket < k, k chọn sao cho Σ min(số review, cap) ≈ --target
  3. mỗi sản phẩm giữ tối đa --cap review MỚI NHẤT (theo timestamp)

Chỉ dùng thư viện chuẩn; có pigz thì giải nén nhanh hơn.
  python3 data_flow/sources/download/lay_mau_amazon.py --workers 4
"""
import argparse
import gzip
import heapq
import json
import os
import re
import shutil
import subprocess
import sys
import time
import zlib
from multiprocessing import Pool

RE_ASIN = re.compile(rb'"parent_asin":\s*"([^"]*)"')
RE_TS = re.compile(rb'"timestamp":\s*(\d+)')
PART_LINES = 500_000


def doc_gz(path):
    """Duyệt từng dòng (bytes) của file .gz."""
    if shutil.which("pigz"):
        p = subprocess.Popen(["pigz", "-dc", path], stdout=subprocess.PIPE, bufsize=1 << 20)
        yield from p.stdout
        p.wait()
    else:
        with gzip.open(path, "rb") as f:
            yield from f


def bucket(asin):
    return zlib.crc32(asin) % 1000


def lam_mot_danh_muc(job):
    cat, a = job
    t0 = time.time()
    meta_in = os.path.join(a.raw, "amazon", "meta", f"meta_{cat}.jsonl.gz")
    rev_in = os.path.join(a.raw, "amazon", "reviews", f"{cat}.jsonl.gz")
    man = os.path.join(a.stage, "amazon", "_manifest", f"{cat}.json")
    if os.path.exists(man) and not a.force:
        return f"{cat}: đã có manifest, bỏ qua"
    if not (os.path.exists(meta_in) and os.path.exists(rev_in)):
        return f"{cat}: THIẾU file gốc, chạy tai_raw.sh amazon trước"

    # Lượt 1: đếm review thật của từng sản phẩm trong file review (rating_number của metadata
    # đếm cả lượt chấm điểm không có review nên không dùng để ước lượng được)
    dem = {}
    for line in doc_gz(rev_in):
        m = RE_ASIN.search(line)
        if m:
            k_ = m.group(1)
            dem[k_] = dem.get(k_, 0) + 1
    est = [0] * 1000
    for asin, n in dem.items():
        if n >= a.min_reviews:
            est[bucket(asin)] += min(n, a.cap)
    k, tong = 0, 0
    while k < 1000 and tong + est[k] <= a.target:
        tong += est[k]
        k += 1
    k = max(k, 1)
    ung_vien = {x for x, n in dem.items() if n >= a.min_reviews and bucket(x) < k}
    del dem

    # Lượt 2: metadata của sản phẩm ứng viên (sản phẩm không có metadata thì bỏ)
    chon = set()
    out_meta = os.path.join(a.stage, "amazon", "meta", cat)
    os.makedirs(out_meta, exist_ok=True)
    with gzip.open(os.path.join(out_meta, "part-00000.jsonl.gz"), "wb", compresslevel=5) as w:
        for line in doc_gz(meta_in):
            m = RE_ASIN.search(line)
            if m and m.group(1) in ung_vien and m.group(1) not in chon:
                chon.add(m.group(1))
                w.write(line)
    del ung_vien

    # Lượt 3: review của sản phẩm được chọn, mỗi sản phẩm giữ `cap` review mới nhất
    heaps = {}
    n_doc = 0
    for line in doc_gz(rev_in):
        n_doc += 1
        m = RE_ASIN.search(line)
        if not m or m.group(1) not in chon:
            continue
        t = RE_TS.search(line)
        item = (int(t.group(1)) if t else 0, line)
        h = heaps.setdefault(m.group(1), [])
        if len(h) < a.cap:
            heapq.heappush(h, item)
        elif item[0] > h[0][0]:
            heapq.heapreplace(h, item)

    out_rev = os.path.join(a.stage, "amazon", "reviews", cat)
    os.makedirs(out_rev, exist_ok=True)
    n_out, part, w = 0, 0, None
    for asin in sorted(heaps):
        for _, line in sorted(heaps[asin]):
            if n_out % PART_LINES == 0:
                if w:
                    w.close()
                w = gzip.open(os.path.join(out_rev, f"part-{part:05d}.jsonl.gz"), "wb", compresslevel=5)
                part += 1
            w.write(line if line.endswith(b"\n") else line + b"\n")
            n_out += 1
    if w:
        w.close()

    os.makedirs(os.path.dirname(man), exist_ok=True)
    info = {"category": cat, "k_per_1000": k, "min_reviews": a.min_reviews, "cap": a.cap,
            "target": a.target, "estimated_reviews": tong, "n_products": len(chon),
            "n_products_with_reviews": len(heaps), "n_reviews": n_out, "n_reviews_scanned": n_doc,
            "seconds": round(time.time() - t0)}
    with open(man, "w") as f:
        json.dump(info, f, indent=2)
    return f"{cat}: k={k}/1000, {len(chon)} sản phẩm, {n_out} review (đã quét {n_doc}), {info['seconds']} s"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", default=os.environ.get("RAW", "/opt/lakehouse-data/raw"))
    ap.add_argument("--stage", default=os.environ.get("STAGE", "/opt/lakehouse-data/landing"))
    ap.add_argument("--target", type=int, default=160_000, help="review mục tiêu mỗi danh mục")
    ap.add_argument("--cap", type=int, default=50, help="tối đa review mỗi sản phẩm")
    ap.add_argument("--min-reviews", type=int, default=5, help="chỉ lấy sản phẩm có ít nhất chừng này review")
    ap.add_argument("--workers", type=int, default=3, help="mỗi worker giữ bảng đếm theo sản phẩm, ~0,5–1 GB RAM với danh mục lớn")
    ap.add_argument("--cats", nargs="*", help="chỉ chạy các danh mục này")
    ap.add_argument("--force", action="store_true", help="làm lại cả danh mục đã có manifest")
    a = ap.parse_args()

    meta_dir = os.path.join(a.raw, "amazon", "meta")
    cats = a.cats or sorted(f[5:-9] for f in os.listdir(meta_dir) if f.startswith("meta_") and f.endswith(".jsonl.gz"))
    # danh mục lớn chạy trước để các worker kết thúc gần nhau
    cats.sort(key=lambda c: -os.path.getsize(os.path.join(a.raw, "amazon", "reviews", f"{c}.jsonl.gz"))
              if os.path.exists(os.path.join(a.raw, "amazon", "reviews", f"{c}.jsonl.gz")) else 0)
    print(f"{len(cats)} danh mục, {a.workers} worker, pigz={'có' if shutil.which('pigz') else 'không'}", flush=True)
    with Pool(a.workers) as pool:
        for msg in pool.imap_unordered(lam_mot_danh_muc, [(c, a) for c in cats]):
            print(time.strftime("%H:%M:%S"), msg, flush=True)

    tong = {"n_products": 0, "n_reviews": 0}
    mdir = os.path.join(a.stage, "amazon", "_manifest")
    for f in os.listdir(mdir):
        d = json.load(open(os.path.join(mdir, f)))
        tong["n_products"] += d["n_products"]
        tong["n_reviews"] += d["n_reviews"]
    print("TỔNG:", tong)


if __name__ == "__main__":
    sys.exit(main())
