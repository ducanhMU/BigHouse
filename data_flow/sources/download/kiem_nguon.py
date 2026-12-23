#!/usr/bin/env python3
"""Kiểm dữ liệu nguồn đủ / thiếu / thừa so với thiết kế (data_design/06). CHỈ ĐỌC, không sửa gì.

  python3 data_flow/sources/download/kiem_nguon.py                # tất cả (Amazon đọc hết mẫu, lâu nhất)
  python3 data_flow/sources/download/kiem_nguon.py olist uci ecb  # vài mục

Mục: olist shop uci ecb bitext amazon bucket
Kết quả mỗi dòng: OK | THIẾU (phải bổ sung) | THỪA (không có trong thiết kế) | LƯU Ý (dữ liệu có thật như vậy, luồng phải xử lý)
"""
import collections
import csv
import datetime as dt
import glob
import gzip
import json
import os
import subprocess
import sys
from multiprocessing import Pool

RAW = os.environ.get("RAW", "/opt/lakehouse-data/raw")
STAGE = os.environ.get("STAGE", "/opt/lakehouse-data/landing")
PG = os.environ.get("PG_CONTAINER", "lakehouse-postgres-1")
ENV_FILE = os.environ.get("ENV_FILE", "/opt/lakehouse/.env")

OLIST = {"customers": 99441, "geolocation": 1000163, "order_items": 112650, "order_payments": 103886,
         "order_reviews": 99224, "orders": 99441, "product_category_name_translation": 71,
         "products": 32951, "sellers": 3095}
SHOP = {"customers", "products", "orders", "order_lines", "returns", "reviews"}
UCI_COT = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
UCI_DONG = 1067371
AMZ_TONG_GOC = 571_000_000   # bộ gốc công bố ~571,5 triệu review; quét được ít hơn = file raw bị cụt

dem = collections.Counter()


def bao(kq, noi_dung):
    dem[kq] += 1
    print(f"  {kq:<6} {noi_dung}", flush=True)


def so(n):
    return f"{n:,}".replace(",", ".")


def pt(a, b):
    return f"{100 * a / b:.1f}%" if b else "-"


def psql(db, sql):
    r = subprocess.run(["docker", "exec", "-i", PG, "psql", "-U", "postgres", "-d", db, "-AtF", "|", "-c", sql],
                       capture_output=True, text=True, stdin=subprocess.DEVNULL)
    if r.returncode:
        raise RuntimeError(r.stderr.strip())
    return [x.split("|") for x in r.stdout.splitlines() if x]


def kiem_olist():
    co = {r[0] for r in psql("src-olist-db",
                             "SELECT table_name FROM information_schema.tables WHERE table_schema='olist'")}
    for t in sorted(co - set(OLIST)):
        bao("THỪA", f"bảng olist.{t}")
    for t, mong in OLIST.items():
        if t not in co:
            bao("THIẾU", f"bảng olist.{t}")
            continue
        n = int(psql("src-olist-db", f'SELECT count(*) FROM olist."{t}"')[0][0])
        bao("OK" if n == mong else "THIẾU" if n < mong else "THỪA", f"olist.{t}: {so(n)} dòng (mong đợi {so(mong)})")
    if "orders" in co:
        a, b = psql("src-olist-db", "SELECT min(order_purchase_timestamp), max(order_purchase_timestamp) FROM olist.orders")[0]
        bao("OK", f"đơn từ {a} đến {b}")


def kiem_shop():
    if not psql("postgres", "SELECT 1 FROM pg_database WHERE datname='src-shop-db'"):
        bao("THIẾU", "DB src-shop-db (VN/US): chưa tạo, do generator ghi")
        return
    co = {r[0] for r in psql("src-shop-db",
                             "SELECT table_name FROM information_schema.tables WHERE table_schema='shop'")}
    for t in sorted(SHOP):
        if t not in co:
            bao("THIẾU", f"bảng shop.{t}")
        else:
            n = int(psql("src-shop-db", f'SELECT count(*) FROM shop."{t}"')[0][0])
            bao("OK" if n else "THIẾU", f"shop.{t}: {so(n)} dòng")
    for t in sorted(co - SHOP):
        bao("THỪA", f"bảng shop.{t}")


def kiem_uci():
    goc = f"{STAGE}/uci_retail/invoices"
    mong = [f"dt={2009 + (11 + i) // 12}-{(11 + i) % 12 + 1:02d}-01" for i in range(25)]
    co = sorted(os.path.basename(p) for p in glob.glob(f"{goc}/dt=*"))
    thieu, thua = [m for m in mong if m not in co], [m for m in co if m not in mong]
    bao("THIẾU" if thieu else "OK", f"{len(mong) - len(thieu)}/25 tháng" + (f", thiếu {thieu}" if thieu else ""))
    if thua:
        bao("THỪA", f"thư mục {thua}")
    n = huy = am = trong = gia0 = trung = 0
    cot_sai, da_gap, nuoc, ngay = [], set(), collections.Counter(), []
    for p in sorted(glob.glob(f"{goc}/dt=*/*.csv")):
        with open(p, newline="", encoding="utf-8") as f:
            r = csv.reader(f)
            h = next(r, [])
            if h != UCI_COT:
                cot_sai.append(p)
                continue
            for x in r:
                n += 1
                huy += x[0].startswith("C")
                am += x[3].startswith("-")
                trong += x[6] == ""
                try:
                    gia0 += float(x[5]) <= 0
                except ValueError:
                    gia0 += 1
                nuoc[x[7]] += 1
                ngay.append(x[4])
                k = hash(tuple(x))
                trung += k in da_gap
                da_gap.add(k)
    if cot_sai:
        bao("THIẾU", f"file sai cột: {cot_sai}")
    bao("OK" if n == UCI_DONG else "THIẾU" if n < UCI_DONG else "THỪA", f"{so(n)} dòng (mong đợi {so(UCI_DONG)})")
    if n:
        bao("OK", f"từ {min(ngay)} đến {max(ngay)}, {len(nuoc)} nước, nhiều nhất {nuoc.most_common(1)[0][0]}")
        bao("LƯU Ý", f"trùng nguyên dòng {so(trung)} ({pt(trung, n)}), thiếu mã khách {so(trong)} ({pt(trong, n)}), "
                     f"hoá đơn huỷ C {so(huy)}, số lượng âm {so(am)}, giá <= 0 {so(gia0)}")


def kiem_ecb():
    p = f"{STAGE}/ecb/fx_hist/eurofxref-hist.csv"
    if not os.path.exists(p):
        bao("THIẾU", p)
        return
    with open(p, newline="") as f:
        dong = list(csv.DictReader(f))
    ngay = sorted(d["Date"] for d in dong)
    bao("OK", f"{so(len(dong))} ngày, {ngay[0]} đến {ngay[-1]}")
    # (đồng tiền, giai đoạn cần): BRL cho Olist, GBP cho UCI, USD cho cả hai
    for ten, tu, den, tien in (("Olist", "2016-09-01", "2018-10-31", ("USD", "BRL")),
                               ("UCI", "2009-12-01", "2011-12-09", ("USD", "GBP"))):
        trong_gd = [d for d in dong if tu <= d["Date"] <= den]
        can = sum(1 for i in range((dt.date.fromisoformat(den) - dt.date.fromisoformat(tu)).days + 1)
                  if (dt.date.fromisoformat(tu) + dt.timedelta(i)).weekday() < 5)
        for t in tien:
            co = sum(1 for d in trong_gd if (d.get(t) or "N/A").strip() not in ("", "N/A"))
            # vài ngày lễ ECB nghỉ nên không đòi đủ 100 % ngày làm việc
            bao("OK" if co >= 0.95 * can else "THIẾU", f"{t} cho {ten} ({tu}..{den}): {co}/{can} ngày làm việc")
    if "VND" not in dong[0]:
        bao("THIẾU", "VND: ECB không có, cần file seed tỷ giá VND/USD theo tháng")
    tre = (dt.date.today() - dt.date.fromisoformat(ngay[-1])).days
    if tre > 5:
        bao("LƯU Ý", f"tỷ giá mới nhất cách hôm nay {tre} ngày: đủ cho Olist/UCI, đơn live cần nạp thêm hằng ngày")


def kiem_bitext():
    ds = glob.glob(f"{STAGE}/bitext/corpus/*.csv")
    if len(ds) != 1:
        bao("THIẾU" if not ds else "THỪA", f"{len(ds)} file CSV (mong đợi 1)")
    for p in ds:
        with open(p, newline="", encoding="utf-8") as f:
            r = csv.DictReader(f)
            dong = list(r)
        thieu = {"flags", "instruction", "category", "intent", "response"} - set(r.fieldnames or [])
        if thieu:
            bao("THIẾU", f"cột {sorted(thieu)}")
            continue
        it = collections.Counter(d["intent"] for d in dong)
        bao("OK" if len(dong) > 26000 else "THIẾU", f"{so(len(dong))} ticket (mong đợi ~27 nghìn)")
        bao("OK" if len(it) == 27 else "LƯU Ý", f"{len(it)} intent (mong đợi 27), "
            f"ít nhất {min(it.values())} / nhiều nhất {max(it.values())} câu mỗi intent")
        rong = sum(1 for d in dong if not d["instruction"].strip())
        if rong:
            bao("LƯU Ý", f"{rong} dòng không có câu hỏi")


def mot_danh_muc(cat):
    """Đọc hết mẫu của một danh mục, đối chiếu với manifest."""
    k = collections.Counter()
    loi = []
    asin = set()
    try:
        for p in sorted(glob.glob(f"{STAGE}/amazon/meta/{cat}/*.jsonl.gz")):
            with gzip.open(p, "rb") as f:
                for line in f:
                    k["sp"] += 1
                    try:
                        d = json.loads(line)
                    except ValueError:
                        k["json_hong"] += 1
                        continue
                    asin.add(d.get("parent_asin"))
                    try:
                        k["co_gia"] += float(str(d.get("price")).replace(",", "")) > 0
                    except ValueError:
                        pass
                    k["co_ten"] += bool(d.get("title"))
                    k["co_mo_ta"] += bool(d.get("description") or d.get("features"))
        for p in sorted(glob.glob(f"{STAGE}/amazon/reviews/{cat}/*.jsonl.gz")):
            with gzip.open(p, "rb") as f:
                for line in f:
                    k["rv"] += 1
                    try:
                        d = json.loads(line)
                    except ValueError:
                        k["json_hong"] += 1
                        continue
                    k["mo_coi"] += d.get("parent_asin") not in asin
                    k["co_chu"] += bool((d.get("text") or "").strip())
                    k[f"sao_{int(d.get('rating') or 0)}"] += 1
    except (OSError, EOFError) as e:
        loi.append(f"file hỏng: {e}")
    return cat, k, asin, loi


def kiem_amazon():
    rv = {os.path.basename(p)[:-9] for p in glob.glob(f"{RAW}/amazon/reviews/*.jsonl.gz")}
    mt = {os.path.basename(p)[5:-9] for p in glob.glob(f"{RAW}/amazon/meta/meta_*.jsonl.gz")}
    man = {os.path.basename(p)[:-5]: json.load(open(p)) for p in glob.glob(f"{STAGE}/amazon/_manifest/*.json")}
    bao("OK" if len(rv) == len(mt) == 34 else "LƯU Ý", f"raw: {len(rv)} file review, {len(mt)} file meta (mong đợi 34 + 34)")
    do = glob.glob(f"{RAW}/amazon/*/*.part")
    if do:
        bao("THIẾU", f"{len(do)} file raw tải dở")
    bao("OK" if len(man) == 34 else "THIẾU", f"mẫu: {len(man)}/34 danh mục (33 danh mục + Unknown)")
    if not man:
        return
    quet = sum(m["n_reviews_scanned"] for m in man.values())
    bao("OK" if quet >= AMZ_TONG_GOC else "THIẾU",
        f"đã quét {so(quet)} review gốc (bộ công bố ~571,5 triệu; thấp hơn nhiều nghĩa là file raw bị cụt)")
    tong, moi_asin, lech = collections.Counter(), collections.Counter(), []
    with Pool(min(4, os.cpu_count() or 1)) as pool:
        for cat, k, asin, loi in pool.imap_unordered(mot_danh_muc, sorted(man)):
            tong.update(k)
            moi_asin.update(asin)
            for x in loi:
                bao("THIẾU", f"{cat}: {x}")
            if (k["sp"], k["rv"]) != (man[cat]["n_products"], man[cat]["n_reviews"]):
                lech.append(f"{cat} (sp {k['sp']}/{man[cat]['n_products']}, review {k['rv']}/{man[cat]['n_reviews']})")
            if k["rv"] < 1000:
                bao("LƯU Ý", f"{cat}: chỉ {so(k['rv'])} review, {so(k['sp'])} sản phẩm")
    bao("THIẾU" if lech else "OK", "số dòng file khớp manifest" if not lech else f"file lệch manifest: {lech}")
    bao("OK" if 200_000 <= tong["sp"] <= 300_000 else "LƯU Ý", f"{so(tong['sp'])} sản phẩm (thiết kế 200-300 nghìn)")
    bao("OK" if tong["rv"] >= 4_000_000 else "LƯU Ý", f"{so(tong['rv'])} review (thiết kế ~5 triệu)")
    bao("THIẾU" if tong["json_hong"] else "OK", f"{so(tong['json_hong'])} dòng JSON hỏng")
    bao("LƯU Ý" if tong["mo_coi"] else "OK", f"{so(tong['mo_coi'])} review không có sản phẩm trong metadata")
    bao("LƯU Ý", f"sản phẩm có giá {so(tong['co_gia'])} ({pt(tong['co_gia'], tong['sp'])}), có tên {pt(tong['co_ten'], tong['sp'])}, "
                 f"có mô tả {pt(tong['co_mo_ta'], tong['sp'])} (generator shop cần giá và tên)")
    bao("LƯU Ý", f"review có chữ {pt(tong['co_chu'], tong['rv'])}; sao 1..5: "
                 + " / ".join(pt(tong[f'sao_{i}'], tong["rv"]) for i in range(1, 6)))
    nhieu = sum(1 for c in moi_asin.values() if c > 1)
    if nhieu:
        bao("LƯU Ý", f"{so(nhieu)} sản phẩm nằm ở nhiều danh mục, silver phải khử trùng")


def kiem_bucket():
    img = next(x.split("=", 1)[1].strip() for x in open(ENV_FILE) if x.startswith("SILO_IMAGE="))
    sh = ('export MC_HOST_lh="http://${S3_ROOT_USER}:${S3_ROOT_PASSWORD}@object-storage:9000"; '
          'mc diff --json /stage lh/landing')
    r = subprocess.run(["docker", "run", "--rm", "--network", "lakehouse", "--env-file", ENV_FILE, "-v", f"{STAGE}:/stage:ro",
                        "--entrypoint", "sh", img, "-c", sh], capture_output=True, text=True, stdin=subprocess.DEVNULL)
    khac = [json.loads(x) for x in r.stdout.splitlines() if x.startswith("{")]
    loi = [x for x in khac if x.get("status") == "error"]
    if loi or (r.returncode and not khac):
        bao("LƯU Ý", f"không so được bucket: {(str(loi[0]) if loi else r.stderr.strip())[:300]}")
        return
    if not khac:
        bao("OK", "bucket landing khớp thư mục landing trên đĩa (tên và dung lượng file)")
    for x in khac[:20]:
        a, b = x.get("first"), x.get("second")
        if a and not b:
            bao("THIẾU", f"chưa đẩy lên bucket: {a}")
        elif b and not a:
            bao("THỪA", f"chỉ có trên bucket: {b.split('/landing/', 1)[-1]}")
        else:
            bao("LƯU Ý", f"khác dung lượng/loại: {a}")
    if len(khac) > 20:
        print(f"         … còn {len(khac) - 20} file nữa")


MUC = {"olist": kiem_olist, "shop": kiem_shop, "uci": kiem_uci, "ecb": kiem_ecb,
       "bitext": kiem_bitext, "amazon": kiem_amazon, "bucket": kiem_bucket}

if __name__ == "__main__":
    chon = sys.argv[1:] or list(MUC)
    if set(chon) - set(MUC):
        sys.exit(__doc__)
    for m in chon:
        print(f"== {m}", flush=True)
        try:
            MUC[m]()
        except Exception as e:  # một mục lỗi không chặn các mục sau
            bao("LƯU Ý", f"không kiểm được: {type(e).__name__}: {e}")
    print("== Tổng: " + ", ".join(f"{k} {dem[k]}" for k in ("OK", "THIẾU", "THỪA", "LƯU Ý")))
