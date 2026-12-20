#!/usr/bin/env python3
"""Luồng file: bucket landing → NiFi → bronze (ECB, UCI, Bitext, Amazon, ticket, manifest). Thiết kế: data_design/01 §2–3, 03 §1–2.

Chạy trên server, quyền root, trong /opt/lakehouse:
    python3 data_flow/ingestion/nifi_flows/file_landing.py ecb uci          # dựng luồng (nếu chưa có) + nạp 2 nguồn
    python3 data_flow/ingestion/nifi_flows/file_landing.py bitext meta
    python3 data_flow/ingestion/nifi_flows/file_landing.py reviews          # lâu nhất
    python3 data_flow/ingestion/nifi_flows/file_landing.py tickets manifest # generator ghi; chưa có file cũng bật được
    python3 data_flow/ingestion/nifi_flows/file_landing.py --kiem           # chỉ đối chiếu, không nạp gì
    python3 data_flow/ingestion/nifi_flows/file_landing.py --tao-lai ecb    # dựng lại luồng (không nạp trùng file cũ)

- Mỗi nguồn khai báo ở NGUON. Nguồn đã bật thì cứ 5 phút NiFi tự quét thư mục một lần: thả file mới vào là tự nạp.
- File đã nạp nhớ ở nifi.ingest_checkpoint theo (đường dẫn, etag) ⇒ chạy lại hay dựng lại luồng đều không nạp trùng.
- Mỗi file là một lô: một _batch_id, một dòng trong nifi.ingest_log.
- File lỗi nằm lại ở hàng đợi LỖI. Sửa nguyên nhân rồi chạy lại với --tao-lai: chỉ file chưa nạp được mới nạp lại.
- Ctrl+C lúc đang chờ chỉ dừng phần theo dõi; NiFi vẫn nạp tiếp. Xem lại bằng --kiem.
"""
import argparse
import sys
import time

from nifi_chung import E, PKG, STD, TECH, Flow, compose, psql, safe, schema_chuoi, tao_bang, trino_so

PG_NAME = "bronze__file_landing"
TECH_FILE = TECH + ["_file_path", "_file_size", "_file_modified_ts"]

# ECB phát hành bảng ngang (mỗi đồng tiền một cột) ⇒ xoay thành (date, currency, rate_per_eur). "N/A" = không có tỷ giá.
GROOVY_ECB = """import org.apache.nifi.processor.io.StreamCallback
import groovy.json.JsonOutput
def ff = session.get()
if (!ff) return
try {
  ff = session.write(ff, { i, o ->
    def r = new BufferedReader(new InputStreamReader(i, 'UTF-8'))
    def w = new BufferedWriter(new OutputStreamWriter(o, 'UTF-8'))
    def cot = r.readLine().split(',', -1)*.trim()
    if (cot[0] != 'Date') throw new IllegalStateException('File ECB doi dinh dang: cot dau la ' + cot[0])
    r.eachLine { ln ->
      def v = ln.split(',', -1)*.trim()
      for (int k = 1; k < Math.min(v.size(), cot.size()); k++)
        if (cot[k] && v[k] && v[k] != 'N/A') {
          w.write(JsonOutput.toJson([date: v[0], currency: cot[k], rate_per_eur: v[k]])); w.newLine()
        }
    }
    w.flush()
  } as StreamCallback)
  session.transfer(ff, REL_SUCCESS)
} catch (Exception e) {
  log.error('Xoay bang ECB loi: ' + e, e)
  session.transfer(ff, REL_FAILURE)
}"""

# Mảng/dict -> chuỗi JSON (để NiFi tự ép kiểu thì ra "[a, b]" / "MapRecord[...]", silver không parse được).
# Bảng có khai báo cột _raw thì thêm nguyên văn dòng gốc. Đọc/ghi từng dòng, không nạp cả file vào bộ nhớ.
GROOVY_JSON = """import org.apache.nifi.processor.io.StreamCallback
import groovy.json.JsonGenerator
import groovy.json.JsonSlurper
def ff = session.get()
if (!ff) return
try {
  boolean raw = ff.getAttribute('them_raw') == 'true'
  boolean caFile = ff.getAttribute('ca_file') == 'true'     // một file = một JSON (có thể xuống dòng)
  def js = new JsonSlurper()
  def gen = new JsonGenerator.Options().disableUnicodeEscaping().build()
  ff = session.write(ff, { i, o ->
    def r = new BufferedReader(new InputStreamReader(i, 'UTF-8'), 1 << 16)
    def w = new BufferedWriter(new OutputStreamWriter(o, 'UTF-8'), 1 << 16)
    String ln
    def dong = caFile ? [r.text].iterator() : null
    while ((ln = caFile ? (dong.hasNext() ? dong.next() : null) : r.readLine()) != null) {
      if (!ln.trim()) continue
      def d = new LinkedHashMap(js.parseText(ln))
      d.each { k, v -> if (v instanceof List || v instanceof Map) d[k] = gen.toJson(v) }
      if (raw) d['_raw'] = ln.trim()
      w.write(gen.toJson(d)); w.newLine()
    }
    w.flush()
  } as StreamCallback)
  session.transfer(ff, REL_SUCCESS)
} catch (Exception e) {
  log.error('Chuyen mang/dict sang JSON loi: ' + e, e)
  session.transfer(ff, REL_FAILURE)
}"""

NGUON = {
    "ecb": dict(
        bang="ecb__fx_daily", prefix="ecb/fx_hist/", loai="json", dong=None,
        cot=["date", "currency", "rate_per_eur"],
        mo_ta="Tỷ giá tham chiếu ECB: 1 EUR = rate_per_eur đơn vị currency, mỗi ngày làm việc"),
    "uci": dict(
        bang="uci_retail__invoices", prefix="uci_retail/invoices/", loai="csv", dong=1067371,
        cot=[safe(c) for c in ("Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price",
                               "Customer ID", "Country")],
        mo_ta="UCI Online Retail II (UK): mỗi dòng là một dòng hoá đơn, giữ nguyên văn CSV"),
    "bitext": dict(
        bang="bitext__corpus", prefix="bitext/corpus/", loai="csv", dong=26872,
        cot=["flags", "instruction", "category", "intent", "response"],
        mo_ta="Bitext customer support: câu khách viết, intent, câu trả lời mẫu"),
    "meta": dict(
        bang="amazon__item_metadata", prefix="amazon/meta/", loai="json", dong=247721, gz=True,
        cot=["parent_asin", "main_category", "title", "subtitle", "author", "average_rating", "rating_number", "price",
             "store", "features", "description", "categories", "details", "images", "videos", "bought_together", "_raw"],
        mo_ta="Amazon Reviews 2023 - metadata sản phẩm; mảng/dict giữ dạng chuỗi JSON, _raw = nguyên văn"),
    "reviews": dict(
        bang="amazon__reviews", prefix="amazon/reviews/", loai="json", dong=4630032, gz=True,
        cot=["rating", "title", "text", "images", "asin", "parent_asin", "user_id", "timestamp", "helpful_vote",
             "verified_purchase"],
        mo_ta="Amazon Reviews 2023 - review; images giữ dạng chuỗi JSON, timestamp = epoch mili giây"),
    # Hai nguồn do generator ghi (data_design/07): chưa có file thì luồng cứ quét chờ
    "tickets": dict(
        bang="support__tickets", prefix="support/tickets/", loai="json", dong=None, cho_trong=True,
        cot=["ticket_id", "market", "customer_id", "channel", "created_at", "text", "_raw"],
        mo_ta="Ticket CSKH của khách shop (VN, US), câu lấy từ Bitext"),
    "manifest": dict(
        bang="generator__manifest", prefix="generator/manifest/", loai="json", dong=None, cho_trong=True, ca_file=True,
        cot=["run_id", "mode", "markets", "seed", "window", "started_at", "ended_at", "counts", "injected",
             "ticket_labels", "schema_version", "_raw"],
        mo_ta="Generator đã chèn lỗi gì, nhãn thật của ticket; 1 dòng = 1 lần chạy, phần lồng nhau là chuỗi JSON"),
}


def dung(f):
    f.tao_pg(0, 500, "Bucket landing → bronze. Dựng bằng data_flow/ingestion/nifi_flows/file_landing.py")
    f.dich_vu_chung()
    khoa = f.cs("processors.aws.credentials.provider.service.AWSCredentialsProviderControllerService",
                "S3 landing (user nifi, chỉ đọc)",
                {"Access Key ID": "nifi", "Secret Access Key": E["S3_NIFI_SECRET"]})
    doc_csv = f.cs("csv.CSVReader", "Đọc CSV theo ${avro.schema}", {
        "Schema Access Strategy": "schema-text-property", "Schema Text": "${avro.schema}",
        "CSV Format": "rfc-4180", "Treat First Line as Header": "true", "Ignore CSV Header Column Names": "true",
        "Trim Fields": "false", "Character Set": "UTF-8"})
    s3 = {"Region": E.get("S3_REGION", "us-east-1"), "AWS Credentials Provider Service": khoa,
          "Endpoint Override URL": "http://object-storage:9000", "Use Path Style Access": "true"}
    upd = "org.apache.nifi.processors.attributes.UpdateAttribute"

    ghi, hong, _ = f.duoi(3360, 0)
    tra = f.proc("LookupAttribute", "Tra file đã nạp chưa", {"Lookup Service": f.tra_moc, "Include Empty Values": "false"},
                 dong={"moc_cu": "${table_key}"}, x=960, y=0)
    moi = f.proc("RouteOnAttribute", "File mới?", dong={
        "moi": "${filename:endsWith('/'):not():and(${moc_cu:equals(${checkpoint_moi}):not()})}"},
        auto=("unmatched",), x=960, y=260, ghi_chu="unmatched = file đã nạp (cùng đường dẫn + etag): bỏ qua")
    lay = f.proc(f"{PKG}.processors.aws.s3.FetchS3Object", "Lấy file", s3, retry=("failure",), x=960, y=520)
    loai = f.proc("RouteOnAttribute", "Cần xử lý gì trước?", dong={
        "gz": "${nen:equals('gz')}", "csv": "${nen:isEmpty():and(${loai:equals('csv')})}",
        "ecb": "${nen:isEmpty():and(${target_table:equals('ecb__fx_daily')})}",
        "json": "${nen:isEmpty():and(${loai:equals('json')}):and(${target_table:equals('ecb__fx_daily'):not()})}"}, x=960, y=780)
    gz = f.proc(f"{STD}.CompressContent", "Giải nén gz", {"Mode": "decompress", "Compression Format": "gzip"},
                x=1440, y=780)
    chuoi = f.groovy("Mảng/dict → chuỗi JSON", GROOVY_JSON, x=1920, y=780)
    ecb = f.groovy("ECB: bảng ngang → dọc", GROOVY_ECB, x=1440, y=1040)

    gia_tri = {"/_ingest_ts": "${now():format(\"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'\", 'UTC')}",
               "/_source": "s3://${s3.bucket}", "/_batch_id": "${batch_id}", "/_op": "I",
               "/_file_path": "${table_key}", "/_file_size": "${s3.length}",
               "/_file_modified_ts": "${s3.lastModified:toNumber():format(\"yyyy-MM-dd'T'HH:mm:ss'Z'\", 'UTC')}"}
    ur = f"{STD}.UpdateRecord"
    cot_csv = f.proc(ur, "CSV: thêm cột kỹ thuật", {"Record Reader": doc_csv, "Record Writer": f.ghi_json},
                     dong=gia_tri, x=2880, y=0)
    cot_json = f.proc(ur, "JSON: thêm cột kỹ thuật", {"Record Reader": f.doc_json, "Record Writer": f.ghi_json},
                      dong=gia_tri, x=2880, y=520)
    dem = f.proc(upd, "Số dòng", dong={"row_count": "${record.count}"}, x=2880, y=260)
    hong_dau = f.proc(upd, "Lỗi trước khi ghi", dong={"buoc_loi": "Đọc/chuyển đổi file"}, x=2880, y=1040)

    for i, (ten, n) in enumerate(NGUON.items()):
        ls = f.proc(f"{PKG}.processors.aws.s3.ListS3", f"Quét {ten}", {
            "Bucket": "landing", "Prefix": n["prefix"], "List Type": "2", "Minimum Object Age": "10 sec", **s3},
            period="5 min", x=0, y=i * 260)
        kb = f.proc(upd, f"Khai báo {ten}", dong={
            "table_key": "landing/${filename}", "target_table": n["bang"], "mode": "FILE", "loai": n["loai"],
            "nen": "gz" if n.get("gz") else "", "them_raw": str("_raw" in n["cot"]).lower(),
            "ca_file": str(bool(n.get("ca_file"))).lower(), "checkpoint_moi": "${s3.etag}",
            "started_at": "${now():format(\"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'\", 'UTC')}",
            "batch_id": n["bang"] + "-${now():format('yyyyMMddHHmmss', 'UTC')}-${uuid:substring(0, 8)}",
            "avro.schema": schema_chuoi(n["bang"], n["cot"] + TECH_FILE)}, x=480, y=i * 260)
        f.noi(ls, kb, "success")
        f.noi(kb, tra, "success")
    f.noi(tra, moi, "matched", "unmatched")
    f.noi(tra, hong_dau, "failure")
    f.noi(moi, lay, "moi")
    f.noi(lay, loai, "success")
    f.noi(loai, gz, "gz")
    f.noi(loai, cot_csv, "csv")
    f.noi(loai, ecb, "ecb")
    f.noi(loai, chuoi, "json")
    f.noi(loai, hong_dau, "unmatched")
    f.noi(gz, chuoi, "success")
    f.noi(chuoi, cot_json, "success")
    f.noi(ecb, cot_json, "success")
    for p in (lay, gz, chuoi, ecb, cot_csv, cot_json):
        f.noi(p, hong_dau, "failure")
    for p in (cot_csv, cot_json):
        f.noi(p, dem, "success")
    f.noi(dem, ghi, "success")
    f.noi(hong_dau, hong, "success")
    f.bat_dich_vu()


def file_trong_bucket(prefix, cho_trong=False):
    code, out = compose("exec", "-T", "object-storage", "sh", "-c",
                        'mc alias set l http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && '
                        f'mc find l/landing/{prefix} 2>/dev/null')
    fs = [ln[len("l/"):] for ln in out.splitlines() if ln.startswith("l/landing/") and not ln.endswith("/")]
    if not fs and cho_trong:
        return set()
    if code != 0 or not fs:
        sys.exit(f"Không thấy file nào ở landing/{prefix} (bước đẩy lên landing: data_flow/sources/download/README.md)")
    return set(fs)


def da_nap(bang):
    """{file: số dòng} của lần nạp SUCCESS gần nhất mỗi file."""
    rows = psql(f"SELECT DISTINCT ON (table_key) table_key || '|' || coalesce(row_count, 0) FROM ingest_log "
                f"WHERE target_table = '{bang}' AND status = 'SUCCESS' ORDER BY table_key, id DESC")
    return {r.rsplit("|", 1)[0]: int(r.rsplit("|", 1)[1]) for r in rows}


def kiem(ten_nguon):
    print("Đối chiếu: file ở landing ↔ sổ nạp ↔ bảng bronze ↔ số dòng đã biết của nguồn")
    hong = 0
    for ten in ten_nguon:
        n = NGUON[ten]
        fs, nap = file_trong_bucket(n["prefix"], n.get("cho_trong")), da_nap(n["bang"])
        so = sum(v for k, v in nap.items() if k in fs)
        co_bang = trino_so(f"SELECT count(*) FROM iceberg.information_schema.tables WHERE table_schema = 'bronze' "
                           f"AND table_name = '{n['bang']}'")
        br = trino_so(f"SELECT count(*) FROM iceberg.bronze.{n['bang']}") if co_bang else 0
        thieu = len(fs - set(nap))
        ok = not thieu and br == so and n["dong"] in (None, br)
        hong += not ok
        print(f"  {'OK  ' if ok else 'LỆCH'}  bronze.{n['bang']:24} {len(fs) - thieu}/{len(fs)} file | sổ {so:,} | "
              f"bronze {br:,} | nguồn {format(n['dong'], ',') if n['dong'] else '(không cố định)'}")
    return hong


def main():
    ap = argparse.ArgumentParser(description="landing → bronze")
    ap.add_argument("nguon", nargs="*", help=f"{' '.join(NGUON)} (bỏ trống = tất cả)")
    ap.add_argument("--kiem", action="store_true", help="chỉ đối chiếu số dòng")
    ap.add_argument("--tao-lai", action="store_true", help="xoá process group rồi dựng lại")
    ap.add_argument("--cho", type=int, default=3600, help="giây tối đa chờ")
    a = ap.parse_args()
    la = [x for x in a.nguon if x not in NGUON]
    if la:
        ap.error(f"không có nguồn {la}; chọn trong: {', '.join(NGUON)}")
    chon = a.nguon or list(NGUON)
    if a.kiem:
        sys.exit(1 if kiem(chon) else 0)
    if not E.get("S3_NIFI_SECRET"):
        sys.exit("Thiếu S3_NIFI_SECRET trong .env — chạy `make env` rồi `docker compose up -d object-storage-init`.")

    print("1. Bảng bronze")
    can = {t: file_trong_bucket(NGUON[t]["prefix"], NGUON[t].get("cho_trong")) for t in chon}
    for t in chon:
        tao_bang(NGUON[t]["bang"], NGUON[t]["cot"] + TECH_FILE, NGUON[t]["mo_ta"])

    print("2. Luồng NiFi")
    f = Flow(PG_NAME)
    dang_quet = set()
    if f.pg and a.tao_lai:
        dang_quet = {n for n, p in f.cac_proc().items() if n.startswith("Quét ") and p["state"] == "RUNNING"}
        f.xoa_pg()
    if f.pg:
        print(f"  Đã có process group {PG_NAME} — dùng lại (dựng lại: --tao-lai)")
    else:
        dung(f)
    if f.loi():
        f.bao_loi()
    bat = {f"Quét {t}" for t in chon} | dang_quet
    f.chay(tru={f"Quét {t}" for t in NGUON} - bat)
    print(f"  OK  đang quét: {', '.join(sorted(x[5:] for x in bat))}")

    print(f"3. Chờ nạp (tối đa {a.cho} s; Ctrl+C chỉ dừng theo dõi, NiFi vẫn chạy)")
    t0, truoc = time.time(), None
    while time.time() - t0 < a.cho:
        tt = " | ".join(f"{t} {len(can[t] & set(da_nap(NGUON[t]['bang'])))}/{len(can[t])} file" for t in chon)
        if tt != truoc:
            print(f"  {int(time.time() - t0):5d}s  {tt}", flush=True)
            truoc = tt
        if f.loi():
            f.bao_loi()
        if int(time.time() - t0) % 60 < 11 and time.time() - t0 > 60 and f.bulletins():
            print("         cảnh báo gần nhất:", f.bulletins()[-1][:250], flush=True)
        if all(can[t] <= set(da_nap(NGUON[t]["bang"])) for t in chon):
            break
        time.sleep(10)
    else:
        print("  Hết thời gian chờ, NiFi vẫn đang nạp. Xem lại sau bằng --kiem.")

    print("4. ", end="")
    if kiem(chon):
        sys.exit("Còn lệch — xem dòng LỆCH ở trên.")
    print("XONG.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit("\nĐã dừng theo dõi. NiFi vẫn nạp tiếp; xem bằng --kiem.")
