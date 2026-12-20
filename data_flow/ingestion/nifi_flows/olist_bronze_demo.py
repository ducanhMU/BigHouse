#!/usr/bin/env python3
"""[ĐÃ THAY bằng om_db.py, giữ để tham khảo] Luồng batch Olist: src-olist-db (9 bảng schema olist) → NiFi → bronze.olist__* (data_design/01 §1; nạp FULL, mỗi lần một lô).

Chạy trên server, quyền root, trong /opt/lakehouse:
    python3 data_flow/ingestion/nifi_flows/olist_bronze_demo.py             # tạo luồng (nếu chưa có) + nạp 1 lần
    python3 data_flow/ingestion/nifi_flows/olist_bronze_demo.py --chi-chay  # chỉ nạp thêm 1 lần (bronze append 1 lô mới)
    python3 data_flow/ingestion/nifi_flows/olist_bronze_demo.py --tao-lai   # xoá process group cũ, tạo lại từ đầu
Chạy từ clone riêng (~/lakehouse) mà vẫn dùng .env và compose của bản chạy chính:
    sudo LAKEHOUSE_ROOT=/opt/lakehouse python3 ~/lakehouse/data_flow/ingestion/nifi_flows/olist_bronze_demo.py

Bản demo, khác bản đích ở data_design:
- Danh sách bảng ghi cứng ở đây; bản đích đọc từ OpenMetadata (QĐ-003).
- Nạp toàn bộ bảng mỗi lần (append một lô); bản đích INCREMENTAL theo updated_at + checkpoint.
- Mọi cột nguồn lưu dạng chuỗi nguyên văn (CAST AS text) để không lệch kiểu khi ghi Iceberg; silver ép kiểu.
"""
import argparse
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.environ.get("LAKEHOUSE_ROOT") or os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "infra", "scripts", "kiem-tra"))
os.chdir(ROOT)
from kiem_tra import E, compose, trino  # noqa: E402
from nifi_api import NiFi  # noqa: E402

DB = "src-olist-db"
SRC_SCHEMA = "olist"
# bảng bronze -> bảng nguồn (doc: mọi bảng nạp FULL, mỗi lần nạp là một lô _batch_id)
TABLES = {f"olist__{t}": t for t in (
    "geolocation", "product_category_name_translation", "customers", "sellers", "products",
    "orders", "order_items", "order_payments", "order_reviews")}
PG_NAME = "bronze__olist_batch"   # process group mới; "bronze__olist_demo" (P0, 2 bảng) để nguyên
TECH = ["_ingest_ts", "_source", "_batch_id", "_op", "_op_ts"]


def psql(sql, db="postgres"):
    code, out = compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres",
                        "-d", db, "-At", input_=sql)
    if code != 0:
        sys.exit(f"psql lỗi ({db}): {out[-800:]}")
    return out


def norm(x):
    return re.sub(r"[^a-z0-9]", "", x.lower())


def safe(c):
    return re.sub(r"[^a-z0-9_]", "_", c.strip().lower())


# ------------------------------------------------------------------ PostgreSQL: user chỉ đọc cho NiFi
def chuan_bi_pg():
    pw = E.get("PG_NIFI_SRC_PASSWORD") or sys.exit("Thiếu PG_NIFI_SRC_PASSWORD trong .env — chạy `make env` trước.")
    psql(f"""DO $$BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='nifi_src') THEN CREATE ROLE nifi_src LOGIN; END IF; END$$;
ALTER ROLE nifi_src WITH LOGIN PASSWORD '{pw}' CONNECTION LIMIT 10;
GRANT CONNECT ON DATABASE "{DB}" TO nifi_src;""")
    psql(f"""GRANT USAGE ON SCHEMA {SRC_SCHEMA} TO nifi_src;
GRANT SELECT ON ALL TABLES IN SCHEMA {SRC_SCHEMA} TO nifi_src;
DO $$DECLARE o text; BEGIN
  SELECT nspowner::regrole::text INTO o FROM pg_namespace WHERE nspname='{SRC_SCHEMA}';
  EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA {SRC_SCHEMA} GRANT SELECT ON TABLES TO nifi_src', o);
END$$;""", DB)
    print("  OK  user nifi_src chỉ đọc schema olist")


def cot_nguon(t):
    out = psql(f"SELECT 'COL:' || column_name FROM information_schema.columns "
               f"WHERE table_schema='{SRC_SCHEMA}' AND table_name='{t}' ORDER BY ordinal_position", DB)
    cols = [ln[4:] for ln in out.splitlines() if ln.startswith("COL:")]
    if not cols:
        sys.exit(f"Không thấy bảng {SRC_SCHEMA}.{t} trong {DB}")
    return cols


def dem_nguon(t):
    out = psql(f"SELECT 'N:' || count(*) FROM {SRC_SCHEMA}.{t}", DB)
    return int(next(ln[2:] for ln in out.splitlines() if ln.startswith("N:")))


def sql_cho(src, cols, bronze):
    sel = ",\n  ".join(f'CAST("{c}" AS text) AS {safe(c)}' for c in cols)
    return (f"SELECT\n  {sel},\n"
            f"  to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS _ingest_ts,\n"
            f"  'pg:{DB}/{SRC_SCHEMA}.{src}' AS _source,\n"
            f"  '{bronze}-${{now():format(\"yyyyMMddHHmmss\")}}' AS _batch_id,\n"
            f"  'I' AS _op,\n  CAST(NULL AS text) AS _op_ts\n"
            f"FROM {SRC_SCHEMA}.{src}")


# ------------------------------------------------------------------ Trino: bảng bronze
def tao_bang_bronze(bronze, src, fields):
    ddl = ", ".join(f"{f} varchar" for f in fields)
    code, out = trino(f"CREATE TABLE IF NOT EXISTS iceberg.bronze.{bronze} ({ddl}) "
                      f"COMMENT 'Bronze (demo P0): cột nguồn dạng chuỗi nguyên văn, NiFi nạp từ {DB}.{SRC_SCHEMA}.{src}'")
    if code != 0:
        sys.exit(f"Trino tạo bảng lỗi: {out[-500:]}")
    print(f"  OK  bảng iceberg.bronze.{bronze} ({len(fields)} cột)")


def trino_so(sql):
    code, out = trino(sql)
    nums = re.findall(r'"(\d+)"', out)
    return int(nums[-1]) if code == 0 and nums else None


# ------------------------------------------------------------------ NiFi
class Flow:
    def __init__(self):
        self.nf = NiFi("https://127.0.0.1:8444", E["NIFI_USERNAME"], E["NIFI_PASSWORD"])

    @staticmethod
    def resolve(desc, wanted):
        """Đổi nhãn thuộc tính (tên hoặc tên hiển thị, có thể nhiều phương án) sang khoá thật của NiFi."""
        out = {}
        for labels, val in wanted.items():
            labels = labels if isinstance(labels, tuple) else (labels,)
            key = None
            for lab in labels:
                l = norm(lab)       # so khớp bỏ qua hoa/thường, khoảng trắng, dấu câu ("FlowFile" = "Flow File")
                exact = [k for k, d in desc.items() if l in (norm(k), norm(d.get("displayName") or ""))]
                part = [k for k, d in desc.items() if l in norm(k) or l in norm(d.get("displayName") or "")]
                key = (exact or (part if len(part) == 1 else [None]))[0]
                if key:
                    break
            if not key:
                sys.exit(f"Không tìm thấy thuộc tính {labels}. Có: {sorted(desc)}")
            out[key] = val
        return out

    def cs(self, pg, type_, name, props=None):
        c = self.nf.create_cs(pg, type_, name)
        if props:
            desc = self.nf.call("GET", f"/controller-services/{c['id']}")["component"]["descriptors"]
            self.nf.update_cs(c, self.resolve(desc, props))
        return c

    def proc(self, pg, type_, name, props=None, auto=(), period=None, x=0, y=0):
        p = self.nf.create_proc(pg, type_, name, x=x, y=y)
        cur = self.nf.call("GET", f"/processors/{p['id']}")
        cfg = {"autoTerminatedRelationships": list(auto)}
        if props:
            cfg["properties"] = self.resolve(cur["component"]["config"]["descriptors"], props)
        if period:
            cfg["schedulingPeriod"] = period
        return self.nf.call("PUT", f"/processors/{p['id']}", {
            "revision": cur["revision"], "component": {"id": p["id"], "config": cfg}})

    def tim_pg(self):
        root = self.nf.root_id()
        for g in self.nf.call("GET", f"/flow/process-groups/{root}")["processGroupFlow"]["flow"]["processGroups"]:
            if g["component"]["name"] == PG_NAME:
                return g["component"]["id"]
        return None

    def xoa_pg(self, pg):
        nf = self.nf
        nf.call("PUT", f"/flow/process-groups/{pg}", {"id": pg, "state": "STOPPED"})
        time.sleep(3)
        nf.call("PUT", f"/flow/process-groups/{pg}/controller-services", {"id": pg, "state": "DISABLED"})
        try:
            r = nf.call("POST", f"/process-groups/{pg}/empty-all-connections-requests")
            time.sleep(3)
            nf.call("DELETE", f"/process-groups/{pg}/empty-all-connections-requests/{r['dropRequest']['id']}")
        except RuntimeError as e:
            print("  (bỏ qua xoá hàng đợi:", str(e)[:120], ")")
        for _ in range(30):
            css = nf.call("GET", f"/flow/process-groups/{pg}/controller-services")["controllerServices"]
            if all(c["component"]["state"] == "DISABLED" for c in css):
                break
            time.sleep(1)
        ver = nf.call("GET", f"/process-groups/{pg}")["revision"]["version"]
        nf.call("DELETE", f"/process-groups/{pg}?version={ver}&disconnectedNodeAcknowledged=false")
        print("  OK  đã xoá process group cũ")

    def tao(self, bang):
        nf = self.nf
        pg = nf.create_pg(nf.root_id(), PG_NAME, 0, 0)["id"]
        print(f"  OK  process group {PG_NAME}")
        pkg = "org.apache.nifi"
        dbcp = self.cs(pg, f"{pkg}.dbcp.DBCPConnectionPool", "src-olist-db (nifi_src, chỉ đọc)", {
            "Database Connection URL": f"jdbc:postgresql://postgres:5432/{DB}",
            "Database Driver Class Name": "org.postgresql.Driver",
            ("Database Driver Location(s)", "Database Driver Location"): f"/opt/nifi/jdbc/postgresql-{E['PG_JDBC_VERSION']}.jar",
            "Database User": "nifi_src",
            "Password": E["PG_NIFI_SRC_PASSWORD"],
        })
        writer = self.cs(pg, f"{pkg}.json.JsonRecordSetWriter", "JSON writer")
        s3io = self.cs(pg, f"{pkg}.services.iceberg.aws.S3IcebergFileIOProvider", "S3 (vended credentials)", {
            "Authentication Strategy": "VENDED_CREDENTIALS", "Endpoint URL": "http://object-storage:9000",
            "Path Style Access": "true", "Client Region": E.get("S3_REGION", "us-east-1")})
        catalog = self.cs(pg, f"{pkg}.services.iceberg.catalog.RESTIcebergCatalog", "Lakekeeper", {
            "Catalog URI": "http://lakekeeper:8181/catalog", "File IO Provider": s3io["id"],
            "Access Delegation Strategy": "vended-credentials", "Authentication Strategy": "BEARER",
            "Bearer Token": "khong-dung-gd1", "Warehouse Location": E.get("LAKEKEEPER_WAREHOUSE", "lakehouse")})
        pw = self.cs(pg, f"{pkg}.services.iceberg.parquet.ParquetIcebergWriter", "Parquet")

        procs = {}
        for row, (bronze, (src, cols, fields)) in enumerate(bang.items()):
            y = row * 420
            schema = json.dumps({"type": "record", "name": bronze, "fields": [
                {"name": f, "type": ["null", "string"], "default": None} for f in fields]})
            reader = self.cs(pg, f"{pkg}.json.JsonTreeReader", f"Reader {bronze}", {
                "Schema Access Strategy": "schema-text-property", "Schema Text": schema})
            gen = self.proc(pg, f"{pkg}.processors.standard.GenerateFlowFile", f"Kích hoạt {bronze}",
                            period="1 day", x=0, y=y)
            sql = self.proc(pg, f"{pkg}.processors.standard.ExecuteSQLRecord", f"Đọc {SRC_SCHEMA}.{src}", {
                "Database Connection Pooling Service": dbcp["id"],
                ("SQL Query", "SQL select query"): sql_cho(src, cols, bronze),
                "Record Writer": writer["id"],
                ("Max Rows Per FlowFile", "Max Rows Per Flow File"): "50000"}, x=420, y=y)
            put = self.proc(pg, f"{pkg}.processors.iceberg.PutIcebergRecord", f"Ghi bronze.{bronze}", {
                "Iceberg Catalog": catalog["id"], "Iceberg Writer": pw["id"], "Record Reader": reader["id"],
                "Namespace": "bronze", "Table Name": bronze}, x=840, y=y)
            ok = self.proc(pg, f"{pkg}.processors.standard.LogAttribute", f"Đã ghi {bronze}",
                           auto=("success",), x=1260, y=y)
            loi = self.proc(pg, f"{pkg}.processors.standard.LogAttribute", f"LỖI {bronze} — xem hàng đợi",
                            auto=("success",), x=840, y=y + 220)
            nf.connect(pg, gen, sql, ["success"])
            nf.connect(pg, sql, put, ["success"])
            nf.connect(pg, put, ok, ["success"])
            c_loi = nf.connect(pg, put, loi, ["failure"])
            nf.connect(pg, sql, loi, ["failure"])
            procs[bronze] = {"gen": gen, "chay": [sql, put, ok], "loi_conn": c_loi}
        for c in (dbcp, writer, s3io, catalog, pw):
            nf.enable_cs(c)
        for css in nf.call("GET", f"/flow/process-groups/{pg}/controller-services")["controllerServices"]:
            if css["component"]["state"] != "ENABLED":
                nf.enable_cs(css["component"])
        print("  OK  controller service đã bật")
        return pg

    def chay(self, pg):
        nf = self.nf
        flow = nf.call("GET", f"/flow/process-groups/{pg}")["processGroupFlow"]["flow"]
        by_name = {p["component"]["name"]: p["component"] for p in flow["processors"]}
        for name, p in by_name.items():
            if name.startswith(("Đọc ", "Ghi ", "Đã ghi ")) and p["state"] != "RUNNING":
                try:
                    nf.run_proc(p)
                except RuntimeError as e:
                    errs = nf.call("GET", f"/processors/{p['id']}")["component"].get("validationErrors")
                    sys.exit(f"Không chạy được '{name}': {errs or e}")
        for name, p in by_name.items():
            if name.startswith("Kích hoạt "):
                nf.run_once(p)
                print(f"  OK  kích hoạt 1 lần nạp: {name[10:]}")
        return {c["component"]["source"]["name"]: c["id"] for c in flow["connections"]
                if c["component"]["destination"]["name"].startswith("LỖI")}

    def loi(self, pg):
        n = 0
        for c in self.nf.call("GET", f"/flow/process-groups/{pg}")["processGroupFlow"]["flow"]["connections"]:
            if c["component"]["destination"]["name"].startswith("LỖI"):
                n += c["status"]["aggregateSnapshot"]["flowFilesQueued"]
        return n

    def bulletins(self, pg):
        b = self.nf.call("GET", f"/flow/bulletin-board?groupId={pg}&limit=10")["bulletinBoard"]["bulletins"]
        return [f"{x['bulletin']['sourceName']}: {x['bulletin']['message'][:300]}" for x in b if "bulletin" in x]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tao-lai", action="store_true", help="xoá process group cũ rồi tạo lại")
    ap.add_argument("--chi-chay", action="store_true", help="chỉ kích hoạt thêm 1 lần nạp")
    ap.add_argument("--cho", type=int, default=900, help="giây tối đa chờ nạp xong")
    a = ap.parse_args()

    print("1. Chuẩn bị nguồn và bảng bronze")
    chuan_bi_pg()
    bang = {}
    for bronze, src in TABLES.items():
        cols = cot_nguon(src)
        fields = [safe(c) for c in cols] + TECH
        bang[bronze] = (src, cols, fields)
        tao_bang_bronze(bronze, src, fields)

    print("2. NiFi")
    f = Flow()
    pg = f.tim_pg()
    if pg and a.tao_lai:
        f.xoa_pg(pg)
        pg = None
    if pg and not a.chi_chay:
        print(f"  Đã có process group {PG_NAME} — dùng lại (muốn dựng lại: --tao-lai)")
    if not pg:
        pg = f.tao(bang)
    truoc = {b: trino_so(f"SELECT count(DISTINCT _batch_id) FROM iceberg.bronze.{b}") or 0 for b in TABLES}
    f.chay(pg)

    print(f"3. Chờ nạp xong (tối đa {a.cho} s)")
    nguon = {b: dem_nguon(src) for b, src in TABLES.items()}
    t0 = time.time()
    xong = {}
    while time.time() - t0 < a.cho:
        time.sleep(10)
        for b in TABLES:
            if b in xong:
                continue
            lo = trino_so(f"SELECT count(DISTINCT _batch_id) FROM iceberg.bronze.{b}") or 0
            if lo > truoc[b]:
                n = trino_so(f"SELECT count(*) FROM iceberg.bronze.{b} "
                             f"WHERE _batch_id = (SELECT max(_batch_id) FROM iceberg.bronze.{b})") or 0
                print(f"  {int(time.time() - t0):4d}s  bronze.{b}: lô mới {n}/{nguon[b]} dòng")
                if n >= nguon[b]:
                    xong[b] = n
        if f.loi(pg):
            print("  CÓ LỖI trong luồng NiFi:")
            for m in f.bulletins(pg):
                print("   -", m)
            sys.exit(f"Mở NiFi (https://localhost:8444/nifi) → process group {PG_NAME} → hàng đợi trước 'LỖI …' để xem chi tiết.")
        if len(xong) == len(TABLES):
            break
    print("4. Kết quả")
    for b, src in TABLES.items():
        print(f"  {SRC_SCHEMA}.{src}: nguồn {nguon[b]} dòng → bronze.{b} lô mới nhất {xong.get(b, 'CHƯA XONG')} "
              f"(tổng {trino_so(f'SELECT count(*) FROM iceberg.bronze.{b}')} dòng, "
              f"{trino_so(f'SELECT count(DISTINCT _batch_id) FROM iceberg.bronze.{b}')} lô)")
    if len(xong) != len(TABLES):
        sys.exit("Chưa nạp xong trong thời gian chờ — xem NiFi UI, hoặc chạy lại với --cho 1800.")
    print("XONG. Bước tiếp: chạy DAG ecom__p0__olist_batch (silver 4 bước + gold).")


if __name__ == "__main__":
    main()
