"""Phần dùng chung để dựng luồng nạp bronze trên NiFi (QĐ-002, QĐ-003): file_landing.py và om_db.py gọi.

Mọi luồng dồn về một "đuôi" giống nhau, điều khiển bằng thuộc tính (attribute) của FlowFile:

  Ghi bronze ─► [FULL] xoá lô cũ ─► ký sổ (ingest_log + checkpoint, một giao dịch) ─► báo Airflow (Asset event)
       └ lỗi ─► ký sổ FAILED ─► hàng đợi "LỖI" (FlowFile nằm lại, không mất)

  Thuộc tính cần có trước khi vào đuôi:
    table_key       khoá trong ingest_checkpoint (landing/<đường dẫn file> hoặc <nguồn>.<schema>.<bảng>)
    target_table    tên bảng trong schema bronze
    avro.schema     schema bản ghi (mọi cột là chuỗi)
    mode            FILE | FULL | INCREMENTAL | STREAM
    batch_id, started_at, row_count
    checkpoint_moi  mốc mới (etag của file / giá trị lớn nhất của cột tăng dần); rỗng với FULL
"""
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.environ.get("LAKEHOUSE_ROOT") or os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "infra", "scripts", "kiem-tra"))
os.chdir(ROOT)
from kiem_tra import E, compose, trino  # noqa: E402,F401
from nifi_api import NiFi  # noqa: E402

TECH = ["_ingest_ts", "_source", "_batch_id", "_op", "_op_ts"]
STD = "org.apache.nifi.processors.standard"
PKG = "org.apache.nifi"
# Bí mật: NiFi đọc từ biến môi trường của container lúc chạy
AIRFLOW = "http://airflow-apiserver:8080"
LOI = "LỖI — xem hàng đợi"

# Một câu duy nhất = một giao dịch: checkpoint chỉ đổi khi lần nạp SUCCESS được ghi vào sổ.
SQL_KY_SO = """WITH moi AS (
  SELECT ?::text AS table_key, ?::text AS target_table, ?::text AS mode, ?::text AS batch_id,
         ?::timestamptz AS started_at, nullif(?, '')::bigint AS row_count, ?::text AS status,
         nullif(?, '') AS message, nullif(?, '') AS moc
), ck AS (
  INSERT INTO ingest_checkpoint (table_key, checkpoint_value, updated_at)
  SELECT table_key, moc, now() FROM moi WHERE status = 'SUCCESS' AND moc IS NOT NULL
  ON CONFLICT (table_key) DO UPDATE SET checkpoint_value = excluded.checkpoint_value, updated_at = now()
)
INSERT INTO ingest_log (table_key, target_table, mode, batch_id, started_at, finished_at, row_count, status, message)
SELECT table_key, target_table, mode, batch_id, started_at, now(), row_count, status, message FROM moi"""


def norm(x):
    return re.sub(r"[^a-z0-9]", "", x.lower())


def safe(c):
    return re.sub(r"[^a-z0-9_]", "_", c.strip().lower())


def schema_chuoi(ten, cot):
    return json.dumps({"type": "record", "name": ten, "fields": [
        {"name": c, "type": ["null", "string"], "default": None} for c in cot]})


def psql(sql, db="nifi"):
    code, out = compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres",
                        "-d", db, "-At", input_=sql)
    if code != 0:
        sys.exit(f"psql lỗi ({db}): {out[-800:]}")
    return [ln for ln in out.splitlines() if ln]


def trino_chay(sql):
    code, out = trino(sql)
    if code != 0:
        sys.exit(f"Trino lỗi: {out[-600:]}\n  câu: {sql[:200]}")
    return out


def trino_so(sql):
    nums = re.findall(r'"(\d+)"', trino_chay(sql))
    return int(nums[-1]) if nums else None


def tao_bang(ten, cot, mo_ta):
    """Bronze: mọi cột là chuỗi nguyên văn, chia phân vùng theo ngày của _ingest_ts (10 ký tự đầu)."""
    ddl = ", ".join(f'"{c}" varchar' for c in cot)
    mo_ta = mo_ta.replace("'", "''")
    trino_chay(f"CREATE TABLE IF NOT EXISTS iceberg.bronze.{ten} ({ddl}) COMMENT '{mo_ta}' "
               f"WITH (partitioning = ARRAY['truncate(_ingest_ts, 10)'])")
    # Bảng đã có từ trước mà thiếu cột: NiFi vẫn ghi thành công nhưng BỎ MẤT cột đó, không báo gì ⇒ thêm ngay.
    co = set(re.findall(r'"([^"]+)"', trino_chay(
        f"SELECT column_name FROM iceberg.information_schema.columns WHERE table_schema = 'bronze' AND table_name = '{ten}'")))
    thieu = [c for c in cot if c not in co]
    for c in thieu:
        trino_chay(f'ALTER TABLE iceberg.bronze.{ten} ADD COLUMN "{c}" varchar')
    print(f"  OK  bảng iceberg.bronze.{ten} ({len(cot)} cột)" + (f", vừa thêm: {', '.join(thieu)}" if thieu else ""))


class Flow:
    """Một process group. Tìm thuộc tính theo tên gần đúng để chịu được khác biệt nhãn giữa các bản NiFi 2.x."""

    co_nap_lai = "--tao-lai"

    def __init__(self, ten):
        self.ten = ten
        for lan in range(19):       # NiFi khởi động mất 1-2 phút
            try:
                self.nf = NiFi("https://127.0.0.1:8444", E["NIFI_USERNAME"], E["NIFI_PASSWORD"])
                break
            except OSError as e:
                if lan == 18 or getattr(e, "code", 0) in (400, 401, 403):
                    sys.exit(f"Không đăng nhập được NiFi: {e}. Kiểm `docker compose ps nifi` và NIFI_PASSWORD trong .env.")
                if lan == 0:
                    print("  Chờ NiFi khởi động...", flush=True)
                time.sleep(10)
        self.pg = self._tim()

    # ---- process group
    def _tim(self):
        root = self.nf.root_id()
        for g in self.nf.call("GET", f"/flow/process-groups/{root}")["processGroupFlow"]["flow"]["processGroups"]:
            if g["component"]["name"] == self.ten:
                return g["component"]["id"]
        return None

    def tao_pg(self, x, y, ghi_chu):
        root = self.nf.root_id()
        self.pg = self.nf.create_pg(root, self.ten, x, y)["id"]
        cur = self.nf.call("GET", f"/process-groups/{self.pg}")
        self.nf.call("PUT", f"/process-groups/{self.pg}", {
            "revision": cur["revision"], "component": {"id": self.pg, "comments": ghi_chu}})
        print(f"  OK  process group {self.ten}")

    def xoa_pg(self):
        nf, pg = self.nf, self.pg
        dang = self.dang_cho() - sum(self.loi().values())
        if dang:
            sys.exit(f"Process group {self.ten} còn {dang} FlowFile đang xử lý. Chờ xong rồi chạy lại.")
        nf.call("PUT", f"/flow/process-groups/{pg}", {"id": pg, "state": "STOPPED"})
        time.sleep(3)
        if self.loi():      # lần nạp lỗi chưa có checkpoint => dựng lại xong sẽ được nạp lại từ nguồn
            print(f"  Bỏ {sum(self.loi().values())} FlowFile trong hàng đợi LỖI (sẽ nạp lại từ nguồn)")
            r = nf.call("POST", f"/process-groups/{pg}/empty-all-connections-requests")["dropRequest"]
            for _ in range(30):
                if nf.call("GET", f"/process-groups/{pg}/empty-all-connections-requests/{r['id']}")["dropRequest"]["finished"]:
                    break
                time.sleep(1)
            nf.call("DELETE", f"/process-groups/{pg}/empty-all-connections-requests/{r['id']}")
        nf.call("PUT", f"/flow/process-groups/{pg}/controller-services", {"id": pg, "state": "DISABLED"})
        for _ in range(30):
            css = nf.call("GET", f"/flow/process-groups/{pg}/controller-services")["controllerServices"]
            if all(c["component"]["state"] == "DISABLED" for c in css):
                break
            time.sleep(1)
        ver = nf.call("GET", f"/process-groups/{pg}")["revision"]["version"]
        nf.call("DELETE", f"/process-groups/{pg}?version={ver}&disconnectedNodeAcknowledged=false")
        self.pg = None
        print(f"  OK  đã xoá process group {self.ten} (dữ liệu bronze, sổ nạp và checkpoint giữ nguyên)")

    # ---- thành phần
    @staticmethod
    def resolve(desc, wanted, dong=False):
        """Nhãn -> khoá thật của NiFi. dong=True: không thấy thì coi là thuộc tính động (tự đặt tên)."""
        out = {}
        for lab, val in wanted.items():
            n = norm(lab)
            key = next((k for k, d in desc.items() if n in (norm(k), norm(d.get("displayName") or ""))), None)
            if not key and not dong:
                sys.exit(f"Không tìm thấy thuộc tính '{lab}'. Có: {sorted(desc)}")
            out[key or lab] = val
        return out

    def cs(self, type_, name, props=None, dong=None, nhay_cam=()):
        """dong: thuộc tính động (tên nguyên văn)."""
        c = self.nf.create_cs(self.pg, f"{PKG}.{type_}", name)
        comp = {"id": c["id"]}
        if props or dong:
            desc = self.nf.call("GET", f"/controller-services/{c['id']}")["component"]["descriptors"]
            comp["properties"] = {**self.resolve(desc, props or {}), **(dong or {})}
            if nhay_cam:
                comp["sensitiveDynamicPropertyNames"] = list(nhay_cam)
            cur = self.nf.call("GET", f"/controller-services/{c['id']}")
            self.nf.call("PUT", f"/controller-services/{c['id']}", {"revision": cur["revision"], "component": comp})
        return c["id"]

    def proc(self, type_, name, props=None, dong=None, auto=(), period=None, cron=None, retry=(), x=0, y=0,
             ghi_chu=None):
        t = type_ if "." in type_ else f"{STD}.{type_}"
        p = self.nf.create_proc(self.pg, t, name, x=x, y=y)
        cur = self.nf.call("GET", f"/processors/{p['id']}")
        cfg = {"autoTerminatedRelationships": list(auto)}
        if props or dong:
            cfg["properties"] = {**self.resolve(cur["component"]["config"]["descriptors"], props or {}), **(dong or {})}
        if period:
            cfg["schedulingPeriod"] = period
        if cron:
            cfg.update(schedulingStrategy="CRON_DRIVEN", schedulingPeriod=cron)
        if retry:       # thử lại 2 lần, giãn cách tăng dần, rồi mới đi nhánh lỗi
            cfg.update(retriedRelationships=list(retry), retryCount=2, backoffMechanism="PENALIZE_FLOWFILE",
                       maxBackoffPeriod="5 mins")
        if ghi_chu:
            cfg["comments"] = ghi_chu
        return self.nf.call("PUT", f"/processors/{p['id']}", {
            "revision": cur["revision"], "component": {"id": p["id"], "config": cfg}})

    def _tu_ket_thuc(self, p, *rels):
        cur = self.nf.call("GET", f"/processors/{p['id']}")
        self.nf.call("PUT", f"/processors/{p['id']}", {"revision": cur["revision"], "component": {
            "id": p["id"], "config": {"autoTerminatedRelationships": list(rels)}}})

    def noi(self, a, b, *rels):
        return self.nf.connect(self.pg, a, b, rels)

    def groovy(self, name, than, **kw):
        return self.proc(f"{PKG}.processors.script.ExecuteScript", name,
                         {"Script Engine": "Groovy", "Script Body": than}, **kw)

    def dich_vu_chung(self):
        """Controller service mọi luồng đều cần."""
        s3io = self.cs("services.iceberg.aws.S3IcebergFileIOProvider", "S3 (vended credentials)", {
            "Authentication Strategy": "VENDED_CREDENTIALS", "Endpoint URL": "http://object-storage:9000",
            "Path Style Access": "true", "Client Region": E.get("S3_REGION", "us-east-1")})
        self.catalog = self.cs("services.iceberg.catalog.RESTIcebergCatalog", "Lakekeeper", {
            "Catalog URI": "http://lakekeeper:8181/catalog", "File IO Provider": s3io,
            "Access Delegation Strategy": "vended-credentials", "Authentication Strategy": "BEARER",
            "Bearer Token": "khong-dung-gd1", "Warehouse Location": E.get("LAKEKEEPER_WAREHOUSE", "lakehouse")})
        self.parquet = self.cs("services.iceberg.parquet.ParquetIcebergWriter", "Parquet")
        self.doc_json = self.cs("json.JsonTreeReader", "Đọc JSON theo ${avro.schema}", {
            "Schema Access Strategy": "schema-text-property", "Schema Text": "${avro.schema}"})
        self.ghi_json = self.cs("json.JsonRecordSetWriter", "Ghi JSON theo ${avro.schema}", {
            "Schema Access Strategy": "schema-text-property", "Schema Text": "${avro.schema}",
            "Output Grouping": "output-oneline"})
        self.db_nifi = self.cs("dbcp.DBCPConnectionPool", "DB nifi (sổ nạp, checkpoint)", {
            "Database Connection URL": "jdbc:postgresql://postgres:5432/nifi",
            "Database Driver Class Name": "org.postgresql.Driver",
            "Database Driver Locations": f"/opt/nifi/jdbc/postgresql-{E['PG_JDBC_VERSION']}.jar",
            "Database User": "nifi", "Password": E["PG_NIFI_PASSWORD"]})
        self.tra_moc = self.cs("lookup.db.SimpleDatabaseLookupService", "Tra ingest_checkpoint", {
            "Database Connection Pooling Service": self.db_nifi, "Table Name": "ingest_checkpoint",
            "Lookup Key Column": "table_key", "Lookup Value Column": "checkpoint_value"})

    def bat_dich_vu(self):
        for _ in range(4):      # dịch vụ phụ thuộc nhau: bật nhiều vòng
            con = [c["component"] for c in self.nf.call(
                "GET", f"/flow/process-groups/{self.pg}/controller-services")["controllerServices"]
                if c["component"]["state"] != "ENABLED"]
            for c in con:
                try:
                    self.nf.enable_cs(c)
                except RuntimeError as e:
                    loi = e
            if not con:
                print("  OK  controller service đã bật")
                return
        sys.exit(f"Không bật được controller service: {loi}")

    # ---- đuôi chung
    def duoi(self, x, y, db_trino=None, bao_airflow=True, nap_lai=False):
        """Trả về (Ghi bronze = đầu vào, ký sổ FAILED = nơi nhận nhánh lỗi của phần đầu, ký sổ SUCCESS = khi không có dòng nào).

        nap_lai=True (Kafka: nguồn không đọc lại được): bật hàng đợi LỖI là lô quay lại đúng bước đã hỏng."""
        ghi = self.proc(f"{PKG}.processors.iceberg.PutIcebergRecord", "Ghi bronze", {
            "Iceberg Catalog": self.catalog, "Iceberg Writer": self.parquet, "Record Reader": self.doc_json,
            "Namespace": "bronze", "Table Name": "${target_table}"}, retry=("failure",), x=x, y=y)

        def so(ten, status, msg, yy):
            vals = ["${table_key}", "${target_table}", "${mode}", "${batch_id}", "${started_at}",
                    "${row_count}", status, msg, "${checkpoint_moi}"]
            args = {}
            for i, v in enumerate(vals, 1):
                args[f"sql.args.{i}.type"], args[f"sql.args.{i}.value"] = "12", v
            u = self.proc("org.apache.nifi.processors.attributes.UpdateAttribute", f"Chuẩn bị ký sổ {ten}",
                          dong=args, x=x + 480, y=yy)
            s = self.proc("PutSQL", f"Ký sổ {ten} (ingest_log + checkpoint)", {
                "JDBC Connection Pool": self.db_nifi, "SQL Statement": SQL_KY_SO,
                "Support Fragmented Transactions": "false", "Batch Size": "1"}, retry=("retry",), x=x + 960, y=yy)
            self.noi(u, s, "success")
            return u, s

        ok_u, ok_s = so("SUCCESS", "SUCCESS", "${canh_bao}", y)
        hong_u, hong_s = so("FAILED", "FAILED", "${buoc_loi:replaceEmpty('Ghi bronze')} — xem bulletin/hàng đợi LỖI trong NiFi", y + 260)
        loi = self.proc("LogAttribute", LOI, auto=() if nap_lai else ("success",), x=x + 1440, y=y + 260,
                        ghi_chu="Cố ý để DỪNG. FlowFile lỗi nằm ở hàng đợi phía trước: List queue để xem, sửa xong thì nối lại.")
        if db_trino:
            la_full = self.proc("RouteOnAttribute", "FULL?", dong={"full": "${mode:equals('FULL')}"}, x=x, y=y + 130)
            xoa = self.proc("PutSQL", "FULL: xoá các lô cũ", {
                "JDBC Connection Pool": db_trino, "Database Session AutoCommit": "true", "Batch Size": "1",
                "Support Fragmented Transactions": "false",
                "SQL Statement": "DELETE FROM iceberg.bronze.${target_table} WHERE _batch_id <> '${batch_id}'"},
                retry=("retry",), x=x, y=y + 260)
            cb = self.proc("org.apache.nifi.processors.attributes.UpdateAttribute", "Cảnh báo: chưa xoá được lô cũ",
                           dong={"canh_bao": "Dữ liệu đã ghi; chưa xoá được lô cũ, lần nạp sau xoá tiếp"}, x=x, y=y + 390)
            self.noi(ghi, la_full, "success")
            self.noi(la_full, xoa, "full")
            self.noi(la_full, ok_u, "unmatched")
            self.noi(xoa, ok_u, "success")
            self.noi(xoa, cb, "failure", "retry")
            self.noi(cb, ok_u, "success")
        else:
            self.noi(ghi, ok_u, "success")
        self.noi(ghi, hong_u, "failure")
        self.noi(hong_s, loi, "success", "failure", "retry")
        if nap_lai:
            loi_so = self.proc("LogAttribute", "LỖI ký sổ — bronze đã ghi đủ", x=x + 1440, y=y + 130,
                               ghi_chu="Cố ý để DỪNG. Chỉ ký lại sổ, không ghi bronze lần nữa.")
            self.noi(ok_s, loi_so, "failure", "retry")
            self.noi(loi_so, ok_u, "success")
            self.noi(loi, ghi, "success")
        else:
            self.noi(ok_s, loi, "failure", "retry")
        if not bao_airflow:
            self._tu_ket_thuc(ok_s, "success")
            return ghi, hong_u, ok_u

        # --- báo Airflow: lấy token -> tìm id của Asset -> phát event. Asset chưa có DAG nào dùng thì bỏ qua.
        yy = y + 560
        uri = "iceberg://lakehouse/bronze/${target_table}"
        json_h = {"Request Content-Type": "application/json"}
        b1 = self.proc("ReplaceText", "Nội dung đăng nhập Airflow", {
            "Replacement Strategy": "Always Replace", "Evaluation Mode": "Entire text",
            "Replacement Value": '{"username":"nifi","password":"${AIRFLOW_NIFI_PASSWORD}"}'}, x=x, y=yy)
        t1 = self.proc("InvokeHTTP", "Lấy token Airflow", {
            "HTTP Method": "POST", "HTTP URL": f"{AIRFLOW}/auth/token", **json_h,
            "Response Body Attribute Name": "af.token", "Response Body Attribute Size": "8192"},
            auto=("Response",), retry=("Failure", "Retry"), x=x + 480, y=yy)
        t2 = self.proc("InvokeHTTP", "Tìm Asset của bảng", {
            "HTTP Method": "GET", "HTTP URL": AIRFLOW + "/api/v2/assets?limit=100&uri_prefix_pattern=" + uri,
            "Response Body Attribute Name": "af.asset", "Response Body Attribute Size": "65535"},
            dong={"Authorization": "Bearer ${af.token:jsonPath('$.access_token')}"},
            auto=("Response",), retry=("Failure", "Retry"), x=x + 960, y=yy)
        u = self.proc("org.apache.nifi.processors.attributes.UpdateAttribute", "Lấy id Asset", dong={
            "asset_path": "$.assets[?(@.uri=='" + uri + "')].id"}, x=x + 1440, y=yy)
        u2 = self.proc("org.apache.nifi.processors.attributes.UpdateAttribute", "Tách số id", dong={
            "asset_id": "${af.asset:jsonPath(${asset_path}):replaceAll('[^0-9]', '')}"}, x=x + 1920, y=yy)
        co = self.proc("RouteOnAttribute", "Có DAG nào dùng Asset này?", dong={
            "co_asset": "${asset_id:isEmpty():not()}"}, auto=("unmatched",), x=x, y=yy + 180,
            ghi_chu="Không DAG nào nghe bảng này thì Airflow không có Asset: kết thúc ở đây, không phải lỗi.")
        b2 = self.proc("ReplaceText", "Nội dung Asset event", {
            "Replacement Strategy": "Always Replace", "Evaluation Mode": "Entire text",
            "Replacement Value": '{"asset_id":${asset_id},"extra":{"tu":"nifi","batch_id":"${batch_id}","so_dong":"${row_count}"}}'},
            x=x + 480, y=yy + 180)
        t3 = self.proc("InvokeHTTP", "Phát Asset event", {
            "HTTP Method": "POST", "HTTP URL": f"{AIRFLOW}/api/v2/assets/events", **json_h},
            dong={"Authorization": "Bearer ${af.token:jsonPath('$.access_token')}"},
            auto=("Response", "Original"), retry=("Failure", "Retry"), x=x + 960, y=yy + 180)
        loi_af = self.proc("LogAttribute", "LỖI báo Airflow — dữ liệu đã ghi đủ", auto=("success",), x=x + 1440, y=yy + 180,
                           ghi_chu="Cố ý để DỪNG. Bronze và sổ nạp đã đúng, chỉ thiếu tín hiệu cho DAG.")
        co_dong = self.proc("RouteOnAttribute", "Có dữ liệu mới để báo?", dong={"co": "${row_count:gt(0)}"},
                            auto=("unmatched",), x=x + 1440, y=y)
        self.noi(ok_s, co_dong, "success")
        self.noi(co_dong, b1, "co")
        self.noi(b1, t1, "success")
        self.noi(t1, t2, "Original")
        self.noi(t2, u, "Original")
        self.noi(u, u2, "success")
        self.noi(u2, co, "success")
        self.noi(co, b2, "co_asset")
        self.noi(b2, t3, "success")
        for p in (b1, b2):
            self.noi(p, loi_af, "failure")
        for p in (t1, t2, t3):
            self.noi(p, loi_af, "Failure", "No Retry", "Retry")
        return ghi, hong_u, ok_u

    # ---- chạy, theo dõi
    def cac_proc(self):
        flow = self.nf.call("GET", f"/flow/process-groups/{self.pg}")["processGroupFlow"]["flow"]
        return {p["component"]["name"]: p["component"] for p in flow["processors"]}

    def chay(self, tru=()):
        """Bật mọi processor, trừ các hàng đợi LỖI và tên trong `tru`."""
        for name, p in self.cac_proc().items():
            if name.startswith("LỖI") or name in tru or p["state"] == "RUNNING":
                continue
            try:
                self.nf.run_proc(p)
            except RuntimeError as e:
                errs = self.nf.call("GET", f"/processors/{p['id']}")["component"].get("validationErrors")
                sys.exit(f"Không chạy được '{name}': {errs or e}")

    def hang_doi(self):
        """{(nguồn, đích): số FlowFile} — chỉ các hàng đợi có FlowFile."""
        out = {}
        for c in self.nf.call("GET", f"/flow/process-groups/{self.pg}")["processGroupFlow"]["flow"]["connections"]:
            n = c["status"]["aggregateSnapshot"]["flowFilesQueued"]
            if n:
                k = (c["component"]["source"]["name"], c["component"]["destination"]["name"])
                out[k] = out.get(k, 0) + n
        return out

    def dang_cho(self):
        return sum(self.hang_doi().values())

    def loi(self):
        return {k: n for k, n in self.hang_doi().items() if k[1].startswith("LỖI")}

    def bulletins(self):
        b = self.nf.call("GET", f"/flow/bulletin-board?groupId={self.pg}&limit=10")["bulletinBoard"]["bulletins"]
        return [f"{x['bulletin']['sourceName']}: {x['bulletin']['message'][:400]}" for x in b if "bulletin" in x]

    def bao_loi(self):
        print("  CÓ LỖI trong luồng NiFi:")
        for (a, b), n in self.loi().items():
            print(f"   - {n} FlowFile từ '{a}' nằm ở '{b}'")
        for m in self.bulletins():
            print("   -", m)
        sys.exit(f"Xem chi tiết: NiFi (https://localhost:8444/nifi) → {self.ten} → chuột phải hàng đợi trước 'LỖI …' → "
                 f"List queue.\nSửa nguyên nhân xong thì chạy lại lệnh này kèm {self.co_nap_lai}: phần lỗi sẽ được nạp lại.")
