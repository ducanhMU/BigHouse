#!/usr/bin/env python3
"""Luồng DB điều khiển bằng OpenMetadata (QĐ-003): bảng nguồn gắn tag Ingest.Daily / Ingest.Hourly → NiFi → bronze.

Trên server, root, trong /opt/lakehouse (làm trước: tao_bot.py, dang_ky_nguon.py — xem docs/huong-dan/nap-bronze.md):
    python3 data_flow/ingestion/nifi_flows/om_db.py             # dựng luồng (nếu chưa có) + nạp ngay 1 lần
    python3 data_flow/ingestion/nifi_flows/om_db.py --tao-lai   # dựng lại luồng rồi nạp 1 lần

Luồng không ghi cứng bảng nào. Thêm bảng: gắn tag + custom property trên OpenMetadata, lượt sau tự nạp.
  nifi_connection   tên DB nguồn (khoá của KET_NOI dưới đây)       ingest_mode  FULL | INCREMENTAL
  increment_column  cột mốc, bắt buộc khi INCREMENTAL              fetch_filter điều kiện WHERE thêm (tuỳ chọn)
  target_table      tên bảng bronze (bỏ trống = <service>__<bảng>)

Lịch: Ingest.Daily 03:30 UTC = 10:30 giờ VN (máy chủ tắt 23:00–8:30, và sau lượt OM quét nguồn 02:30 UTC);
Ingest.Hourly phút 05 mỗi giờ (shop INCREMENTAL, kịp DAG ecom__silver__shop phút 10). Hourly không dùng bản chụp
cấu hình khi OM không trả lời (bản chụp gồm cả bảng Daily FULL), lượt sau thử lại.
FULL: ghi lô mới rồi mới xoá lô cũ, người đọc không thấy bảng rỗng. INCREMENTAL: nối thêm (mốc cũ, mốc mới], mốc chỉ
đổi khi ghi xong; dòng có cột mốc NULL không được nạp.
"""
import argparse
import os
import sys
import time

from nifi_chung import E, PKG, ROOT, Flow, psql, trino_so

sys.path.insert(0, os.path.join(ROOT, "infra", "openmetadata"))
from om_api import Om, q  # noqa: E402

PG_NAME = "bronze__db_openmetadata"
KET_NOI = ["src-olist-db", "src-shop-db"]      # DB nguồn trong PostgreSQL, đọc bằng user nifi_src. Thêm nguồn: thêm tên, chạy --tao-lai
LICH = "0 30 3 * * ?"
LICH_GIO = "0 5 * * * ?"
def truy_van(tag):
    return "/search/query?q=" + q(f'tags.tagFQN:"{tag}"') + "&index=table_search_index&size=1000"
TRUY_VAN = truy_van("Ingest.Daily")
TRUY_VAN_GIO = truy_van("Ingest.Hourly")

# 1 phản hồi của OM (hoặc bản chụp cấu hình) -> mỗi bảng 1 FlowFile mang sẵn câu SQL, schema, câu tạo bảng.
GROOVY_KE_HOACH = r"""import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
def ff = session.get()
if (!ff) return
def hong = { f, khoa, dich, msg ->
  f = session.putAllAttributes(f, [table_key: khoa, target_table: dich ?: '', mode: '', batch_id: '', row_count: '',
      checkpoint_moi: '', started_at: Instant.now().toString(), buoc_loi: msg])
  session.transfer(f, REL_FAILURE)
}
def bangs
boolean tuOm = true
try {
  def d = new JsonSlurper().parseText(session.read(ff).withCloseable { it.getText('UTF-8') })
  if (d instanceof List) { tuOm = false; bangs = d.collect { new JsonSlurper().parseText(it.config) } }
  else bangs = d.hits.hits.collect { h -> def s = h._source
    [dich_vu: s.service.name, schema: s.databaseSchema.name, bang: s.name, cot: s.columns*.name, pt: s.extension ?: [:]] }
} catch (Exception e) {
  hong(ff, 'openmetadata:Ingest.Daily', '', 'Khong doc duoc cau hinh: ' + e)
  return
}
if (!bangs) { hong(ff, 'openmetadata:Ingest.Daily', '', 'Khong co bang nao gan tag Ingest.Daily'); return }
def luc = Instant.now()
def lo = DateTimeFormatter.ofPattern('yyyyMMddHHmmss').withZone(ZoneOffset.UTC).format(luc)
def ten = { it.trim().toLowerCase().replaceAll('[^a-z0-9_]', '_') }
def ngoac = { '"' + it.replace('"', '""') + '"' }
def nhay = { "'" + it.replace("'", "''") + "'" }
bangs.each { b ->
  def f = session.create(ff)
  def p = b.pt
  def khoa = [p.nifi_connection ?: b.dich_vu, b.schema, b.bang].join('.')
  def dich = (p.target_table ?: b.dich_vu + '__' + ten(b.bang)).trim()
  def mode = (p.ingest_mode ?: '').trim().toUpperCase()
  def loc = (p.fetch_filter ?: '').trim()
  def moc = (p.increment_column ?: '').trim()
  def loi = !p.nifi_connection ? 'thieu nifi_connection' :
            !(mode in ['FULL', 'INCREMENTAL']) ? 'ingest_mode phai la FULL hoac INCREMENTAL' :
            !(dich ==~ /[a-z0-9_]+/) ? 'target_table chi gom a-z 0-9 _' :
            (mode == 'INCREMENTAL' && !(moc in b.cot)) ? 'increment_column khong co trong bang' :
            (loc =~ /;|--|\/\*/) ? 'fetch_filter khong duoc chua ; hay comment' :
            !b.cot ? 'OpenMetadata chua co danh sach cot' : null
  if (loi) { hong(f, khoa, dich, 'Cau hinh OpenMetadata sai: ' + loi); return }
  def lot = dich + '-' + lo
  def tu = ' FROM ' + ngoac(b.schema) + '.' + ngoac(b.bang)
  def cot = b.cot.collect { ten(it) }
  def kt = ['_ingest_ts', '_source', '_batch_id', '_op', '_op_ts']
  def chon = b.cot.collect { 'CAST(' + ngoac(it) + ' AS text) AS ' + ngoac(ten(it)) } +
      ["to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS _ingest_ts",
       nhay('pg:' + p.nifi_connection + '/' + b.schema + '.' + b.bang) + ' AS _source', nhay(lot) + ' AS _batch_id',
       "'I' AS _op", 'CAST(NULL AS text) AS _op_ts']
  def a = [table_key: khoa, target_table: dich, mode: mode, batch_id: lot, started_at: luc.toString(),
    'database.name': p.nifi_connection.trim(), checkpoint_moi: '', tu_om: tuOm.toString(),
    'avro.schema': JsonOutput.toJson([type: 'record', name: dich,
        fields: (cot + kt).collect { [name: it, type: ['null', 'string'], default: null] }]),
    sql_chon: 'SELECT ' + chon.join(', ') + tu, sql_loc: loc ? '(' + loc + ')' : 'true', cot_moc: moc ? ngoac(moc) : '',
    sql_moc: mode == 'INCREMENTAL' ? 'SELECT CAST(max(' + ngoac(moc) + ') AS text) AS moc' + tu + ' WHERE ' + (loc ? '(' + loc + ')' : 'true') : '',
    sql_tao: 'CREATE TABLE IF NOT EXISTS iceberg.bronze.' + dich + ' (' + (cot + kt).collect { '"' + it + '" varchar' }.join(', ') +
        ') WITH (partitioning = ARRAY[' + "'truncate(_ingest_ts, 10)'" + '])',
    sql_cot: "SELECT array_join(array_except(ARRAY[" + (cot + kt).collect { nhay(it) }.join(',') +
        "], array_agg(CAST(column_name AS varchar))), ', ') AS cot_thieu FROM iceberg.information_schema.columns " +
        "WHERE table_schema = 'bronze' AND table_name = " + nhay(dich),
    'sql.args.1.type': '12', 'sql.args.1.value': khoa, 'sql.args.2.type': '12', 'sql.args.2.value': JsonOutput.toJson(b)]
  session.transfer(session.putAllAttributes(f, a), REL_SUCCESS)
}
session.remove(ff)"""

# INCREMENTAL: điều kiện (mốc cũ, mốc mới]
GROOVY_DIEU_KIEN = r"""def ff = session.get()
if (!ff) return
def a = ff.attributes
def nhay = { "'" + it.replace("'", "''") + "'" }
def dk = ' WHERE ' + a.sql_loc
if (a.mode == 'INCREMENTAL') {
  def moi = a.checkpoint_moi ?: ''
  if (a.moc_cu) dk += ' AND ' + a.cot_moc + ' > ' + nhay(a.moc_cu)
  dk += moi ? ' AND ' + a.cot_moc + ' <= ' + nhay(moi) : ' AND false'
}
session.transfer(session.putAttribute(ff, 'sql_dk', dk), REL_SUCCESS)"""


def dung(f):
    f.tao_pg(600, 500, "Tag Ingest.Daily / Ingest.Hourly trên OpenMetadata → bronze. "
                       "Dựng bằng data_flow/ingestion/nifi_flows/om_db.py")
    f.dich_vu_chung()
    pool = {}
    for db in KET_NOI:
        pool[db] = f.cs("dbcp.DBCPConnectionPool", f"Nguồn {db} (nifi_src, chỉ đọc)", {
            "Database Connection URL": f"jdbc:postgresql://postgres:5432/{db}",
            "Database Driver Class Name": "org.postgresql.Driver",
            "Database Driver Locations": f"/opt/nifi/jdbc/postgresql-{E['PG_JDBC_VERSION']}.jar",
            "Database User": "nifi_src", "Password": E["PG_NIFI_SRC_PASSWORD"]})
    chon_db = f.cs("dbcp.DBCPConnectionPoolLookup", "Chọn DB nguồn theo nifi_connection", dong=pool)
    trino = f.cs("dbcp.DBCPConnectionPool", "Trino (user etl)", {
        "Database Connection URL": "jdbc:trino://trino:8443/iceberg?SSL=true&SSLVerification=NONE",
        "Database Driver Class Name": "io.trino.jdbc.TrinoDriver",
        "Database Driver Locations": f"/opt/nifi/jdbc/trino-jdbc-{E['TRINO_JDBC_VERSION']}.jar",
        "Database User": "etl", "Password": E["TRINO_ETL_PASSWORD"]})
    json_td = f.cs("json.JsonRecordSetWriter", "Ghi JSON (theo kết quả truy vấn)")
    upd = "org.apache.nifi.processors.attributes.UpdateAttribute"
    sql_rec = "ExecuteSQLRecord"
    pg_sql = {"Support Fragmented Transactions": "false", "Batch Size": "1"}

    ghi, hong, ok = f.duoi(3360, 0, db_trino=trino)
    kich = f.proc("GenerateFlowFile", "Kích hoạt hằng ngày", cron=LICH, x=0, y=0, ghi_chu="03:30 UTC = 10:30 giờ VN")
    hoi = f.proc("InvokeHTTP", "Hỏi OpenMetadata: bảng nào có tag Ingest.Daily", {
        "HTTP Method": "GET", "HTTP URL": "http://openmetadata:8585/api/v1" + TRUY_VAN},
        dong={"Authorization": "Bearer ${OPENMETADATA_NIFI_BOT_TOKEN}"}, auto=("Original",),
        retry=("Failure", "Retry"), x=0, y=260)
    kich_gio = f.proc("GenerateFlowFile", "Kích hoạt hằng giờ", cron=LICH_GIO, x=-480, y=0,
                      ghi_chu="Phút 05 mỗi giờ: bảng tag Ingest.Hourly")
    hoi_gio = f.proc("InvokeHTTP", "Hỏi OpenMetadata: bảng nào có tag Ingest.Hourly", {
        "HTTP Method": "GET", "HTTP URL": "http://openmetadata:8585/api/v1" + TRUY_VAN_GIO},
        dong={"Authorization": "Bearer ${OPENMETADATA_NIFI_BOT_TOKEN}"},
        auto=("Original", "Failure", "No Retry", "Retry"), retry=("Retry",), x=-480, y=260)
    chup = f.proc(sql_rec, "OM không trả lời: dùng bản chụp cấu hình", {
        "Database Connection Pooling Service": f.db_nifi, "Record Writer": json_td,
        "SQL Query": "SELECT config::text AS config FROM ingest_config_snapshot "
                     "WHERE captured_at > (SELECT max(captured_at) FROM ingest_config_snapshot) - interval '10 minutes'"},
        x=480, y=260)
    ke = f.groovy("Lập kế hoạch: mỗi bảng 1 FlowFile", GROOVY_KE_HOACH, x=0, y=520)
    luu = f.proc("PutSQL", "Lưu bản chụp cấu hình", {"JDBC Connection Pool": f.db_nifi, **pg_sql, "SQL Statement":
                 "INSERT INTO ingest_config_snapshot (table_key, config, captured_at) SELECT x.k, x.c::jsonb, now() "
                 "FROM (SELECT ?::text AS k, ?::text AS c) x WHERE '${tu_om}' = 'true' "
                 "ON CONFLICT (table_key) DO UPDATE SET config = excluded.config, captured_at = now()"},
                 retry=("retry",), x=0, y=780)
    tao = f.proc("PutSQL", "Tạo bảng bronze nếu chưa có", {
        "JDBC Connection Pool": trino, "Database Session AutoCommit": "true", **pg_sql, "SQL Statement": "${sql_tao}"},
        retry=("retry",), x=960, y=0)
    xoa_args = f.proc(upd, "Bỏ tham số SQL cũ", {"Delete Attributes Expression": "sql\\.args\\..*"}, x=480, y=780)
    cot = f.proc(sql_rec, "Bronze có đủ cột?", {"Database Connection Pooling Service": trino, "Record Writer": json_td,
                 "SQL Query": "${sql_cot}"}, x=960, y=260)
    cot2 = f.proc("EvaluateJsonPath", "Đọc cột thiếu", {"Destination": "flowfile-attribute"},
                  dong={"cot_thieu": "$[0].cot_thieu"}, x=960, y=520)
    du = f.proc("RouteOnAttribute", "Đủ cột?", dong={"thieu": "${cot_thieu:isEmpty():not()}",
                "tang_dan": "${cot_thieu:isEmpty():and(${mode:equals('INCREMENTAL')})}"}, x=960, y=780)
    thieu = f.proc(upd, "Nguồn có cột mới", dong={
        "buoc_loi": "Nguồn có cột mới chưa có ở bronze: ${cot_thieu}. Chạy ALTER TABLE … ADD COLUMN … varchar rồi nạp lại"},
        x=1440, y=1040)
    tra = f.proc("LookupAttribute", "Tra mốc cũ", {"Lookup Service": f.tra_moc, "Include Empty Values": "false"}, dong={"moc_cu": "${table_key}"},
                 x=1440, y=0)
    moi = f.proc(sql_rec, "Lấy mốc mới ở nguồn", {"Database Connection Pooling Service": chon_db,
                 "Record Writer": json_td, "SQL Query": "${sql_moc}"}, retry=("failure",), x=1440, y=260)
    moi2 = f.proc("EvaluateJsonPath", "Đọc mốc mới", {"Destination": "flowfile-attribute"},
                  dong={"checkpoint_moi": "$[0].moc"}, x=1440, y=520)
    dk = f.groovy("Ghép điều kiện WHERE", GROOVY_DIEU_KIEN, auto=("failure",), x=1440, y=780)
    doc = f.proc(sql_rec, "Đọc bảng nguồn", {"Database Connection Pooling Service": chon_db,
                 "Record Writer": f.ghi_json, "SQL Query": "${sql_chon}${sql_dk}", "Fetch Size": "10000",
                 "Set Auto Commit": "false"}, retry=("failure",), x=1920, y=0)
    dem = f.proc(upd, "Số dòng", dong={"row_count": "${executesql.row.count}"}, x=1920, y=260)
    rong = f.proc("RouteOnAttribute", "Có dòng nào không?", dong={"co": "${row_count:gt(0)}"}, x=2400, y=0)
    kdong = f.proc(upd, "0 dòng", dong={
        "canh_bao": "${mode:equals('FULL'):ifElse('Bảng nguồn rỗng: giữ lô cũ ở bronze', 'Không có dòng mới')}"},
        x=2400, y=260)
    hong_dau = f.proc(upd, "Lỗi trước khi ghi", dong={
        "buoc_loi": "${buoc_loi:replaceEmpty(${executesql.error.message:replaceEmpty('Chuẩn bị/đọc nguồn')})}"}, x=2880, y=1040)

    f.noi(kich, hoi, "success")
    f.noi(hoi, ke, "Response")
    f.noi(kich_gio, hoi_gio, "success")
    f.noi(hoi_gio, ke, "Response")
    f.noi(hoi, chup, "Failure", "Retry", "No Retry")
    f.noi(chup, ke, "success")
    f.noi(ke, luu, "success")
    f.noi(luu, xoa_args, "success", "failure", "retry")     # không chụp được cấu hình thì vẫn nạp dữ liệu
    f.noi(xoa_args, tao, "success")
    f.noi(tao, cot, "success")
    f.noi(cot, cot2, "success")
    f.noi(cot2, du, "matched", "unmatched")
    f.noi(du, thieu, "thieu")
    f.noi(du, tra, "tang_dan")
    f.noi(du, dk, "unmatched")
    f.noi(tra, moi, "matched", "unmatched")
    f.noi(moi, moi2, "success")
    f.noi(moi2, dk, "matched", "unmatched")
    f.noi(dk, doc, "success")
    f.noi(doc, dem, "success")
    f.noi(dem, rong, "success")
    f.noi(rong, ghi, "co")
    f.noi(rong, kdong, "unmatched")
    f.noi(kdong, ok, "success")
    f.noi(thieu, hong_dau, "success")
    for p in (chup, ke, cot, cot2, tra, moi, moi2, doc):
        f.noi(p, hong_dau, "failure")
    f.noi(tao, hong_dau, "failure", "retry")
    f.noi(hong_dau, hong, "success")
    f.bat_dich_vu()


def bang_co_tag(truy=TRUY_VAN):
    """Hỏi OM bằng chính token của NiFi, giống hệt luồng sẽ hỏi."""
    tok = E.get("OPENMETADATA_NIFI_BOT_TOKEN") or sys.exit(
        "Thiếu OPENMETADATA_NIFI_BOT_TOKEN — chạy: python3 infra/openmetadata/tao_bot.py && docker compose up -d nifi")
    out = []
    for h in Om(tok).goi("GET", truy)["hits"]["hits"]:
        s, p = h["_source"], h["_source"].get("extension") or {}
        out.append(dict(khoa=f"{p.get('nifi_connection') or s['service']['name']}.{s['databaseSchema']['name']}.{s['name']}",
                        db=p.get("nifi_connection"), schema=s["databaseSchema"]["name"], bang=s["name"],
                        mode=p.get("ingest_mode"), loc=p.get("fetch_filter")))
    return out


def main():
    ap = argparse.ArgumentParser(description="DB nguồn (tag trên OpenMetadata) → bronze")
    ap.add_argument("--tao-lai", action="store_true", help="xoá process group rồi dựng lại")
    ap.add_argument("--cho", type=int, default=1800, help="giây tối đa chờ")
    a = ap.parse_args()

    print("1. Bảng có tag Ingest.Daily / Ingest.Hourly trên OpenMetadata")
    ngay, gio = bang_co_tag(TRUY_VAN), bang_co_tag(TRUY_VAN_GIO)
    bang = ngay + gio
    if not bang:
        sys.exit("Không có bảng nào. Chạy: python3 data_flow/ingestion/openmetadata/dang_ky_nguon.py")
    for b in ngay:
        print(f"  {b['khoa']:60} {b['mode']:12} Daily")
    for b in gio:
        print(f"  {b['khoa']:60} {b['mode']:12} Hourly")

    print("2. Luồng NiFi")
    f = Flow(PG_NAME)
    if f.pg and a.tao_lai:
        f.xoa_pg()
    if f.pg:
        print(f"  Đã có process group {PG_NAME} — dùng lại (dựng lại: --tao-lai)")
    else:
        dung(f)
    if f.loi():
        f.bao_loi()
    f.chay(tru={"Kích hoạt hằng ngày", "Kích hoạt hằng giờ"})

    print(f"3. Nạp 1 lượt (chờ tối đa {a.cho} s; Ctrl+C chỉ dừng theo dõi)")
    cuoi = int((psql("SELECT coalesce(max(id), 0) FROM ingest_log") or ["0"])[0])
    for ten, co in (("Kích hoạt hằng ngày", ngay), ("Kích hoạt hằng giờ", gio)):
        k = f.cac_proc()[ten]
        if k["state"] == "RUNNING":
            f.nf.run_proc(k, "STOPPED")
            time.sleep(2)
        if co:
            f.nf.run_once(k)
            time.sleep(3)
        f.nf.run_proc(k)    # bật lại lịch
    con, hong, t0 = {b["khoa"]: b for b in bang}, 0, time.time()
    while con and time.time() - t0 < a.cho:
        time.sleep(5)
        for r in psql(f"SELECT id, table_key, target_table, status, coalesce(row_count::text, '-'), coalesce(batch_id, ''), "
                      f"regexp_replace(coalesce(message, ''), '\\s+', ' ', 'g') FROM ingest_log WHERE id > {cuoi} ORDER BY id"):
            id_, khoa, dich, status, n, lo, msg = r.split("|", 6)
            cuoi = int(id_)
            if khoa.startswith("landing/"):
                continue
            b = con.pop(khoa, None)
            ghi_chu = msg
            if status == "SUCCESS" and b and b["mode"] == "FULL" and n != "0":
                loc = f" WHERE {b['loc']}" if b["loc"] else ""
                ng = int(psql(f'SELECT count(*) FROM "{b["schema"]}"."{b["bang"]}"{loc}', b["db"])[0])
                br = trino_so(f"SELECT count(*) FROM iceberg.bronze.{dich} WHERE _batch_id = '{lo}'")
                tong = trino_so(f"SELECT count(*) FROM iceberg.bronze.{dich}")
                khop = ng == br == tong
                ghi_chu += f"nguồn {ng:,} = bronze {br:,}" if khop else f"LỆCH: nguồn {ng:,}, lô mới {br:,}, cả bảng {tong:,}"
                hong += not khop
            hong += status != "SUCCESS"
            print(f"  {int(time.time() - t0):4d}s  {status:7} {khoa} → bronze.{dich}: {n} dòng  {ghi_chu}", flush=True)
    if con:
        print("  Chưa xong:", ", ".join(con))
    if f.loi():
        f.bao_loi()
    if con or hong:
        for m in f.bulletins():
            print("   -", m)
        sys.exit("Còn bảng chưa nạp đúng, xem ở trên.")
    print("XONG. Từ nay luồng tự chạy: Ingest.Daily 10:30 giờ VN, Ingest.Hourly phút 05 mỗi giờ.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit("\nĐã dừng theo dõi. NiFi vẫn nạp tiếp.")
