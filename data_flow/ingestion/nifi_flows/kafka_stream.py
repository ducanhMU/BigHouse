#!/usr/bin/env python3
"""Luồng Kafka → NiFi → bronze (web.ga4.events, shop.oms.order_status). Thiết kế: data_design/02 §4.

Chạy trên server, quyền root, trong /opt/lakehouse (topic phải có trước: python3 infra/scripts/kafka_topics.py):
    python3 data_flow/ingestion/nifi_flows/kafka_stream.py             # dựng luồng (nếu chưa có) + bật
    python3 data_flow/ingestion/nifi_flows/kafka_stream.py --kiem      # đối chiếu Kafka ↔ sổ ↔ bronze theo offset
    python3 data_flow/ingestion/nifi_flows/kafka_stream.py --nap-lai   # ghi lại các lô nằm ở hàng đợi LỖI
    python3 data_flow/ingestion/nifi_flows/kafka_stream.py --tao-lai   # dựng lại luồng, đọc tiếp từ offset cũ

- Gom lô 5 phút (hoặc đủ 10.000 gói / 64 MB), mỗi lô một _batch_id và một dòng trong nifi.ingest_log.
- Offset commit khi NiFi đã lưu message xuống đĩa, trước khi ghi Iceberg. Vì vậy lô lỗi CHỈ còn ở hàng đợi LỖI:
  dùng --nap-lai, đừng "Empty queue". --tao-lai tự từ chối khi hàng đợi còn dữ liệu.
- Message không phải JSON vẫn vào bronze: chỉ có _raw và _kafka_*, các cột khác NULL.
- Luồng này không phát Asset event cho Airflow (5 phút một lô là quá dày): DAG streaming chạy theo lịch.
"""
import argparse
import re
import sys
import time

from nifi_chung import PKG, TECH, Flow as FlowChung, compose, psql, schema_chuoi, tao_bang, trino_chay

PG_NAME = "bronze__kafka_stream"
NHOM = "nifi-bronze"
KB = "/opt/kafka/bin"
TECH_KAFKA = ["_raw"] + TECH + ["_kafka_topic", "_kafka_partition", "_kafka_offset", "_kafka_key", "_kafka_ts"]

TOPIC = {
    "web.ga4.events": dict(
        bang="web__ga4_events",
        cot=["event_id", "event_name", "event_timestamp", "event_ts", "sent_ts", "sent_sim_ts", "market",
             "user_pseudo_id", "user_id", "event_params", "device", "geo", "traffic_source", "ecommerce", "items",
             "schema_version"],
        mo_ta="Sự kiện hành vi theo bố cục GA4; phần lồng nhau giữ dạng chuỗi JSON, _raw = nguyên văn message"),
    "shop.oms.order_status": dict(
        bang="shop__order_status_events",
        cot=["event_id", "order_id", "market", "status", "previous_status", "event_ts", "sent_ts"],
        mo_ta="Đơn shop (VN, US) đổi trạng thái; _raw = nguyên văn message"),
}

# Mỗi dòng vào: {"key":…, "value":{"_raw":…}, "metadata":{topic,partition,offset,timestamp}} -> 1 bản ghi bronze.
GROOVY_TACH = r"""import groovy.json.JsonGenerator
import groovy.json.JsonSlurper
import java.time.Instant
import org.apache.nifi.processor.io.StreamCallback
def ff = session.get()
if (!ff) return
try {
  def a = ff.attributes
  def cot = a.cac_cot.split(',') as List
  def js = new JsonSlurper()
  def gen = new JsonGenerator.Options().disableUnicodeEscaping().build()
  def chuoi = { v -> v == null ? null : (v instanceof List || v instanceof Map) ? gen.toJson(v) :
                     v instanceof BigDecimal ? v.toPlainString() : v.toString() }
  long n = 0, hong = 0
  def pv = new TreeMap()
  def luc = Instant.now().toString()
  ff = session.write(ff, { i, o ->
    def r = new BufferedReader(new InputStreamReader(i, 'UTF-8'), 1 << 16)
    def w = new BufferedWriter(new OutputStreamWriter(o, 'UTF-8'), 1 << 16)
    def ghi = { k, raw ->
      def d = null
      try { d = js.parseText(raw) } catch (Exception e) { }
      if (!(d instanceof Map)) { d = [:]; hong++ }
      def m = k.metadata
      def b = [:]
      cot.each { b[it] = chuoi(d[it]) }
      b._raw = raw; b._ingest_ts = luc; b._source = 'kafka://' + m.topic; b._batch_id = a.batch_id; b._op = 'I'
      b._op_ts = Instant.ofEpochMilli(m.timestamp as long).toString()
      b._kafka_topic = m.topic; b._kafka_partition = m.partition as String; b._kafka_offset = m.offset as String
      b._kafka_key = k.key == null ? null : k.key.toString(); b._kafka_ts = b._op_ts
      w.write(gen.toJson(b)); w.newLine(); n++
      long of = m.offset as long
      def x = pv[m.partition as int]
      pv[m.partition as int] = x ? [Math.min(x[0], of), Math.max(x[1], of)] : [of, of]
    }
    // Message có xuống dòng được NiFi đọc thành nhiều bản ghi liền nhau, cùng partition + offset: ghép lại thành một
    def truoc = null
    def chu = new StringBuilder()
    String ln
    while ((ln = r.readLine()) != null) {
      if (!ln.trim()) continue
      def k = js.parseText(ln)
      if (truoc && k.metadata.offset == truoc.metadata.offset && k.metadata.partition == truoc.metadata.partition) {
        chu.append('\n').append(k.value._raw)
      } else {
        if (truoc) ghi(truoc, chu.toString())
        truoc = k; chu = new StringBuilder(k.value._raw ?: '')
      }
    }
    if (truoc) ghi(truoc, chu.toString())
    w.flush()
  } as StreamCallback)
  def tin = 'offset ' + pv.collect { p, v -> 'p' + p + ':' + v[0] + '-' + v[1] }.join(' ')
  session.transfer(session.putAllAttributes(ff, [row_count: n as String,
      canh_bao: tin + (hong ? ' | ' + hong + ' message khong phai JSON' : '')]), REL_SUCCESS)
} catch (Exception e) {
  log.error('Tach message loi: ' + e, e)
  session.transfer(ff, REL_FAILURE)
}"""


class Flow(FlowChung):
    co_nap_lai = "--nap-lai"


def dung(f, gom):
    f.tao_pg(1200, 500, "Kafka → bronze. Dựng bằng data_flow/ingestion/nifi_flows/kafka_stream.py")
    f.dich_vu_chung()
    kafka = f.cs("kafka.service.Kafka3ConnectionService", "Kafka nội bộ", {
        "Bootstrap Servers": "kafka:9092", "Security Protocol": "PLAINTEXT"})      # NiFi mặc định SSL
    # Đọc value như một dòng chữ, chưa phân tích JSON: message hỏng vẫn giữ được nguyên văn.
    dong = f.cs("grok.GrokReader", "Đọc nguyên văn từng message", {
        "Schema Access Strategy": "schema-text-property",
        "Schema Text": schema_chuoi("dong", ["_raw"]), "Grok Expressions": "%{GREEDYDATA:noi_dung}",
        "No Match Behavior": "raw-line"})
    ghi_thuong = f.cs("json.JsonRecordSetWriter", "Ghi JSON từng dòng", {"Output Grouping": "output-oneline"})
    upd = f"{PKG}.processors.attributes.UpdateAttribute"

    ghi, hong, _ = f.duoi(2400, 0, bao_airflow=False, nap_lai=True)
    gop = f.proc("MergeContent", "Gom lô", {
        "Merge Strategy": "Bin-Packing Algorithm", "Merge Format": "Binary Concatenation",
        "Correlation Attribute Name": "target_table", "Minimum Number of Entries": "10000",
        "Maximum Number of Entries": "10000", "Maximum Group Size": "64 MB", "Max Bin Age": gom,
        "Delimiter Strategy": "Text", "Demarcator": "\n"}, auto=("original",), x=960, y=0)
    ten_lo = f.proc(upd, "Đặt mã lô", dong={
        "started_at": "${now():format(\"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'\", 'UTC')}",
        "batch_id": "${target_table}-${now():format('yyyyMMddHHmmss', 'UTC')}-${uuid:substring(0, 8)}"}, x=1440, y=0)
    tach = f.groovy("Tách cột, thêm cột kỹ thuật", GROOVY_TACH, x=1920, y=0)
    hong_dau = f.proc(upd, "Lỗi trước khi ghi", dong={"buoc_loi": "Đọc/tách message Kafka"}, x=1920, y=260)
    for i, (topic, n) in enumerate(TOPIC.items()):
        doc = f.proc(f"{PKG}.kafka.processors.ConsumeKafka", f"Đọc {topic}", {
            "Kafka Connection Service": kafka, "Group ID": NHOM, "Topic Format": "names", "Topics": topic,
            "Auto Offset Reset": "earliest", "Commit Offsets": "true", "Max Uncommitted Time": "1 sec",
            "Processing Strategy": "RECORD", "Record Reader": dong, "Record Writer": ghi_thuong,
            "Output Strategy": "USE_WRAPPER", "Key Format": "string"}, x=0, y=i * 260)
        kb = f.proc(upd, f"Khai báo {topic}", dong={
            "table_key": f"kafka/{topic}", "target_table": n["bang"], "mode": "STREAM", "checkpoint_moi": "",
            "cac_cot": ",".join(n["cot"]), "avro.schema": schema_chuoi(n["bang"], n["cot"] + TECH_KAFKA)},
            x=480, y=i * 260)
        f.noi(doc, kb, "success")
        f.noi(doc, hong_dau, "parse failure")
        f.noi(kb, gop, "success")
    f.noi(gop, ten_lo, "merged")
    f.noi(gop, hong_dau, "failure")
    f.noi(ten_lo, tach, "success")
    f.noi(tach, ghi, "success")
    f.noi(tach, hong_dau, "failure")
    f.noi(hong_dau, hong, "success")
    f.bat_dich_vu()


def kafka_cli(*args):
    code, out = compose("exec", "-T", "kafka", *args)
    if code != 0:
        sys.exit(f"Kafka lỗi: {out[-400:]}")
    return out


def cuoi_topic(topic):
    """{partition: (offset đầu còn giữ, offset kế tiếp)}"""
    def lay(t):
        out = kafka_cli(f"{KB}/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic, "--time", t)
        return {int(p): int(o) for p, o in re.findall(rf"^{re.escape(topic)}:(\d+):(\d+)", out, re.M)}
    dau, cuoi = lay("-2"), lay("-1")
    return {p: (dau.get(p, 0), c) for p, c in cuoi.items()}


def kiem(f=None):
    """Đúng khi: mọi offset còn trong Kafka đã ở bronze, không offset nào bị hổng hay lặp, sổ khớp bronze."""
    print("Đối chiếu: offset Kafka ↔ bronze ↔ sổ nạp")
    cho = lech = 0
    dang_ghi = bool(f and f.pg and f.dang_cho() - sum(f.loi().values()))   # lô ghi song song: chưa xong thì offset chưa liền
    for topic, n in TOPIC.items():
        bang = f"iceberg.bronze.{n['bang']}"
        out = trino_chay(f"SELECT 'p', CAST(_kafka_partition AS integer), count(*), count(DISTINCT _kafka_offset), "
                         f"min(CAST(_kafka_offset AS bigint)), max(CAST(_kafka_offset AS bigint)) FROM {bang} GROUP BY 2")
        br = {int(p): tuple(map(int, v)) for p, *v in re.findall(
            r'"p","(\d+)","(\d+)","(\d+)","(\d+)","(\d+)"', out)}
        so = int(psql(f"SELECT coalesce(sum(row_count), 0) FROM ingest_log WHERE target_table = '{n['bang']}' "
                      f"AND status = 'SUCCESS'")[0])
        tong = sum(v[0] for v in br.values())
        lap = sum(v[0] - v[1] for v in br.values())
        ho = sum(v[3] - v[2] + 1 - v[1] for v in br.values())
        con = 0
        for p, (dau, cuoi) in cuoi_topic(topic).items():
            con += max(0, cuoi - max(dau, br[p][3] + 1 if p in br else dau))
        loi = [t for t, x in ((f"{lap} dòng lặp", lap), (f"{ho} offset hổng (message rỗng, lô LỖI, hoặc quá 72 giờ chưa đọc)", ho),
                              (f"sổ {so:,} ≠ bronze {tong:,}", so != tong)) if x]
        if (dang_ghi or con) and not lap:
            con, loi = con + ho, []
        lech += bool(loi)
        cho += con or dang_ghi
        print(f"  {'LỆCH' if loi else 'CHỜ ' if con or dang_ghi else 'OK  '}  bronze.{n['bang']:26} {tong:,} dòng | "
              f"còn {con:,} message chưa vào bronze" + (" | " + ", ".join(loi) if loi else ""))
    if cho:
        _, nhom = compose("exec", "-T", "kafka", f"{KB}/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
                          "--describe", "--group", NHOM, "--members")
        if "consumer-" + NHOM not in nhom:      # NiFi không hiện lỗi nào trên giao diện khi không nối được Kafka
            print(f"  NiFi KHÔNG đang đọc Kafka (nhóm {NHOM} không có thành viên). Xem process group {PG_NAME} có chạy không, "
                  "rồi: docker compose logs nifi --since 5m | grep -i kafka | tail")
        print("  CHỜ = đang gom lô (5 phút), đang ghi, hoặc luồng đang dừng. Chạy lại --kiem sau ít phút.")
    if f and f.pg and f.loi():
        f.bao_loi()
    return lech, cho


def nap_lai(f):
    if not f.loi():
        print("  Hàng đợi LỖI trống, không có gì để nạp lại.")
        return
    print(f"  Đưa {sum(f.loi().values())} lô quay lại luồng")
    procs = [p for n, p in f.cac_proc().items() if n.startswith("LỖI")]
    for p in procs:
        f.nf.run_proc(p)
    for _ in range(60):
        if not f.loi():
            break
        time.sleep(1)
    for p in procs:         # luôn dừng lại: lần sau lỗi thì lô phải nằm yên ở đây
        f.nf.run_proc(p, "STOPPED")
    f.chay()                # bật lại phần đọc Kafka nếu --tao-lai đã dừng nó
    for _ in range(24):     # chờ ghi xong, hoặc lỗi trở lại
        time.sleep(5)
        if f.loi() or not f.dang_cho():
            break


def main():
    ap = argparse.ArgumentParser(description="Kafka → bronze")
    ap.add_argument("--kiem", action="store_true", help="chỉ đối chiếu offset")
    ap.add_argument("--nap-lai", action="store_true", help="ghi lại các lô ở hàng đợi LỖI")
    ap.add_argument("--tao-lai", action="store_true", help="xoá process group rồi dựng lại")
    ap.add_argument("--gom", default="5 min", help="thời gian gom một lô (dùng khi dựng luồng)")
    a = ap.parse_args()
    if a.kiem:
        sys.exit(1 if kiem(Flow(PG_NAME))[0] else 0)

    f = Flow(PG_NAME)
    if a.nap_lai:
        if not f.pg:
            sys.exit(f"Chưa có process group {PG_NAME}.")
        nap_lai(f)
        sys.exit(1 if kiem(f)[0] else 0)

    print("1. Topic và bảng bronze")
    co = set(kafka_cli(f"{KB}/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list").split())
    thieu = [t for t in TOPIC if t not in co]
    if thieu:
        sys.exit(f"Chưa có topic {', '.join(thieu)} — chạy: python3 infra/scripts/kafka_topics.py")
    for n in TOPIC.values():
        tao_bang(n["bang"], n["cot"] + TECH_KAFKA, n["mo_ta"])

    print("2. Luồng NiFi")
    if f.pg and a.tao_lai:
        if f.loi():
            sys.exit("Hàng đợi LỖI còn dữ liệu, dựng lại sẽ mất. Chạy --nap-lai trước.")
        # Dừng đọc Kafka, để phần đã đọc ghi nốt xuống bronze rồi mới xoá
        for ten, p in f.cac_proc().items():
            if ten.startswith("Đọc ") and p["state"] == "RUNNING":
                f.nf.run_proc(p, "STOPPED")
        print("  Chờ ghi nốt phần đã đọc (tối đa một chu kỳ gom lô)...", flush=True)
        for _ in range(90):
            time.sleep(5)
            if f.dang_cho() == sum(f.loi().values()):
                break
        if f.loi():
            sys.exit("Phát sinh lô LỖI trong lúc chờ. Chạy --nap-lai rồi thử lại.")
        time.sleep(5)
        f.xoa_pg()
    if f.pg:
        print(f"  Đã có process group {PG_NAME} — dùng lại (dựng lại: --tao-lai)")
    else:
        dung(f, a.gom)
    f.chay()
    print(f"  OK  đang đọc: {', '.join(TOPIC)}")

    print("3. ", end="")
    time.sleep(5)
    if kiem(f)[0]:
        sys.exit("Có lệch — xem dòng LỆCH ở trên.")
    print("XONG. Generator gửi message thì tối đa khoảng 5 phút sau có trong bronze.")


if __name__ == "__main__":
    main()
