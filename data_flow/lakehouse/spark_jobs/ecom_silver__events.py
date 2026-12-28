"""bronze.web__ga4_events (Kafka, mọi cột chuỗi, phần lồng nhau là JSON) -> silver (data_design/02 §6, 04 §3):
ecom__events, ecom__event_items, ecom__event_receipts, ecom__sessions.

- Tăng dần theo _ingest_ts (_checkpoint, đọc chồng 1 giờ); --lam-lai đọc lại toàn bộ.
- R-EVT-01 thiếu event_id / user_pseudo_id / ga_session_id (kể cả message không phải JSON), R-EVT-02 event_ts
  không đọc được -> cách ly, record_key = topic:partition:offset.
- PR-12 trùng event_id: giữ bản _ingest_ts sớm nhất; ghi chỉ-chèn nên bản đến sau không đè.
  ecom__event_receipts giữ (topic, partition, offset) -> event_id để gold đếm S-DUP (một event_id nhiều offset).
- R-EVT-03 event_name lạ, R-EVT-05 trễ > 1 giờ (is_late_arrival), R-EVT-06 event_ts sau lúc gửi > 5 phút,
  R-EVT-09 thiếu tham số bắt buộc hoặc sai kiểu (S-DRIFT), R-EVT-07 item_id không có trong ecom__products.
- R-EVT-08 (purchase không có đơn sau 2 chu kỳ) tính ở gold (dq__reconciliation), vì cần chờ đơn về.
- Phiên: tính lại toàn bộ phiên có sự kiện mới. R-SES-01 is_bot: > 200 sự kiện hoặc trung vị khoảng cách < 1 giây.
"""
import argparse

from ecom_chung import (CUR, F, Window, bao, bat_dau, date_local, dedupe, doc_silver, finish, flags, ghi_moc,
                        ket_thuc, lo_moi, map_expr, raw, reject, s, sp, t, tech_cols, ts_iso, usd, with_fx, write_merge)

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
ap.add_argument("--lam-lai", action="store_true", help="bỏ qua mốc, đọc lại toàn bộ bronze")
args = ap.parse_args()
bat_dau("ecom_silver__events", args.target_schema)

JOB, TB, SRC = "ecom_silver__events", "web__ga4_events", "ga4_sim"
EVENTS = ["session_start", "page_view", "login", "search", "view_item_list", "view_item", "add_to_cart",
          "remove_from_cart", "begin_checkout", "add_payment_info", "purchase"]
ORDER_SRC = {"BR": "olist", "UK": "uci_retail", "VN": "shop", "US": "shop"}
ITEM_SRC = {"BR": "olist", "UK": "uci_retail", "VN": "amazon", "US": "amazon"}
LANG = {"VN": "vi", "BR": "pt", "UK": "en", "US": "en"}
PARAMS = "array<struct<key:string,value:struct<string_value:string,int_value:string,double_value:string>>>"
ITEMS = ("array<struct<item_id:string,item_name:string,item_brand:string,item_category:string,price:string,"
         "quantity:string,coupon:string>>")
# Bỏ dấu tiếng Việt / Bồ Đào Nha cho search_term_norm (không UDF)
CO_DAU = "àáạảãâầấậẩẫăằắặẳẵèéẹẻẽêềếệểễìíịỉĩòóọỏõôồốộổỗơờớợởỡùúụủũưừứựửữỳýỵỷỹđçü"
KHONG_DAU = "aaaaaaaaaaaaaaaaaeeeeeeeeeeeiiiiiooooooooooooooooouuuuuuuuuuuyyyyydcu"
assert len(CO_DAU) == len(KHONG_DAU)

b, moc = lo_moi(JOB, TB, lam_lai=args.lam_lai)
if b is None:
    bao(f"     ecom__events: không có lô mới trong bronze.{TB}")
    ket_thuc("silver events (GA4)")
    raise SystemExit(0)

# ------------------------------------------------------------------ parse
d = (b.withColumn("__eid", s(raw(b, "event_id"))).withColumn("__upid", s(raw(b, "user_pseudo_id")))
      .withColumn("market", s(raw(b, "market"))).withColumn("event_name", s(raw(b, "event_name")))
      .withColumn("__p", F.from_json(raw(b, "event_params"), PARAMS))
      .withColumn("__pm", F.map_from_entries(F.transform(F.coalesce("__p", F.array().cast(PARAMS)), lambda x: F.struct(
          x["key"], F.coalesce(x["value"]["string_value"], x["value"]["int_value"], x["value"]["double_value"])))))
      .withColumn("__gsid", F.col("__pm")["ga_session_id"])
      .withColumn("__ts_raw", s(raw(b, "event_ts")))
      .withColumn("event_ts", F.coalesce(ts_iso(F.col("__ts_raw")),
                                         F.timestamp_micros(s(raw(b, "event_timestamp")).cast("long"))))
      .withColumn("__rk", F.concat_ws(":", raw(b, "_kafka_topic"), raw(b, "_kafka_partition"), raw(b, "_kafka_offset"))))
good, bad = reject(d, TB, SRC, F.col("market"), F.col("__rk"), [
    (F.col("__eid").isNull() | F.col("__upid").isNull() | F.col("__gsid").isNull(), "R-EVT-01"),
    (F.col("event_ts").isNull(), "R-EVT-02")],
    "thiếu event_id/user_pseudo_id/ga_session_id hoặc event_ts không đọc được", raw_json=raw(b, "_raw"))
good = good.cache()
n_good = good.count()

# biên nhận: mọi message hợp lệ, kể cả bản trùng
receipts = good.select(raw(good, "_kafka_topic").alias("kafka_topic"),
                       raw(good, "_kafka_partition").cast("int").alias("kafka_partition"),
                       raw(good, "_kafka_offset").cast("long").alias("kafka_offset"), F.col("__eid").alias("event_id"),
                       "market", F.col("_batch_id"), F.to_timestamp("_ingest_ts").alias("_ingest_ts"))
receipts = dedupe(receipts, ["kafka_topic", "kafka_partition", "kafka_offset"], [F.col("_ingest_ts").asc()])
write_merge(receipts, "ecom__event_receipts", ["kafka_topic", "kafka_partition", "kafka_offset"], chi_them=True)

e = dedupe(good, ["__eid"], [F.col("_ingest_ts").asc(), F.col("_batch_id").asc()])         # PR-12
n_dup_lo = n_good - e.count()

dev = F.from_json(raw(e, "device"), "struct<category:string,operating_system:string,language:string,is_app:string>")
geo = F.from_json(raw(e, "geo"), "struct<country:string,region:string,city:string>")
trs = F.from_json(raw(e, "traffic_source"), "struct<source:string,medium:string,name:string>")
eco = F.from_json(raw(e, "ecommerce"), "struct<currency:string,value:string,shipping:string,transaction_id:string>")
e = (e.withColumn("__dev", dev).withColumn("__geo", geo).withColumn("__trs", trs).withColumn("__eco", eco)
      .withColumn("__items", F.from_json(raw(e, "items"), ITEMS))
      .withColumn("__sent", F.coalesce(ts_iso(raw(e, "sent_sim_ts")), ts_iso(raw(e, "sent_ts"))))
      .withColumn("event_date_local", date_local(F.col("event_ts"), F.col("market")))
      .withColumn("currency", F.coalesce(F.col("__eco")["currency"], map_expr(CUR, F.col("market")))))
e = with_fx(e, "event_date_local", "currency")

pm = F.col("__pm")
n_items = F.coalesce(F.size("__items"), F.lit(0))
n_items = F.when(n_items < 0, 0).otherwise(n_items)
val = F.col("__eco")["value"]
need = {  # R-EVT-09: tham số bắt buộc theo event_name (02 §3.1)
    "session_start": pm["page_location"].isNull(), "page_view": pm["page_location"].isNull(),
    "login": s(raw(e, "user_id")).isNull(),
    "search": pm["search_term"].isNull() | pm["n_results"].isNull(),
    "view_item_list": pm["item_list_name"].isNull() | (n_items == 0),
    "view_item": (n_items != 1) | val.isNull(), "add_to_cart": (n_items != 1) | val.isNull(),
    "remove_from_cart": (n_items != 1) | val.isNull(),
    "begin_checkout": (n_items == 0) | val.isNull(),
    "add_payment_info": (n_items == 0) | val.isNull() | pm["payment_type"].isNull(),
    "purchase": F.col("__eco")["transaction_id"].isNull() | val.isNull() | (n_items == 0)}
missing = F.lit(False)
for name, cond in need.items():
    missing = missing | ((F.col("event_name") == name) & cond)
# sai kiểu: tham số số nguyên mà gửi chuỗi (S-DRIFT engagement_time_msec)
drift = F.exists(F.coalesce("__p", F.array().cast(PARAMS)), lambda x: x["key"].isin(
    "ga_session_id", "ga_session_number", "engagement_time_msec", "n_results")
    & x["value"]["int_value"].isNull() & x["value"]["string_value"].isNotNull())
lat = F.unix_timestamp("__sent") - F.unix_timestamp("event_ts")
term = F.lower(F.trim(pm["search_term"]))
term_norm = F.regexp_replace(F.translate(term, CO_DAU, KHONG_DAU), r"\s+", " ")
osrc = map_expr(ORDER_SRC, F.col("market"))
events = e.select(
    F.col("__eid").alias("event_id"), F.lit(SRC).alias("source_system"), "market", "event_name", "event_ts",
    "event_date_local", F.concat_ws(".", "__upid", "__gsid").alias("session_id"), F.col("__upid").alias("user_pseudo_id"),
    s(raw(e, "user_id")).alias("customer_key"),
    F.col("__dev")["category"].alias("device_category"), F.col("__dev")["operating_system"].alias("os"),
    (F.lower(F.col("__dev")["is_app"]) == "true").alias("is_app"),
    F.col("__geo")["country"].alias("country"), F.col("__geo")["region"].alias("region"),
    F.col("__geo")["city"].alias("city"),
    F.col("__trs")["source"].alias("traffic_source"), F.col("__trs")["medium"].alias("traffic_medium"),
    F.col("__trs")["name"].alias("campaign"),
    pm["ga_session_id"].cast("long").alias("ga_session_id"), pm["ga_session_number"].cast("int").alias("ga_session_number"),
    pm["page_location"].alias("page_location"), pm["search_term"].alias("search_term"),
    term_norm.alias("search_term_norm"), F.when(term.isNotNull(), map_expr(LANG, F.col("market"))).alias("search_lang"),
    pm["n_results"].cast("double").cast("int").alias("n_results"), pm["item_list_name"].alias("item_list_name"),
    pm["payment_type"].alias("payment_type"),
    pm["engagement_time_msec"].cast("double").cast("long").alias("engagement_time_ms"),
    F.when(F.col("event_name") == "purchase", F.concat(osrc, F.lit(":"), F.col("__eco")["transaction_id"]))
     .alias("transaction_order_key"),
    "currency", val.cast("decimal(14,2)").alias("value_local"),
    F.col("__eco")["shipping"].cast("decimal(14,2)").alias("shipping_local"), "fx_rate_to_usd",
    usd(val.cast("decimal(14,2)")).alias("value_usd"), n_items.alias("n_items"),
    s(raw(e, "schema_version")).cast("int").alias("schema_version"),
    F.coalesce(lat > 3600, F.lit(False)).alias("is_late_arrival"), lat.alias("pipeline_latency_s"),
    F.col("__sent").alias("sent_ts"), F.lit(True).alias("is_synthetic"),
    flags((~F.col("event_name").isin(*EVENTS) | F.col("event_name").isNull(), "R-EVT-03"),
          (lat > 3600, "R-EVT-05"), (lat < -300, "R-EVT-06"), (missing | drift, "R-EVT-09"),
          (val.isNotNull() & F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
    "__items", *tech_cols()).cache()

finish("ecom__events", TB, n_good - n_dup_lo + bad.count(), events.drop("__items"), bad, ["event_id"],
       thay_het=False, chi_them=True, partition=("market", F.days("event_ts")), note=" sự kiện")
bao(f"     trùng event_id trong lô (PR-12): {n_dup_lo}")

# ------------------------------------------------------------------ event_items
it = events.select("event_id", "market", "event_name", "event_ts", "event_date_local", "session_id", "currency",
                   "fx_rate_to_usd", F.posexplode("__items").alias("item_index", "__it"), "_ingest_ts", "_source",
                   "_batch_id", "_silver_ts")
prods = doc_silver("ecom__products")
prods = prods.select("product_key", F.lit(True).alias("__ok")) if prods is not None else None
it = it.withColumn("product_key", F.concat(map_expr(ITEM_SRC, F.col("market")), F.lit(":"), F.col("__it")["item_id"]))
it = it.join(F.broadcast(prods), "product_key", "left") if prods is not None else it.withColumn("__ok", F.lit(None))
price = F.col("__it")["price"].cast("decimal(14,2)")
items = it.select(
    "event_id", "item_index", "market", "event_name", "event_ts", "event_date_local", "session_id", "product_key",
    F.col("__it")["item_id"].alias("item_id"), F.col("__it")["item_name"].alias("item_name"),
    F.col("__it")["item_brand"].alias("item_brand"), F.col("__it")["item_category"].alias("item_category"),
    "currency", price.alias("price_local"), "fx_rate_to_usd", usd(price).alias("price_usd"),
    F.coalesce(F.col("__it")["quantity"].cast("double").cast("int"), F.lit(1)).alias("quantity"),
    F.col("__it")["coupon"].alias("coupon"),
    flags((F.col("__ok").isNull(), "R-EVT-07")).alias("dq_flags"), "_ingest_ts", "_source", "_batch_id", "_silver_ts")
finish("ecom__event_items", TB, None, items, None, ["event_id", "item_index"], chi_them=True,
       partition=("market", F.days("event_ts")), note=" dòng sản phẩm")

# ------------------------------------------------------------------ phiên: tính lại các phiên bị chạm
touched = events.select("session_id", "event_date_local").groupBy("session_id").agg(
    F.min("event_date_local").alias("__d0"))
d0 = touched.agg(F.min("__d0")).first()[0]
ev = (sp().table(t("ecom__events")).where(F.col("event_date_local") >= F.date_sub(F.lit(d0), 1))
      .join(touched.select("session_id"), "session_id", "left_semi"))
w = Window.partitionBy("session_id").orderBy("event_ts", "event_id")
ev = ev.withColumn("__gap", F.unix_timestamp("event_ts") - F.unix_timestamp(F.lag("event_ts").over(w))) \
       .withColumn("__rn", F.row_number().over(w))
first = F.struct("event_ts", "event_id")


def nm(*names):
    return F.col("event_name").isin(*names)


ses = ev.groupBy("session_id").agg(
    F.first("market").alias("market"), F.first("user_pseudo_id").alias("user_pseudo_id"),
    F.max("customer_key").alias("customer_key"),
    F.min("event_ts").alias("session_start_ts"), F.max("event_ts").alias("session_end_ts"),
    F.min_by("device_category", first).alias("device_category"),
    F.min_by("traffic_source", first).alias("traffic_source"), F.min_by("traffic_medium", first).alias("traffic_medium"),
    F.min_by("campaign", first).alias("campaign"),
    F.min_by("page_location", F.struct(F.col("page_location").isNull(), "event_ts")).alias("landing_page"),
    F.count("*").cast("int").alias("n_events"),
    F.sum(nm("page_view").cast("int")).cast("int").alias("n_page_views"),
    F.sum(nm("search").cast("int")).cast("int").alias("n_searches"),
    F.sum((nm("search") & (F.col("n_results") == 0)).cast("int")).cast("int").alias("n_zero_result_searches"),
    F.sum(nm("view_item").cast("int")).cast("int").alias("n_items_viewed"),
    F.sum(nm("add_to_cart").cast("int")).cast("int").alias("n_add_to_cart"),
    F.max(nm("view_item")).alias("reached_view_item"), F.max(nm("add_to_cart")).alias("reached_add_to_cart"),
    F.max(nm("begin_checkout")).alias("reached_checkout"), F.max(nm("add_payment_info")).alias("reached_payment"),
    F.max(nm("purchase")).alias("converted"),
    F.min_by("transaction_order_key", F.struct(F.col("transaction_order_key").isNull(), "event_ts")).alias("order_key"),
    F.sum(F.when(nm("purchase"), F.col("value_local"))).cast("decimal(14,2)").alias("purchase_value_local"),
    F.sum(F.when(nm("purchase"), F.col("value_usd"))).cast("decimal(14,2)").alias("purchase_value_usd"),
    F.percentile_approx("__gap", 0.5).alias("__med_gap"), F.max("is_late_arrival").alias("__late"),
    F.max("_ingest_ts").alias("_ingest_ts"), F.max("_batch_id").alias("_batch_id"))
is_bot = (F.col("n_events") > 200) | ((F.col("n_events") >= 10) & (F.col("__med_gap") < 1))
sessions = ses.select(
    "session_id", F.lit(SRC).alias("source_system"), "market", "user_pseudo_id", "customer_key", "session_start_ts",
    "session_end_ts", date_local(F.col("session_start_ts"), F.col("market")).alias("session_date_local"),
    (F.unix_timestamp("session_end_ts") - F.unix_timestamp("session_start_ts")).alias("duration_s"),
    "device_category", "traffic_source", "traffic_medium", "campaign", "landing_page", "n_events", "n_page_views",
    "n_searches", "n_zero_result_searches", "n_items_viewed", "n_add_to_cart", "reached_view_item",
    "reached_add_to_cart", "reached_checkout", "reached_payment", "converted", "order_key", "purchase_value_local",
    "purchase_value_usd", F.coalesce(is_bot, F.lit(False)).alias("is_bot"), F.lit(True).alias("is_synthetic"),
    flags((is_bot, "R-SES-01"), (F.col("__late"), "R-EVT-05")).alias("dq_flags"),
    "_ingest_ts", F.lit("silver:ecom__events").alias("_source"), "_batch_id", F.current_timestamp().alias("_silver_ts"))
finish("ecom__sessions", TB, None, sessions, None, ["session_id"], partition=("market",), note=" phiên tính lại")

ghi_moc(JOB, TB, moc)
good.unpersist()
events.unpersist()
ket_thuc("silver events (GA4)", [("ecom__events", None), ("ecom__sessions", None), ("ecom__event_items", None)])
