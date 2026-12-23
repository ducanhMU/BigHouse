"""Ticket CSKH, Bitext, manifest generator -> silver (data_design/03 §2, §3.3–3.4; 04 §3, §6):

- bronze.support__tickets -> ecom__support_tickets. ticket_key = shop:<ticket_id>; mã đơn trích từ text bằng regex
  (VN|US)-YYYY-NNNNNN. R-TKT-02 text rỗng -> cách ly; R-TKT-01 không có mã đơn, R-TKT-03 mã đơn không có trong
  ecom__orders -> cờ. PR-13 trùng ticket_id: bản sớm nhất. urgency theo luật (từ khoá, "!", chữ hoa).
  intent_pred / sentiment do job ML (M2, M1) điền sau. Nhãn thật KHÔNG vào bảng này.
- bronze.bitext__corpus -> ecom__support_kb (1 dòng = 1 câu hỏi mẫu + câu trả lời mẫu theo intent).
- bronze.generator__manifest -> ecom__generator_runs, ecom__generator_injected (1 dòng / run / kịch bản),
  ecom__generator_ticket_labels (nhãn intent thật, chỉ dùng ở gold.ml__* và gold.dq__*).
Nguồn nhỏ (vài trăm ticket/ngày, 27 nghìn câu Bitext): đọc lại toàn bộ (mỗi file lấy lô mới nhất) mỗi lần.
"""
import argparse

from ecom_chung import (F, bao, bat_dau, date_local, dedupe, doc_silver, finish, flags, ket_thuc, latest_per_file,
                        raw, reject, s, tech_cols, ts_iso, bronze)

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
args = ap.parse_args()
bat_dau("ecom_silver__support", args.target_schema)

ORDER_RE = r"((VN|US)-[0-9]{4}-[0-9]{6,})"
URGENT = r"\b(urgent|urgently|asap|immediately|right now|now|angry|terrible|worst|unacceptable|ridiculous|still|again)\b"
INTENT_GROUP_FALLBACK = "OTHER"

# ------------------------------------------------------------------ ticket
if bronze("support__tickets") is not None:
    b = latest_per_file("support__tickets")
    d = (b.withColumn("__tid", s(raw(b, "ticket_id")))
          .withColumn("market", F.coalesce(s(raw(b, "market")), F.regexp_extract(F.col("__tid"), r"^(VN|US)-", 1)))
          .withColumn("text", s(F.regexp_replace(raw(b, "text"), r"\s+", " ")))
          .withColumn("__c_raw", s(raw(b, "created_at"))).withColumn("created_ts", ts_iso(F.col("__c_raw"))))
    good, bad = reject(d, "support__tickets", "shop", F.col("market"), F.coalesce("__tid", raw(b, "_file_path")), [
        (F.col("__tid").isNull(), "R-ALL-01"), (F.col("created_ts").isNull(), "R-ALL-02"),
        (F.col("text").isNull(), "R-TKT-02")], "thiếu mã ticket, created_at sai kiểu hoặc text rỗng",
        raw_json=F.coalesce(raw(b, "_raw"), F.to_json(F.struct("__tid", "text"))))
    n_lot = good.select("__tid").distinct().count() + bad.count()
    good = dedupe(good, ["__tid"], [F.col("created_ts").asc(), F.col("_ingest_ts").asc()])       # PR-13
    good = good.withColumn("__oid", F.regexp_extract("text", ORDER_RE, 1))
    good = good.withColumn("__oid", F.when(F.col("__oid") != "", F.col("__oid")))
    od = doc_silver("ecom__orders")
    od = (od.where("source_system = 'shop'").select(F.col("source_order_id").alias("__oid"), F.lit(True).alias("__ok"))
          if od is not None else None)
    g = good.join(od, "__oid", "left") if od is not None else good.withColumn("__ok", F.lit(None).cast("boolean"))
    letters = F.regexp_replace("text", r"[^A-Za-z]", "")
    upper_ratio = F.length(F.regexp_replace("text", r"[^A-Z]", "")) / F.greatest(F.length(letters), F.lit(1))
    n_bang = F.length("text") - F.length(F.regexp_replace("text", "!", ""))
    score = (F.when(F.lower("text").rlike(URGENT), 2).otherwise(0) + F.when(n_bang >= 2, 2).when(n_bang == 1, 1)
             .otherwise(0) + F.when((upper_ratio > 0.5) & (F.length(letters) >= 8), 2).otherwise(0))
    out = g.select(
        F.concat(F.lit("shop:"), "__tid").alias("ticket_key"), F.lit("shop").alias("source_system"), "market",
        F.col("__tid").alias("source_ticket_id"),
        F.when(F.col("__oid").isNotNull(), F.concat(F.lit("shop:"), "__oid")).alias("order_key"),
        F.when(s(raw(g, "customer_id")).isNotNull(), F.concat(F.lit("shop:"), s(raw(g, "customer_id")))).alias("customer_key"),
        F.lower(s(raw(g, "channel"))).alias("channel"), "created_ts",
        date_local(F.col("created_ts"), F.col("market")).alias("created_date_local"), "text",
        F.lit("en").alias("language"),
        F.lit(None).cast("string").alias("intent_pred"), F.lit(None).cast("double").alias("intent_confidence"),
        F.lit(None).cast("string").alias("intent_model"), F.lit(None).cast("string").alias("intent_group"),
        F.lit(None).cast("string").alias("sentiment_label"), F.lit(None).cast("double").alias("sentiment_score"),
        F.when(score >= 3, "high").when(score >= 1, "medium").otherwise("low").alias("urgency"),
        F.lit(True).alias("is_synthetic"),
        flags((F.col("__oid").isNull(), "R-TKT-01"), (F.col("__oid").isNotNull() & F.col("__ok").isNull(), "R-TKT-03"))
        .alias("dq_flags"), *tech_cols())
    finish("ecom__support_tickets", "support__tickets", n_lot, out, bad, ["ticket_key"],
           partition=("market",), xoa_khac="source_system = 'shop'")
else:
    bao("     bronze.support__tickets chưa có")

# ------------------------------------------------------------------ Bitext -> cơ sở tri thức
if bronze("bitext__corpus") is not None:
    b = latest_per_file("bitext__corpus")
    d = (b.withColumn("intent", F.lower(s(raw(b, "intent")))).withColumn("question_example", s(raw(b, "instruction")))
          .withColumn("answer_template", s(raw(b, "response"))))
    good, bad = reject(d, "bitext__corpus", "bitext", F.lit("EXT"),
                       F.concat_ws("|", "intent", F.substring("question_example", 1, 80)), [
                           (F.col("intent").isNull() | F.col("question_example").isNull(), "R-ALL-01"),
                           (F.col("answer_template").isNull(), "R-TKT-02")],
                       "thiếu intent, câu hỏi hoặc câu trả lời", raw_cols=["flags", "instruction", "category", "intent",
                                                                          "response"])
    good = good.withColumn("kb_key", F.substring(F.sha2(F.concat_ws("|", "intent", "question_example"), 256), 1, 24))
    n_lot = good.select("kb_key").distinct().count() + bad.count()
    good = dedupe(good, ["kb_key"], [F.col("_ingest_ts").desc(), F.col("answer_template")])
    out = good.select(
        "kb_key", F.lit("bitext").alias("source_system"), F.lit("EXT").alias("market"), "intent",
        F.coalesce(F.upper(s(raw(good, "category"))), F.lit(INTENT_GROUP_FALLBACK)).alias("intent_group"),
        "question_example", "answer_template", s(raw(good, "flags")).alias("language_flags"),
        F.array().cast("array<string>").alias("dq_flags"), *tech_cols())
    finish("ecom__support_kb", "bitext__corpus", n_lot, out, bad, ["kb_key"], partition=("intent_group",),
           xoa_khac="source_system = 'bitext'")
else:
    bao("     bronze.bitext__corpus chưa có")

# ------------------------------------------------------------------ manifest
if bronze("generator__manifest") is not None:
    b = latest_per_file("generator__manifest")
    INJ = "array<struct<scenario:string,n:bigint,event_ids:array<string>,session_ids:array<string>,order_ids:array<string>>>"
    LAB = "array<struct<ticket_id:string,intent:string,order_id:string>>"
    d = (b.withColumn("run_id", s(raw(b, "run_id")))
          .withColumn("started_ts", ts_iso(raw(b, "started_at"))).withColumn("ended_ts", ts_iso(raw(b, "ended_at"))))
    good, bad = reject(d, "generator__manifest", "generator", F.lit("ALL"), F.coalesce("run_id", raw(b, "_file_path")), [
        (F.col("run_id").isNull(), "R-ALL-01"), (F.col("started_ts").isNull(), "R-ALL-02")],
        "manifest thiếu run_id hoặc started_at", raw_json=raw(b, "_raw"))
    n_lot = good.select("run_id").distinct().count() + bad.count()
    # một run có thể ghi manifest nhiều lần (cộng dồn): giữ bản ended_at mới nhất
    good = dedupe(good, ["run_id"], [F.col("ended_ts").desc_nulls_last(), F.col("_ingest_ts").desc()]).cache()
    runs = good.select(
        "run_id", F.lit("generator").alias("source_system"), s(raw(good, "mode")).alias("mode"),
        F.from_json(raw(good, "markets"), "array<string>").alias("markets"), s(raw(good, "seed")).cast("bigint").alias("seed"),
        s(raw(good, "window")).alias("window"), "started_ts", "ended_ts",
        F.from_json(raw(good, "counts"), "map<string,bigint>").alias("counts"),
        s(raw(good, "schema_version")).cast("int").alias("schema_version"),
        F.array().cast("array<string>").alias("dq_flags"), *tech_cols())
    finish("ecom__generator_runs", "generator__manifest", n_lot, runs, bad, ["run_id"], partition=())
    inj = good.select("run_id", "started_ts", "ended_ts", F.explode(F.from_json(raw(good, "injected"), INJ)).alias("x"),
                      *tech_cols())
    inj = inj.select("run_id", F.col("x")["scenario"].alias("scenario"), F.col("x")["n"].alias("n_injected"),
                     F.coalesce(F.col("x")["event_ids"], F.array().cast("array<string>")).alias("event_ids"),
                     F.coalesce(F.col("x")["session_ids"], F.array().cast("array<string>")).alias("session_ids"),
                     F.coalesce(F.col("x")["order_ids"], F.array().cast("array<string>")).alias("order_ids"),
                     "started_ts", "ended_ts", "_ingest_ts", "_source", "_batch_id", "_silver_ts")
    finish("ecom__generator_injected", "generator__manifest", None, inj, None, ["run_id", "scenario"], partition=(),
           note=" (run, kịch bản)")
    lab = good.select("run_id", F.explode(F.from_json(raw(good, "ticket_labels"), LAB)).alias("x"), *tech_cols())
    lab = lab.select(F.concat(F.lit("shop:"), F.col("x")["ticket_id"]).alias("ticket_key"), "run_id",
                     F.col("x")["intent"].alias("intent_true"),
                     F.when(F.col("x")["order_id"].isNotNull(), F.concat(F.lit("shop:"), F.col("x")["order_id"]))
                     .alias("order_key"), "_ingest_ts", "_source", "_batch_id", "_silver_ts")
    lab = dedupe(lab, ["ticket_key"], [F.col("run_id")])
    finish("ecom__generator_ticket_labels", "generator__manifest", None, lab, None, ["ticket_key"], partition=(),
           note=" nhãn ticket")
    good.unpersist()
else:
    bao("     bronze.generator__manifest chưa có")

ket_thuc("silver support + generator", [("ecom__support_tickets", None)])
