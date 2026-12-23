"""Amazon Reviews 2023 -> silver chung (data_design/03 §1, §3.1, §3.2; 04 §3):

- bronze.amazon__item_metadata -> ecom__products (product_key = amazon:<parent_asin>, market = EXT) + ecom__category_map.
  Đây cũng là catalog của shop VN/US: dòng hàng shop trỏ product_key amazon:<asin>.
  PR-14 nhiều bản metadata -> _ingest_ts mới nhất. R-ALL-01 thiếu parent_asin, R-META-01 cột JSON hỏng -> cách ly.
  R-META-02 price không phải số -> cận dưới của khoảng / NULL + cờ. R-META-03 danh mục không ánh xạ được -> unknown.
  Danh mục chung: nhóm = thư mục landing/amazon/meta/<nhóm>/ -> seed ref__amazon_category_l1 (cấp 1);
  cấp 2 = phần tử đầu của categories, không có thì main_category.
- bronze.amazon__reviews -> ecom__reviews (source_system amazon, market EXT, order_key NULL).
  review_key = amazon:<sha2(user_id|parent_asin|timestamp)[:24]>. R-ALL-01 thiếu khoá, R-ALL-02 timestamp hỏng,
  R-REV-01 rating ngoài 1–5 -> cách ly. R-REV-02 tiêu đề và nội dung rỗng, R-REV-03 < 3 từ hoặc ký tự lặp,
  R-REV-04 parent_asin không có trong metadata -> cờ. PR-02 trùng: giữ bản _ingest_ts sớm nhất.
  Review vài triệu dòng -> đọc tăng dần theo _ingest_ts (_checkpoint), --lam-lai để đọc lại toàn bộ.
Cảm xúc, khía cạnh do job ML (M1) điền sau -> NULL ở đây.
"""
import argparse

from ecom_chung import (F, bao, bat_dau, dedupe, doc_silver, finish, flags, ghi_moc, ket_thuc, latest_per_file,
                        lo_moi, raw, reject, s, tech_cols)

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
ap.add_argument("--phan", choices=["all", "meta", "reviews"], default="all")
ap.add_argument("--lam-lai", action="store_true", help="review: bỏ qua mốc, đọc lại toàn bộ bronze")
args = ap.parse_args()
bat_dau("ecom_silver__amazon", args.target_schema)

SRC, MARKET, JOB = "amazon", "EXT", "ecom_silver__amazon"
TB_META, TB_REV = "amazon__item_metadata", "amazon__reviews"
IMG = "array<struct<thumb:string,large:string,variant:string,hi_res:string>>"


def sach(c):
    """Bỏ thẻ HTML, thực thể &..;, ký tự điều khiển, gộp khoảng trắng; rỗng -> NULL."""
    v = F.regexp_replace(c, r"<[^>]+>", " ")
    v = F.regexp_replace(v, r"&[a-zA-Z#0-9]+;", " ")
    v = F.regexp_replace(v, r"[\p{Cntrl}]", " ")
    return s(F.regexp_replace(v, r"\s+", " "))


def json_hong(raw_c, parsed):
    """Có chuỗi (không phải null/None) mà parse ra NULL."""
    return raw_c.isNotNull() & ~F.lower(raw_c).isin("null", "none") & parsed.isNull()


# ------------------------------------------------------------------ metadata -> products
def meta():
    b = latest_per_file(TB_META)
    d = (b.withColumn("__asin", s(raw(b, "parent_asin")))
          .withColumn("__grp", F.regexp_extract(raw(b, "_file_path"), r"amazon/meta/([^/]+)/", 1))
          .withColumn("__feat_raw", s(raw(b, "features"))).withColumn("__feat", F.from_json("__feat_raw", "array<string>"))
          .withColumn("__desc_raw", s(raw(b, "description"))).withColumn("__desc", F.from_json("__desc_raw", "array<string>"))
          .withColumn("__cat_raw", s(raw(b, "categories"))).withColumn("__cats", F.from_json("__cat_raw", "array<string>"))
          .withColumn("__det_raw", s(raw(b, "details")))
          .withColumn("__det", F.from_json("__det_raw", "map<string,string>"))
          .withColumn("__img_raw", s(raw(b, "images"))).withColumn("__img", F.from_json("__img_raw", IMG)))
    good, bad = reject(d, TB_META, SRC, MARKET, F.col("__asin"), [
        (F.col("__asin").isNull(), "R-ALL-01"),
        (json_hong(F.col("__feat_raw"), F.col("__feat")) | json_hong(F.col("__desc_raw"), F.col("__desc"))
         | json_hong(F.col("__cat_raw"), F.col("__cats")) | json_hong(F.col("__det_raw"), F.col("__det"))
         | json_hong(F.col("__img_raw"), F.col("__img")), "R-META-01")],
        "thiếu parent_asin hoặc cột JSON hỏng", raw_json=F.coalesce(raw(b, "_raw"), F.to_json(F.struct("__asin"))))
    n_lot = good.select("__asin").distinct().count() + bad.count()
    good = dedupe(good, ["__asin"], [F.col("_ingest_ts").desc(), F.col("_batch_id").desc()])   # PR-14

    # R-META-02: "12.99" giữ; "$1,299.00", "from 9.99 - 19.99" -> số đầu tiên (cận dưới) + cờ; "None"/rỗng -> NULL
    p_raw = F.when(~F.lower(s(raw(good, "price"))).isin("none", "null", "nan"), s(raw(good, "price")))
    p_num = F.regexp_extract(F.regexp_replace(p_raw, ",", ""), r"([0-9]+(?:\.[0-9]+)?)", 1)
    price = F.when(p_num != "", p_num.cast("decimal(14,2)"))
    seed = doc_silver("ref__amazon_category_l1")
    if seed is None:
        raise SystemExit("thiếu seed ref__amazon_category_l1: chạy dbt seed trước")
    seed = seed.select(F.col("source_category").alias("__grp"), F.col("category_l1").alias("__l1"))
    imgs = F.coalesce(F.filter("__img", lambda x: x["variant"] == "MAIN"), F.array().cast(IMG))
    img0 = F.coalesce(imgs[0], F.col("__img")[0])
    brand = F.coalesce(sach(F.col("__det")["Brand"]), sach(F.col("__det")["brand"]),
                       sach(F.col("__det")["Manufacturer"]), sach(raw(good, "store")))
    l2 = F.lower(F.regexp_replace(F.coalesce(sach(F.col("__cats")[0]), sach(raw(good, "main_category")),
                                             F.col("__grp")), r"[^A-Za-z0-9]+", "_"))
    g = good.join(F.broadcast(seed), "__grp", "left")
    out = g.select(
        F.concat(F.lit(f"{SRC}:"), "__asin").alias("product_key"), F.lit(SRC).alias("source_system"),
        F.lit(MARKET).alias("market"), F.col("__asin").alias("source_product_id"),
        sach(raw(good, "title")).alias("title"), brand.alias("brand"), sach(raw(good, "store")).alias("store"),
        F.coalesce(img0["large"], img0["hi_res"], img0["thumb"]).alias("main_image_url"),
        F.col("__grp").alias("source_category"), F.coalesce("__l1", F.lit("unknown")).alias("category_l1"),
        l2.alias("category_l2"), F.lit("manual").alias("mapping_method"),
        F.coalesce("__cats", F.array().cast("array<string>")).alias("category_path"),
        sach(F.array_join("__feat", " | ")).alias("features_text"),
        sach(F.array_join("__desc", " ")).alias("description_text"),
        F.coalesce(F.map_filter("__det", lambda k, v: v.isNotNull()),
                   F.create_map().cast("map<string,string>")).alias("attributes"),
        price.alias("list_price_local"), F.lit("USD").alias("currency"), price.alias("list_price_usd"),
        s(raw(good, "average_rating")).cast("double").alias("average_rating"),
        s(raw(good, "rating_number")).cast("double").cast("int").alias("rating_number"),
        F.lit(False).alias("is_synthetic"),
        flags((p_raw.isNotNull() & ~p_raw.rlike(r"^[0-9]+(\.[0-9]+)?$"), "R-META-02"),
              (F.col("__l1").isNull(), "R-META-03"),
              (sach(raw(good, "title")).isNull(), "R-PRD-04")).alias("dq_flags"),
        *tech_cols())
    finish("ecom__products", TB_META, n_lot, out, bad, ["product_key"], xoa_khac=f"source_system = '{SRC}'")

    cmap = (out.groupBy("source_category", "category_l1").agg(F.count("*").alias("n_products"),
                                                            F.max("_ingest_ts").alias("_ingest_ts"))
            .select(F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"), "source_category",
                    "category_l1", F.lower("source_category").alias("category_l2"), F.lit("manual").alias("mapping_method"),
                    F.when(F.col("category_l1") == "unknown", 0.0).otherwise(1.0).alias("mapping_confidence"),
                    "n_products", flags((F.col("category_l1") == "unknown", "R-META-03")).alias("dq_flags"),
                    "_ingest_ts", F.lit("seed:ref__amazon_category_l1").alias("_source"),
                    F.lit(None).cast("string").alias("_batch_id"), F.current_timestamp().alias("_silver_ts")))
    finish("ecom__category_map", TB_META, None, cmap, None, ["source_system", "source_category"],
           xoa_khac=f"source_system = '{SRC}'", note=" nhóm")


# ------------------------------------------------------------------ reviews (tăng dần)
def reviews():
    b, moc = lo_moi(JOB, TB_REV, lam_lai=args.lam_lai)
    if b is None:
        bao(f"     ecom__reviews (amazon): không có lô mới trong bronze.{TB_REV}")
        return
    d = (b.withColumn("__uid", s(raw(b, "user_id"))).withColumn("__asin", s(raw(b, "parent_asin")))
          .withColumn("__ts_raw", s(raw(b, "timestamp")))
          .withColumn("created_ts", F.timestamp_millis(F.col("__ts_raw").cast("double").cast("long")))
          .withColumn("__r_raw", s(raw(b, "rating"))).withColumn("rating", F.col("__r_raw").cast("double").cast("int"))
          .withColumn("title", sach(raw(b, "title"))).withColumn("body", sach(raw(b, "text")))
          .withColumn("review_key", F.concat(F.lit(f"{SRC}:"), F.substring(
              F.sha2(F.concat_ws("|", "__uid", "__asin", "__ts_raw"), 256), 1, 24))))
    good, bad = reject(d, TB_REV, SRC, MARKET, F.coalesce("review_key", F.concat_ws("|", "__uid", "__asin", "__ts_raw")), [
        (F.col("__uid").isNull() | F.col("__asin").isNull() | F.col("__ts_raw").isNull(), "R-ALL-01"),
        (F.col("__ts_raw").isNotNull() & F.col("created_ts").isNull(), "R-ALL-02"),
        (F.col("rating").isNull() | ~F.col("rating").between(1, 5), "R-REV-01")],
        "thiếu khoá, timestamp hỏng hoặc rating ngoài 1–5",
        raw_cols=["rating", "title", "text", "asin", "parent_asin", "user_id", "timestamp"])
    n_lot = good.select("review_key").distinct().count() + bad.count()
    good = dedupe(good, ["review_key"], [F.col("_ingest_ts").asc(), F.col("_batch_id").asc()])   # PR-02
    prods = (doc_silver("ecom__products").where(F.col("source_system") == SRC)
             .select(F.col("source_product_id").alias("__asin"), F.lit(True).alias("__has_meta")))
    g = good.join(prods, "__asin", "left")
    words = F.size(F.split(F.coalesce("body", F.lit("")), " "))
    out = g.select(
        "review_key", F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"),
        F.lit(None).cast("string").alias("source_review_id"), F.lit(None).cast("string").alias("order_key"),
        F.concat(F.lit(f"{SRC}:"), "__asin").alias("product_key"),
        F.concat(F.lit(f"{SRC}:"), "__uid").alias("customer_key"),
        "rating", "title", "body", F.lit("en").alias("language"),
        "created_ts", F.to_date("created_ts").alias("created_date_local"),
        F.lit(None).cast("timestamp").alias("answered_ts"),
        s(raw(g, "helpful_vote")).cast("double").cast("int").alias("helpful_votes"),
        (F.lower(s(raw(g, "verified_purchase"))) == "true").alias("is_verified_purchase"),
        F.lit(None).cast("string").alias("sentiment_label"), F.lit(None).cast("double").alias("sentiment_score"),
        F.lit(None).cast("string").alias("sentiment_model"), F.lit(None).cast("array<string>").alias("aspects"),
        F.lit(None).cast("boolean").alias("is_rating_text_mismatch"),
        F.lit(False).alias("is_synthetic"), F.lit(None).cast("timestamp").alias("updated_at"),
        flags((F.col("title").isNull() & F.col("body").isNull(), "R-REV-02"),
              (F.col("body").isNotNull() & ((words < 3) | F.col("body").rlike(r"^(.)\1+$")), "R-REV-03"),
              (F.col("__has_meta").isNull(), "R-REV-04")).alias("dq_flags"),
        *tech_cols())
    finish("ecom__reviews", TB_REV, n_lot, out, bad, ["review_key"], thay_het=False)
    ghi_moc(JOB, TB_REV, moc)


if args.phan in ("all", "meta"):
    meta()
if args.phan in ("all", "reviews"):
    reviews()
ket_thuc("silver Amazon (EXT)", [("ecom__products", f"source_system = '{SRC}'"),
                                 ("ecom__reviews", f"source_system = '{SRC}'")])
