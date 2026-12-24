"""bronze.olist__* (9 bảng) -> các bảng silver chung ecom__* (+ ecom__rejected), theo data_design/00, 01 §5, 03 §3.1, 04.

Olist là MỘT nguồn (source_system = olist, market = BR) đổ vào mô hình silver chung của mọi thị trường:

  --step 1  tham chiếu : geolocation -> ecom__geolocation ; product_category_name_translation -> ecom__category_map
  --step 2  thực thể   : customers -> ecom__customers (1 dòng / customer_unique_id) ; sellers -> ecom__sellers ;
                         products -> ecom__products
  --step 3  giao dịch  : orders, order_items, order_payments -> ecom__orders, ecom__order_items, ecom__payments
  --step 4  text       : order_reviews -> ecom__reviews
  --step all           : cả 4 bước

Quy ước chung (data_design/00):
- Khoá có tiền tố nguồn: order_key = olist:<order_id>, customer_key = olist:<customer_unique_id>, ...; giữ mã gốc source_*.
- Giờ Olist là giờ Brazil không múi giờ -> UTC (*_ts) + ngày địa phương (*_date_local).
- Trạng thái chung (01 §5.1) + giữ source_status. Tiền decimal(14,2): *_local (BRL) và *_usd.
- USD: tỷ giá ngày giao dịch từ ecom__fx_rates (as-of, ngày gần nhất <= ngày mua). Chưa có bảng tỷ giá thì
  *_usd = NULL + cờ R-ALL-08 (04 §2).
- Đọc lô bronze mới nhất (_batch_id lớn nhất) của mỗi bảng: nguồn nạp FULL, mỗi lô là ảnh đầy đủ của bảng.
- Ghi MERGE theo khoá (00 §7); bảng đã có mà thiếu cột mới thì thêm cột trước khi MERGE.
- Rule (04): P1 -> ecom__rejected (kèm mã rule), P2/P3 -> dq_flags. Không fill mốc thời gian.
- Đối soát mỗi bảng: số khoá ở lô bronze = số khoá vào silver + số dòng bị cách ly; lệch thì job lỗi.

Nơi ghi: --target-schema, nếu không có thì biến LH_DEV_SCHEMA (lh spark-submit đặt sẵn dev_<tên>), cuối cùng là silver.
"""
import argparse
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--step", default="all", choices=["1", "2", "3", "4", "all"])
ap.add_argument("--target-schema", default=None)
args = ap.parse_args()
SCHEMA = args.target_schema or os.environ.get("LH_DEV_SCHEMA") or "silver"
CAT = "iceberg"

spark = SparkSession.builder.appName(f"ecom_silver__olist_step{args.step}").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

TZ, SRC, MARKET, CUR, COUNTRY = "America/Sao_Paulo", "olist", "BR", "BRL", "BR"
# 01 §5.1: trạng thái Olist -> trạng thái chung
STATUS_MAP = {"created": "placed", "approved": "paid", "invoiced": "paid", "processing": "paid",
              "shipped": "shipped", "delivered": "delivered", "canceled": "canceled", "unavailable": "canceled"}
# PR-03: cùng updated_at, trạng thái đi xa hơn thắng (số nhỏ hơn = ưu tiên hơn)
RANK_PR03 = {"canceled": 1, "unavailable": 1, "delivered": 2, "shipped": 3, "invoiced": 4,
             "processing": 5, "approved": 6, "created": 7}
# 01 §5.2: payment_method chuẩn hoá; Olist có 4 loại, còn lại (not_defined, lạ) -> unknown (R-PAY-01)
PAYMENT_MAP = {"credit_card": "credit_card", "debit_card": "debit_card", "boleto": "boleto", "voucher": "voucher"}
BR_STATES = ["AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA", "PB",
             "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO"]
LAT_MIN, LAT_MAX, LNG_MIN, LNG_MAX = -33.75, 5.27, -73.99, -34.79     # khung lãnh thổ Brazil (PR-04)
ACCENTS, PLAIN = "áàâãäéèêëíìîïóòôõöúùûüçñ", "aaaaaeeeeiiiiooooouuuucn"

# PR-07 bước 2: danh mục có trong products nhưng không có trong bảng dịch của Olist (bổ sung tay)
CATEGORY_EXTRA = {"pc_gamer": "pc_gamer",
                  "portateis_cozinha_e_preparadores_de_alimentos": "portable_kitchen_and_food_preparers"}
# 00 §6: danh mục chung cấp 1 cho 73 danh mục Olist (cấp 2 = tên tiếng Anh). mapping_method = manual.
CATEGORY_L1 = {
    "beauty_health": ["health_beauty", "perfumery", "diapers_and_hygiene"],
    "electronics": ["computers_accessories", "computers", "pc_gamer", "telephony", "fixed_telephony",
                    "tablets_printing_image", "electronics", "audio", "consoles_games", "cine_photo"],
    "home_furniture": ["bed_bath_table", "furniture_decor", "office_furniture", "furniture_living_room",
                       "furniture_bedroom", "furniture_mattress_and_upholstery",
                       "kitchen_dining_laundry_garden_furniture", "home_confort", "home_comfort_2"],
    "home_appliances": ["small_appliances", "home_appliances", "home_appliances_2", "air_conditioning",
                        "small_appliances_home_oven_and_coffee", "portable_kitchen_and_food_preparers"],
    "home_kitchen": ["housewares", "la_cuisine"],
    "tools_construction": ["construction_tools_construction", "costruction_tools_garden", "costruction_tools_tools",
                           "construction_tools_lights", "construction_tools_safety", "home_construction",
                           "garden_tools"],
    "fashion": ["fashion_bags_accessories", "fashion_shoes", "fashion_male_clothing", "fashio_female_clothing",
                "fashion_underwear_beach", "fashion_sport", "fashion_childrens_clothes", "luggage_accessories",
                "watches_gifts"],
    "sports_leisure": ["sports_leisure"],
    "toys_baby": ["toys", "baby"],
    "food_drinks": ["food_drink", "food", "drinks"],
    "books_media_music": ["books_technical", "books_general_interest", "books_imported", "music",
                          "cds_dvds_musicals", "dvds_blu_ray", "musical_instruments"],
    "office_stationery": ["stationery"],
    "auto": ["auto"],
    "pets": ["pet_shop"],
    "gifts_party_art": ["cool_stuff", "party_supplies", "christmas_supplies", "flowers", "art",
                        "arts_and_craftmanship"],
    "business_industry": ["agro_industry_and_commerce", "industry_commerce_and_business", "market_place",
                          "signaling_and_security", "security_and_services"],
}

SUMMARY = []


# ------------------------------------------------------------------ tiện ích
def t(name):
    return f"{CAT}.{SCHEMA}.{name}"


def latest_lot(bronze):
    """Lô bronze mới nhất của bảng (ảnh đầy đủ do NiFi nạp FULL)."""
    df = spark.table(f"{CAT}.bronze.{bronze}")
    lot = df.agg(F.max("_batch_id")).first()[0]
    return df.where(F.col("_batch_id") == lot), lot


def raw(df, name):
    """Cột bronze theo tên, chịu được tên lệch chút (vd 'shipping _limit_date'); không có thì NULL."""
    want = name.replace("_", "").replace(" ", "")
    for c in df.columns:
        if c.replace("_", "").replace(" ", "") == want:
            return F.col(f"`{c}`")
    return F.lit(None).cast("string")


def s(c):
    """R-ALL-04: trim, chuỗi rỗng -> NULL."""
    v = F.trim(c)
    return F.when(v == "", None).otherwise(v)


def ts_utc(c):
    """Chuỗi giờ Brazil 'YYYY-MM-DD HH:MI:SS' -> thời điểm UTC."""
    return F.to_utc_timestamp(F.to_timestamp(c), TZ)


def ts_with_offset(c):
    """updated_at dạng '2026-12-01 03:00:00.12+00' -> timestamp."""
    return F.to_timestamp(F.regexp_replace(F.trim(c), r"([+-]\d{2})$", "$1:00"))


def to_int(c):
    return c.cast("double").cast("int")


def bad_cast(raw_c, casted):
    """Có giá trị nhưng ép kiểu ra NULL (R-ALL-02 nếu bắt buộc, R-ALL-03 nếu không)."""
    return raw_c.isNotNull() & casted.isNull()


def flags(*pairs):
    """[(điều kiện, mã rule)] -> array các mã dính (bỏ NULL, không trùng)."""
    arr = F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(code)) for cond, code in pairs])
    return F.array_distinct(F.filter(arr, lambda x: x.isNotNull()))


def key(c):
    return F.concat(F.lit(f"{SRC}:"), c)


def map_expr(d, c):
    e = None
    for k, v in d.items():
        e = F.when(c == k, F.lit(v)) if e is None else e.when(c == k, F.lit(v))
    return e


def norm_zip(c):
    """R-ALL-05: zip BR đệm 5 số."""
    return F.when(c.isNotNull(), F.lpad(c, 5, "0"))


def norm_city(c):
    """R-ALL-05: viết thường, bỏ dấu, gộp khoảng trắng."""
    return F.when(c.isNotNull(), F.regexp_replace(F.translate(F.lower(c), ACCENTS, PLAIN), r"\s+", " "))


def norm_state(c):
    return F.when(c.isNotNull(), F.upper(c))


def addr_issue(zip_c, state_c):
    """R-ALL-06: zip sau chuẩn hoá không đúng 5 chữ số, hoặc bang không thuộc 27 bang."""
    return (zip_c.isNotNull() & ~zip_c.rlike(r"^[0-9]{5}$")) | (state_c.isNotNull() & ~state_c.isin(*BR_STATES))


def in_brazil(lat, lng):
    return lat.between(LAT_MIN, LAT_MAX) & lng.between(LNG_MIN, LNG_MAX)


def src_cols():
    return [F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market")]


def tech_cols():
    """Cột kỹ thuật silver (00 §7): giữ của dòng bronze được chọn + _silver_ts."""
    return [F.to_timestamp("_ingest_ts").alias("_ingest_ts"), F.col("_source"), F.col("_batch_id"),
            F.current_timestamp().alias("_silver_ts")]


def dedupe(df, keys, order_cols):
    w = Window.partitionBy(*keys).orderBy(*order_cols)
    return df.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").drop("__rn")


PR01 = [F.col("_ingest_ts").desc(), F.col("_batch_id").desc()]     # PR-01 khi không có updated_at


def reject(df, bronze, key_expr, checks, reason, raw_cols):
    """Dòng dính ít nhất một rule P1 -> cách ly. checks = [(điều kiện, mã)]; raw_cols = cột bronze gốc (raw_record).
    Trả về (sạch, cách ly)."""
    hit = F.lit(False)
    for cond, _ in checks:
        hit = hit | F.coalesce(cond, F.lit(False))
    bad = df.where(hit).select(
        F.lit(f"bronze.{bronze}").alias("source_table"), *src_cols(),
        key_expr.cast("string").alias("record_key"),
        flags(*checks).alias("rule_codes"),
        F.lit(reason).alias("reason"),
        F.to_json(F.struct(*[F.col(f"`{c}`") for c in raw_cols])).alias("raw_record"),
        F.col("_batch_id"),
        F.to_timestamp("_ingest_ts").alias("_ingest_ts"),
        F.current_timestamp().alias("rejected_at"))
    return df.where(~hit), bad


def write_merge(df, name, keys, guard_updated_at=False):
    """MERGE theo khoá (00 §7). Bảng đã có (vd bản P0) mà thiếu cột thì thêm cột; cột cũ không còn tính -> NULL."""
    target = t(name)
    if not spark.catalog.tableExists(target):
        w = df.writeTo(target).using("iceberg")
        if "market" in df.columns:
            w = w.partitionedBy(F.col("market"))
        w.create()
        return
    have = {f.name: f.dataType for f in spark.table(target).schema.fields}
    new = [f for f in df.schema.fields if f.name not in have]
    if new:
        cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in new)
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({cols})")
    for c, typ in have.items():
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast(typ))
    view = f"src_{name}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"tg.{k} = sr.{k}" for k in keys)
    guard = (" AND (tg.updated_at IS NULL OR sr.updated_at IS NULL OR sr.updated_at >= tg.updated_at)"
             if guard_updated_at else "")
    spark.sql(f"""
        MERGE INTO {target} tg USING {view} sr ON {on}
        WHEN MATCHED{guard} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def write_rejected(bad, bronze):
    """Mỗi lần chạy thay phần cách ly của bảng bronze đó (chạy lại cho cùng kết quả)."""
    target = t("ecom__rejected")
    if spark.catalog.tableExists(target):
        spark.sql(f"DELETE FROM {target} WHERE source_table = 'bronze.{bronze}'")
        bad.writeTo(target).append()
    else:
        bad.writeTo(target).using("iceberg").partitionedBy(F.col("source_system")).create()


def finish(name, bronze, lot, n_lot, out, bad, keys, guard=False, n_kept=None, note=""):
    """Ghi + đối soát: số khoá ở lô bronze = số khoá vào silver + số dòng cách ly."""
    out = out.cache()
    n_out = out.count()
    n_bad = bad.count()
    write_merge(out, name, keys, guard)
    write_rejected(bad, bronze)
    kept = n_out if n_kept is None else n_kept(out)
    ok = "OK" if n_lot == kept + n_bad else "LỆCH"
    SUMMARY.append(f"{ok:4} {name:20} <- bronze.{bronze} lô {lot}: {n_lot} = silver {kept}{note} + cách ly {n_bad}"
                   + (f" (silver {n_out} dòng)" if n_kept else ""))
    out.unpersist()


def flag_counts(name):
    rows = (spark.table(t(name)).where(F.col("source_system") == SRC)
            .select(F.explode("dq_flags").alias("rule")).groupBy("rule").count().orderBy("rule").collect())
    return ", ".join(f"{r['rule']}={r['count']}" for r in rows) or "không có cờ"


def fx_by_date(dates, date_col):
    """Tỷ giá BRL -> USD theo ngày (as-of: ngày gần nhất <= ngày giao dịch). Chưa có bảng tỷ giá -> None."""
    for name in (t("ecom__fx_rates"), f"{CAT}.silver.ecom__fx_rates"):
        if spark.catalog.tableExists(name):
            fx = spark.table(name).where(F.col("currency") == CUR).select("rate_date", "rate_to_usd")
            d = dates.select(F.col(date_col).alias("__d")).where("__d IS NOT NULL").distinct()
            return (d.join(F.broadcast(fx), F.col("rate_date") <= F.col("__d"))
                    .groupBy("__d").agg(F.max_by("rate_to_usd", "rate_date").cast("decimal(18,12)").alias("fx_rate_to_usd"))
                    .withColumnRenamed("__d", date_col))
    return None


def with_fx(df, fx, date_col):
    """Gắn fx_rate_to_usd theo ngày; fx = kết quả fx_by_date (None = chưa có bảng tỷ giá)."""
    if fx is None:
        return df.withColumn("fx_rate_to_usd", F.lit(None).cast("decimal(18,12)"))
    return df.join(F.broadcast(fx), date_col, "left")


def usd(c):
    return (c * F.col("fx_rate_to_usd")).cast("decimal(14,2)")


def geo_lookup():
    return spark.table(t("ecom__geolocation")).select(
        F.col("zip_code_prefix").alias("__zip"), F.col("city").alias("__geo_city"),
        F.col("state").alias("__geo_state"), F.col("lat").alias("__geo_lat"), F.col("lng").alias("__geo_lng"),
        F.lit(True).alias("__geo_found"))


def address(d, prefix):
    """Chuẩn hoá địa chỉ (R-ALL-05) cho customers/sellers."""
    return (d.withColumn("__zip_raw", s(raw(d, f"{prefix}_zip_code_prefix"))).withColumn("__zip", norm_zip(F.col("__zip_raw")))
             .withColumn("__city_raw", s(raw(d, f"{prefix}_city"))).withColumn("__city", norm_city(F.col("__city_raw")))
             .withColumn("__state_raw", s(raw(d, f"{prefix}_state"))).withColumn("__state", norm_state(F.col("__state_raw"))))


def address_pr06(g, ref_rule):
    """PR-06: giá trị của chính bảng -> geolocation theo zip -> NULL; toạ độ lấy từ geolocation."""
    return (g.withColumn("city", F.coalesce("__city", "__geo_city"))
             .withColumn("region", F.coalesce("__state", "__geo_state"))
             .withColumn("__addr_flags", F.array(
                 F.when((F.col("__zip_raw") != F.col("__zip")) | (F.col("__city_raw") != F.col("__city"))
                        | (F.col("__state_raw") != F.col("__state")), F.lit("R-ALL-05")),
                 F.when(addr_issue(F.col("__zip"), F.col("region")), F.lit("R-ALL-06")),
                 F.when(F.col("__geo_found").isNull(), F.lit(ref_rule)))))


# ------------------------------------------------------------------ bước 1: tham chiếu
def geolocation():
    """1 dòng / zip BR. R-ALL-01/02/05/06, R-GEO-02 (thiếu toạ độ, P1), R-GEO-07 (điểm ngoài Brazil, P3);
    PR-02 (trùng hoàn toàn: gom chung), PR-04 (toạ độ = trung vị điểm trong Brazil), PR-05 (tên phổ biến nhất)."""
    b, lot = latest_lot("olist__geolocation")
    d = (b.withColumn("__zip_raw", s(raw(b, "geolocation_zip_code_prefix"))).withColumn("__zip", norm_zip(F.col("__zip_raw")))
          .withColumn("__lat_raw", s(raw(b, "geolocation_lat"))).withColumn("__lng_raw", s(raw(b, "geolocation_lng")))
          .withColumn("__lat", F.col("__lat_raw").cast("double")).withColumn("__lng", F.col("__lng_raw").cast("double"))
          .withColumn("__city_raw", s(raw(b, "geolocation_city"))).withColumn("__city", norm_city(F.col("__city_raw")))
          .withColumn("__state_raw", s(raw(b, "geolocation_state"))).withColumn("__state", norm_state(F.col("__state_raw"))))
    n_points = d.count()       # 1 dòng bronze = 1 điểm; đối soát theo số điểm
    good, bad = reject(d, "olist__geolocation", F.col("__zip"), [
        (F.col("__zip").isNull(), "R-ALL-01"),
        (bad_cast(F.col("__lat_raw"), F.col("__lat")) | bad_cast(F.col("__lng_raw"), F.col("__lng")), "R-ALL-02"),
        (F.col("__lat_raw").isNull() | F.col("__lng_raw").isNull(), "R-GEO-02"),
    ], "thiếu zip hoặc toạ độ", b.columns)
    good = good.withColumn("__ok", in_brazil(F.col("__lat"), F.col("__lng")))
    coords = good.groupBy("__zip").agg(
        F.count("*").cast("int").alias("n_points"),
        F.percentile_approx(F.when(F.col("__ok"), F.col("__lat")), 0.5, 10000).alias("lat"),
        F.percentile_approx(F.when(F.col("__ok"), F.col("__lng")), 0.5, 10000).alias("lng"),
        F.max(F.when(~F.col("__ok"), 1).otherwise(0)).alias("__has_out"),
        F.max(F.when((F.col("__zip_raw") != F.col("__zip")) | (F.col("__city_raw") != F.col("__city"))
                     | (F.col("__state_raw") != F.col("__state")), 1).otherwise(0)).alias("__normed"),
        F.max("_ingest_ts").alias("_ingest_ts"), F.max("_source").alias("_source"), F.max("_batch_id").alias("_batch_id"))

    def mode(col):     # PR-05: phổ biến nhất, bằng nhau thì theo chữ cái
        c = good.where(F.col(col).isNotNull()).groupBy("__zip", col).count()
        w = Window.partitionBy("__zip").orderBy(F.col("count").desc(), F.col(col).asc())
        return c.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").select("__zip", col)

    geo = (coords.join(mode("__city"), "__zip", "left").join(mode("__state"), "__zip", "left")
           .select(F.col("__zip").alias("zip_code_prefix"), *src_cols(), F.lit(COUNTRY).alias("country"),
                   "lat", "lng", F.col("__city").alias("city"), F.col("__state").alias("state"), "n_points",
                   flags((F.col("__normed") == 1, "R-ALL-05"),
                         (addr_issue(F.col("__zip"), F.col("__state")), "R-ALL-06"),
                         (F.col("__has_out") == 1, "R-GEO-07")).alias("dq_flags"),
                   *tech_cols()))
    finish("ecom__geolocation", "olist__geolocation", lot, n_points, geo, bad, ["zip_code_prefix"],
           n_kept=lambda o: o.agg(F.sum("n_points")).first()[0] or 0, note=" điểm")


def category_map():
    """ecom__category_map (00 §6): danh mục Olist -> danh mục chung 2 cấp. Cấp 2 = tên tiếng Anh (PR-07: bảng dịch ->
    bổ sung tay), cấp 1 theo CATEGORY_L1. R-CAT-01/02 (P1), R-CAT-05 (trùng tên: giữ bản đầu), R-META-03 (chưa có cấp 1)."""
    b, lot = latest_lot("olist__product_category_name_translation")
    d = (b.withColumn("__cat", F.lower(s(raw(b, "product_category_name"))))
          .withColumn("__en", F.lower(s(raw(b, "product_category_name_english")))))
    good, bad = reject(d, "olist__product_category_name_translation", F.col("__cat"), [
        (F.col("__cat").isNull(), "R-CAT-01"), (F.col("__en").isNull(), "R-CAT-02")],
        "thiếu tên danh mục hoặc tên tiếng Anh", b.columns)
    n_lot = good.select("__cat").distinct().count() + bad.count()
    good = dedupe(good, ["__cat"], [F.col("_ingest_ts").asc(), F.col("__en").asc()])
    good = good.select("__cat", "__en", "_ingest_ts", "_source", "_batch_id")
    # Dựng bảng nhỏ bằng SQL VALUES (không dùng createDataFrame: executor và driver khác bản Python)
    extra_v = ", ".join(f"('{k}', '{v}')" for k, v in CATEGORY_EXTRA.items())
    extra = (spark.sql(f"SELECT * FROM VALUES {extra_v} AS x(__cat, __en)")
             .join(good.select("__cat"), "__cat", "left_anti")
             .select("__cat", "__en", F.lit(None).cast(good.schema["_ingest_ts"].dataType).alias("_ingest_ts"),
                     F.lit("seed").cast(good.schema["_source"].dataType).alias("_source"),
                     F.lit(None).cast(good.schema["_batch_id"].dataType).alias("_batch_id")))
    l1_v = ", ".join(f"('{c}', '{l1}')" for l1, cats in CATEGORY_L1.items() for c in cats)
    l1 = spark.sql(f"SELECT * FROM VALUES {l1_v} AS x(__en, __l1)")
    m = good.unionByName(extra).join(F.broadcast(l1), "__en", "left")
    out = m.select(
        *src_cols(), F.col("__cat").alias("source_category"),
        F.coalesce("__l1", F.lit("unknown")).alias("category_l1"), F.col("__en").alias("category_l2"),
        F.lit("manual").alias("mapping_method"), F.lit(1.0).alias("mapping_confidence"),
        flags((F.col("__l1").isNull(), "R-META-03")).alias("dq_flags"), *tech_cols())
    n_extra = extra.count()
    finish("ecom__category_map", "olist__product_category_name_translation", lot, n_lot, out, bad,
           ["source_system", "source_category"], n_kept=lambda o: o.count() - n_extra,
           note=f" (+{n_extra} bổ sung tay)")


# ------------------------------------------------------------------ bước 2: thực thể
def orders_light():
    """customer_id -> mốc mua đầu/cuối, từ lô orders mới nhất (dùng cho địa chỉ và first_seen_ts của khách)."""
    b, _ = latest_lot("olist__orders")
    return (b.select(s(raw(b, "customer_id")).alias("__cid"),
                     ts_utc(s(raw(b, "order_purchase_timestamp"))).alias("__pts"))
            .where("__cid IS NOT NULL").groupBy("__cid")
            .agg(F.min("__pts").alias("__first_ts"), F.max("__pts").alias("__last_ts")))


def customers():
    """1 dòng / người mua thật (customer_key = olist:<customer_unique_id>, 00 §3). R-ALL-01, R-CUS-02 (thiếu
    customer_unique_id, P1), R-ALL-05/06, R-CUS-06 (zip không có trong geolocation, P3); PR-01, PR-06.
    Một người mua có nhiều customer_id (mỗi đơn một mã): giữ cả danh sách source_customer_ids; địa chỉ lấy theo
    customer_id có đơn mới nhất (như PR-11)."""
    b, lot = latest_lot("olist__customers")
    d = address(b.withColumn("__cid", s(raw(b, "customer_id"))).withColumn("__uid", s(raw(b, "customer_unique_id"))),
                "customer")
    good, bad = reject(d, "olist__customers", F.col("__cid"), [
        (F.col("__cid").isNull(), "R-ALL-01"), (F.col("__uid").isNull(), "R-CUS-02")],
        "thiếu customer_id hoặc customer_unique_id", b.columns)
    n_lot = good.select("__cid").distinct().count() + bad.count()
    good = dedupe(good, ["__cid"], PR01)
    g = address_pr06(good.join(orders_light(), "__cid", "left").join(F.broadcast(geo_lookup()), "__zip", "left"),
                     "R-CUS-06")
    per_uid = Window.partitionBy("__uid")
    pick = Window.partitionBy("__uid").orderBy(F.col("__last_ts").desc_nulls_last(), F.col("__cid").asc())
    g = (g.withColumn("source_customer_ids", F.array_sort(F.collect_set("__cid").over(per_uid)))
          .withColumn("first_seen_ts", F.min("__first_ts").over(per_uid))
          .withColumn("__rn", F.row_number().over(pick)).where("__rn = 1"))
    out = g.select(
        key(F.col("__uid")).alias("customer_key"), *src_cols(), F.col("__uid").alias("source_customer_id"),
        "source_customer_ids", F.size("source_customer_ids").alias("n_source_ids"),
        F.lit(COUNTRY).alias("country"), "region", "city", F.col("__zip").alias("zip_code_prefix"),
        F.col("__geo_lat").alias("lat"), F.col("__geo_lng").alias("lng"), "first_seen_ts",
        F.lit(False).alias("is_guest"), F.lit(False).alias("is_synthetic"),
        F.array_distinct(F.filter("__addr_flags", lambda x: x.isNotNull())).alias("dq_flags"), *tech_cols())
    finish("ecom__customers", "olist__customers", lot, n_lot, out, bad, ["customer_key"],
           n_kept=lambda o: o.agg(F.sum("n_source_ids")).first()[0] or 0, note=" customer_id")


def sellers():
    """1 dòng / người bán. R-ALL-01, R-ALL-05/06, R-SEL-05 (zip không có trong geolocation), R-SEL-06 (tên thành
    phố có ký tự lạ); PR-01, PR-06."""
    b, lot = latest_lot("olist__sellers")
    d = address(b.withColumn("__sid", s(raw(b, "seller_id"))), "seller")
    good, bad = reject(d, "olist__sellers", F.col("__sid"), [(F.col("__sid").isNull(), "R-ALL-01")], "thiếu seller_id",
                       b.columns)
    n_lot = good.select("__sid").distinct().count() + bad.count()
    good = dedupe(good, ["__sid"], PR01)
    g = address_pr06(good.join(F.broadcast(geo_lookup()), "__zip", "left"), "R-SEL-05")
    weird_city = F.col("__city").isNotNull() & ~F.col("__city").rlike(r"^[a-z][a-z '\-]*$")
    out = g.select(
        key(F.col("__sid")).alias("seller_key"), *src_cols(), F.col("__sid").alias("source_seller_id"),
        F.lit(COUNTRY).alias("country"), "region", "city", F.col("__zip").alias("zip_code_prefix"),
        F.col("__geo_lat").alias("lat"), F.col("__geo_lng").alias("lng"), F.lit(False).alias("is_synthetic"),
        F.array_distinct(F.filter(F.concat("__addr_flags", F.array(F.when(weird_city, F.lit("R-SEL-06")))),
                                  lambda x: x.isNotNull())).alias("dq_flags"),
        *tech_cols())
    finish("ecom__sellers", "olist__sellers", lot, n_lot, out, bad, ["seller_key"])


def products():
    """1 dòng / sản phẩm. Olist không có tên, thương hiệu, ảnh -> NULL (01 §5.3). Danh mục chung qua ecom__category_map.
    R-ALL-01, R-PRD-07 (cân nặng <= 0, P1), R-ALL-03, R-PRD-01 (thiếu khối lượng/kích thước: PR-08, cờ),
    R-PRD-02 (không có danh mục), R-PRD-04/05/06 (độ dài tên/mô tả, số ảnh thiếu hoặc <= 0), R-PRD-09 (quá khổ),
    R-PRD-10 (danh mục không có trong bảng ánh xạ -> unknown); PR-01, PR-07, PR-08."""
    b, lot = latest_lot("olist__products")
    src = {"name_length": "product_name_lenght", "description_length": "product_description_lenght",
           "photos_qty": "product_photos_qty", "weight_g": "product_weight_g", "length_cm": "product_length_cm",
           "height_cm": "product_height_cm", "width_cm": "product_width_cm"}
    d = b.withColumn("__pid", s(raw(b, "product_id"))).withColumn("__cat", F.lower(s(raw(b, "product_category_name"))))
    for k, c in src.items():
        d = d.withColumn(f"__raw_{k}", s(raw(b, c))).withColumn(f"__{k}", to_int(F.col(f"__raw_{k}")))
    good, bad = reject(d, "olist__products", F.col("__pid"), [
        (F.col("__pid").isNull(), "R-ALL-01"), (F.col("__weight_g") <= 0, "R-PRD-07")],
        "thiếu product_id hoặc cân nặng <= 0", b.columns)
    n_lot = good.select("__pid").distinct().count() + bad.count()
    good = dedupe(good, ["__pid"], PR01)
    cmap = spark.table(t("ecom__category_map")).where(F.col("source_system") == SRC).select(
        F.col("source_category").alias("__cat"), F.col("category_l1").alias("__l1"),
        F.col("category_l2").alias("__l2"), F.lit(True).alias("__mapped"))
    g = good.join(F.broadcast(cmap), "__cat", "left")

    dims = ["weight_g", "length_cm", "height_cm", "width_cm"]
    any_bad = F.lit(False)
    for k in src:
        any_bad = any_bad | bad_cast(F.col(f"__raw_{k}"), F.col(f"__{k}"))
    missing_dims = F.lit(False)
    for k in dims:
        missing_dims = missing_dims | F.col(f"__{k}").isNull() | (F.col(f"__{k}") <= 0)
    g = g.withColumn("dq_flags", flags(
        (any_bad, "R-ALL-03"),
        (missing_dims, "R-PRD-01"),
        (F.col("__cat").isNull(), "R-PRD-02"),
        (F.col("__name_length").isNull() | (F.col("__name_length") <= 0), "R-PRD-04"),
        (F.col("__description_length").isNull() | (F.col("__description_length") <= 0), "R-PRD-05"),
        (F.col("__photos_qty").isNull() | (F.col("__photos_qty") <= 0), "R-PRD-06"),
        ((F.col("__weight_g") > 50000) | (F.col("__length_cm") > 200) | (F.col("__height_cm") > 200)
         | (F.col("__width_cm") > 200), "R-PRD-09"),
        (F.col("__cat").isNotNull() & F.col("__mapped").isNull(), "R-PRD-10")))
    # PR-08: nguồn -> trung vị cùng danh mục -> trung vị chung (giá trị <= 0 coi như thiếu)
    for k in dims:
        v = F.when(F.col(f"__{k}") > 0, F.col(f"__{k}"))
        g = g.withColumn(f"__{k}_v", v)
        med_cat = F.percentile_approx(F.col(f"__{k}_v"), 0.5, 10000).over(Window.partitionBy("__cat"))
        med_all = F.percentile_approx(F.col(f"__{k}_v"), 0.5, 10000).over(Window.partitionBy())
        g = g.withColumn(f"__{k}", F.coalesce(F.col(f"__{k}_v"), med_cat, med_all).cast("int"))
    out = g.select(
        key(F.col("__pid")).alias("product_key"), *src_cols(), F.col("__pid").alias("source_product_id"),
        F.lit(None).cast("string").alias("title"), F.lit(None).cast("string").alias("brand"),
        F.lit(None).cast("string").alias("main_image_url"),
        F.col("__cat").alias("source_category"),
        F.coalesce("__l1", F.lit("unknown")).alias("category_l1"),
        F.coalesce("__l2", F.lit("unknown")).alias("category_l2"),
        *[F.col(f"__{k}").alias(k) for k in src],
        F.lit(False).alias("is_synthetic"), "dq_flags", *tech_cols())
    finish("ecom__products", "olist__products", lot, n_lot, out, bad, ["product_key"])


# ------------------------------------------------------------------ bước 3: giao dịch
def ref_keys(name, col, alias):
    return (spark.table(t(name)).where(F.col("source_system") == SRC)
            .select(F.col(col).alias(alias)).distinct().withColumn(f"{alias}_ok", F.lit(True)))


def transactions():
    """orders + order_items + order_payments -> ecom__orders, ecom__order_items, ecom__payments (01 §5.2, §5.3).
    Ba bảng làm cùng một bước vì đơn cần tổng từ dòng hàng (giá trị, số món) và thanh toán (payment_method, PR-10),
    còn dòng hàng/thanh toán cần biết đơn có tồn tại (R-ITM-05, R-PAY-04)."""
    # ---- đơn hàng: R-ALL-01, R-ALL-02, R-ORD-01 (P1); R-ORD-02, 04, 05, 06, R-ALL-03, R-ALL-08, R-ALL-09 (P3); PR-01, PR-03
    bo, lot_o = latest_lot("olist__orders")
    o = (bo.withColumn("__oid", s(raw(bo, "order_id")))
           .withColumn("__cid", s(raw(bo, "customer_id")))
           .withColumn("source_status", F.lower(s(raw(bo, "order_status"))))
           .withColumn("__purchase_raw", s(raw(bo, "order_purchase_timestamp")))
           .withColumn("purchase_ts", ts_utc(F.col("__purchase_raw")))
           .withColumn("purchase_date_local", F.to_date(F.to_timestamp(F.col("__purchase_raw"))))
           .withColumn("__upd_raw", s(raw(bo, "updated_at"))).withColumn("updated_at", ts_with_offset(F.col("__upd_raw"))))
    for c, src_c in {"paid_ts": "order_approved_at", "shipped_ts": "order_delivered_carrier_date",
                     "delivered_ts": "order_delivered_customer_date", "__est": "order_estimated_delivery_date"}.items():
        o = o.withColumn(f"{c}_raw", s(raw(bo, src_c))).withColumn(c, ts_utc(F.col(f"{c}_raw")))
    o, rej_o = reject(o, "olist__orders", F.col("__oid"), [
        (F.col("__oid").isNull(), "R-ALL-01"),
        (bad_cast(F.col("__purchase_raw"), F.col("purchase_ts")) | bad_cast(F.col("__upd_raw"), F.col("updated_at")),
         "R-ALL-02"),
        (F.col("__purchase_raw").isNull(), "R-ORD-01")], "thiếu mã đơn, thời điểm đặt hoặc mốc bắt buộc sai kiểu",
        bo.columns)
    n_lot_o = o.select("__oid").distinct().count() + rej_o.count()
    o = dedupe(o, ["__oid"], [F.col("updated_at").desc_nulls_last(),
                              map_expr(RANK_PR03, F.col("source_status")).asc_nulls_last(),
                              F.col("_ingest_ts").desc(), F.col("_batch_id").desc()])
    o = o.cache()
    order_ok = o.select("__oid", "purchase_date_local").withColumn("__oid_ok", F.lit(True))
    fx = fx_by_date(order_ok, "purchase_date_local")
    fx = fx.cache() if fx is not None else None

    # ---- dòng hàng: R-ALL-01, R-ALL-02, R-ITM-01, R-ITM-02 (P1); R-ITM-03 (P2), R-ITM-04, R-ITM-05 (P3); PR-01
    bi, lot_i = latest_lot("olist__order_items")
    i = (bi.withColumn("__oid", s(raw(bi, "order_id")))
           .withColumn("__line_raw", s(raw(bi, "order_item_id"))).withColumn("line_no", to_int(F.col("__line_raw")))
           .withColumn("__pid", s(raw(bi, "product_id"))).withColumn("__sid", s(raw(bi, "seller_id")))
           .withColumn("__price", s(raw(bi, "price")).cast("decimal(14,2)"))
           .withColumn("__freight_raw", s(raw(bi, "freight_value")))
           .withColumn("__freight", F.col("__freight_raw").cast("decimal(14,2)"))
           .withColumn("__ship_raw", s(raw(bi, "shipping_limit_date"))).withColumn("shipping_limit_ts", ts_utc(F.col("__ship_raw")))
           .withColumn("__upd_raw", s(raw(bi, "updated_at"))).withColumn("updated_at", ts_with_offset(F.col("__upd_raw"))))
    i, rej_i = reject(i, "olist__order_items", F.concat_ws(":", "__oid", "__line_raw"), [
        (F.col("__oid").isNull() | F.col("line_no").isNull(), "R-ALL-01"),
        (bad_cast(F.col("__freight_raw"), F.col("__freight")) | bad_cast(F.col("__upd_raw"), F.col("updated_at")),
         "R-ALL-02"),
        (F.col("__price").isNull() | (F.col("__price") < 0), "R-ITM-01"),
        (F.col("__freight") < 0, "R-ITM-02")], "khoá rỗng hoặc giá / phí vận chuyển không hợp lệ", bi.columns)
    n_lot_i = i.select("__oid", "line_no").distinct().count() + rej_i.count()
    i = dedupe(i, ["__oid", "line_no"], [F.col("updated_at").desc_nulls_last()] + PR01)
    i = (i.withColumn("product_key", key(F.col("__pid"))).withColumn("seller_key", key(F.col("__sid")))
          .join(order_ok, "__oid", "left")
          .join(F.broadcast(ref_keys("ecom__products", "product_key", "product_key")), "product_key", "left")
          .join(F.broadcast(ref_keys("ecom__sellers", "seller_key", "seller_key")), "seller_key", "left"))
    i = with_fx(i, fx, "purchase_date_local")
    freight = F.coalesce(F.col("__freight"), F.lit(0).cast("decimal(14,2)"))
    items = i.select(
        key(F.col("__oid")).alias("order_key"), "line_no", *src_cols(), F.col("__oid").alias("source_order_id"),
        "product_key", "seller_key",
        F.lit(1).alias("quantity"),                                   # Olist: 1 dòng = 1 đơn vị
        F.col("__price").alias("unit_price_local"), F.col("__price").alias("line_value_local"),
        freight.alias("freight_value_local"), F.lit(CUR).alias("currency"), "fx_rate_to_usd",
        usd(F.col("__price")).alias("unit_price_usd"), usd(F.col("__price")).alias("line_value_usd"),
        usd(freight).alias("freight_value_usd"),
        "shipping_limit_ts", "updated_at", F.lit(False).alias("is_synthetic"),
        flags((F.col("__freight_raw").isNull(), "R-ITM-03"), (F.col("__price") == 0, "R-ITM-04"),
              (F.col("__oid_ok").isNull() | F.col("product_key_ok").isNull() | F.col("seller_key_ok").isNull(),
               "R-ITM-05"),
              (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
        *tech_cols())

    # ---- thanh toán: R-ALL-01, R-ALL-02, R-PAY-03 (P1); R-PAY-01, R-PAY-02, R-PAY-04, R-ALL-08 (P3); PR-01
    bp, lot_p = latest_lot("olist__order_payments")
    p = (bp.withColumn("__oid", s(raw(bp, "order_id")))
           .withColumn("__seq_raw", s(raw(bp, "payment_sequential"))).withColumn("payment_seq", to_int(F.col("__seq_raw")))
           .withColumn("source_payment_type", F.lower(s(raw(bp, "payment_type"))))
           .withColumn("__inst_raw", s(raw(bp, "payment_installments"))).withColumn("__inst", to_int(F.col("__inst_raw")))
           .withColumn("__val", s(raw(bp, "payment_value")).cast("decimal(14,2)"))
           .withColumn("__upd_raw", s(raw(bp, "updated_at"))).withColumn("updated_at", ts_with_offset(F.col("__upd_raw"))))
    p, rej_p = reject(p, "olist__order_payments", F.concat_ws(":", "__oid", "__seq_raw"), [
        (F.col("__oid").isNull() | F.col("payment_seq").isNull(), "R-ALL-01"),
        (bad_cast(F.col("__inst_raw"), F.col("__inst")) | bad_cast(F.col("__upd_raw"), F.col("updated_at")), "R-ALL-02"),
        (F.col("__val").isNull() | (F.col("__val") < 0), "R-PAY-03")], "khoá rỗng hoặc số tiền không hợp lệ", bp.columns)
    n_lot_p = p.select("__oid", "payment_seq").distinct().count() + rej_p.count()
    p = dedupe(p, ["__oid", "payment_seq"], [F.col("updated_at").desc_nulls_last()] + PR01)
    p = with_fx(p.join(order_ok, "__oid", "left"), fx, "purchase_date_local")
    method = F.coalesce(map_expr(PAYMENT_MAP, F.col("source_payment_type")), F.lit("unknown"))
    imputed = F.coalesce(F.col("__inst") == 0, F.lit(False))
    payments = p.select(
        key(F.col("__oid")).alias("order_key"), "payment_seq", *src_cols(), F.col("__oid").alias("source_order_id"),
        method.alias("payment_method"), "source_payment_type",
        F.when(imputed, F.lit(1)).otherwise(F.col("__inst")).alias("installments"),
        F.lit(CUR).alias("currency"), F.col("__val").alias("payment_value_local"), "fx_rate_to_usd",
        usd(F.col("__val")).alias("payment_value_usd"),
        "updated_at", F.lit(False).alias("is_synthetic"),
        flags((method == "unknown", "R-PAY-01"), (imputed, "R-PAY-02"), (F.col("__oid_ok").isNull(), "R-PAY-04"),
              (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
        *tech_cols())

    # ---- tổng hợp vào đơn
    items = items.cache()
    payments = payments.cache()
    agg = items.groupBy(F.col("source_order_id").alias("__oid")).agg(
        F.sum("line_value_local").cast("decimal(14,2)").alias("items_value_local"),
        F.sum("freight_value_local").cast("decimal(14,2)").alias("freight_value_local"),
        F.count("*").cast("int").alias("n_lines"), F.sum("quantity").cast("int").alias("n_units"),
        F.countDistinct("product_key").cast("int").alias("n_products"),
        F.countDistinct("seller_key").cast("int").alias("n_sellers"))
    # PR-10: hình thức thanh toán chính = payment_value lớn nhất -> thứ tự nhỏ nhất
    main_pay = dedupe(payments, ["source_order_id"], [F.col("payment_value_local").desc_nulls_last(),
                                                       F.col("payment_seq").asc()]) \
        .select(F.col("source_order_id").alias("__oid"), F.col("payment_method").alias("__method"))
    cust = (spark.table(t("ecom__customers")).where(F.col("source_system") == SRC)
            .select("customer_key", F.explode("source_customer_ids").alias("__cid")))

    zero = F.lit(0).cast("decimal(14,2)")
    est_date = F.to_date(F.from_utc_timestamp("__est", TZ))
    r04 = (F.col("source_status") == "delivered") & (F.col("delivered_ts").isNull() | F.col("paid_ts").isNull())
    r05 = F.coalesce((F.col("paid_ts") < F.col("purchase_ts")) | (F.col("delivered_ts") < F.col("purchase_ts"))
                     | (F.col("shipped_ts") < F.col("paid_ts")), F.lit(False))
    optional_bad = (bad_cast(F.col("paid_ts_raw"), F.col("paid_ts")) | bad_cast(F.col("shipped_ts_raw"), F.col("shipped_ts"))
                    | bad_cast(F.col("delivered_ts_raw"), F.col("delivered_ts")) | bad_cast(F.col("__est_raw"), F.col("__est")))
    g = (o.join(agg, "__oid", "left").join(main_pay, "__oid", "left").join(cust, "__cid", "left")
          .withColumn("status", map_expr(STATUS_MAP, F.col("source_status"))))
    g = with_fx(g, fx, "purchase_date_local")
    items_v = F.coalesce("items_value_local", zero)
    freight_v = F.coalesce("freight_value_local", zero)
    order_v = (items_v + freight_v).cast("decimal(14,2)")
    delay = F.when(~r05, F.datediff(F.to_date(F.from_utc_timestamp("delivered_ts", TZ)), est_date))
    orders = g.select(
        key(F.col("__oid")).alias("order_key"), *src_cols(), F.col("__oid").alias("source_order_id"),
        "customer_key", F.col("__cid").alias("source_customer_id"),
        "status", "source_status",
        "purchase_ts", "paid_ts", "shipped_ts", "delivered_ts", F.lit(None).cast("timestamp").alias("canceled_ts"),
        est_date.alias("estimated_delivery_date"), "purchase_date_local",
        F.lit(CUR).alias("currency"),
        items_v.alias("items_value_local"), freight_v.alias("freight_value_local"), zero.alias("discount_local"),
        order_v.alias("order_value_local"),
        "fx_rate_to_usd",
        usd(items_v).alias("items_value_usd"), usd(freight_v).alias("freight_value_usd"),
        usd(zero).alias("discount_usd"), usd(order_v).alias("order_value_usd"),
        F.coalesce("__method", F.lit("unknown")).alias("payment_method"),
        F.coalesce("n_lines", F.lit(0)).alias("n_lines"), F.coalesce("n_units", F.lit(0)).alias("n_units"),
        F.coalesce("n_products", F.lit(0)).alias("n_products"), F.coalesce("n_sellers", F.lit(0)).alias("n_sellers"),
        F.when(~r05, (F.unix_timestamp("delivered_ts") - F.unix_timestamp("purchase_ts")) / 86400.0).alias("delivery_days"),
        delay.alias("delay_days"), (delay > 0).alias("is_late"),
        (F.col("status").isNotNull() & ~F.col("status").isin("canceled", "returned")).alias("is_valid_sale"),
        F.coalesce(r04 | r05, F.lit(False)).alias("has_timestamp_issue"),
        F.lit(False).alias("is_synthetic"), "updated_at",
        flags((optional_bad, "R-ALL-03"), (F.col("status").isNull(), "R-ORD-02"),
              (r04, "R-ORD-04"), (r05, "R-ORD-05"), (F.col("customer_key").isNull(), "R-ORD-06"),
              (F.col("fx_rate_to_usd").isNull(), "R-ALL-08"),
              (F.col("purchase_ts") > F.to_timestamp("_ingest_ts"), "R-ALL-09")).alias("dq_flags"),
        *tech_cols())

    finish("ecom__orders", "olist__orders", lot_o, n_lot_o, orders, rej_o, ["order_key"], guard=True)
    finish("ecom__order_items", "olist__order_items", lot_i, n_lot_i, items, rej_i, ["order_key", "line_no"], guard=True)
    finish("ecom__payments", "olist__order_payments", lot_p, n_lot_p, payments, rej_p, ["order_key", "payment_seq"],
           guard=True)
    o.unpersist()
    items.unpersist()
    payments.unpersist()


# ------------------------------------------------------------------ bước 4: review
def reviews():
    """order_reviews -> ecom__reviews (03 §3.1, bảng review chung mọi nguồn). R-ALL-01, R-ALL-02, R-REV-01 (điểm
    ngoài 1–5, P1); R-REV-02 (cả tiêu đề và nội dung rỗng), R-REV-03 (nội dung < 3 từ), R-REV-05 (đơn không có trong
    ecom__orders), R-ALL-03 (P3); PR-01, PR-02. Cảm xúc, khía cạnh do luồng text (M1) điền sau -> NULL ở đây.
    Olist có review_id dùng cho nhiều đơn -> review_key = olist:<review_id>:<order_id>."""
    b, lot = latest_lot("olist__order_reviews")
    d = (b.withColumn("__rid", s(raw(b, "review_id"))).withColumn("__oid", s(raw(b, "order_id")))
          .withColumn("__score_raw", s(raw(b, "review_score"))).withColumn("rating", to_int(F.col("__score_raw")))
          .withColumn("title", s(F.regexp_replace(raw(b, "review_comment_title"), r"\s+", " ")))
          .withColumn("body", s(F.regexp_replace(raw(b, "review_comment_message"), r"\s+", " ")))
          .withColumn("__c_raw", s(raw(b, "review_creation_date"))).withColumn("created_ts", ts_utc(F.col("__c_raw")))
          .withColumn("__a_raw", s(raw(b, "review_answer_timestamp"))).withColumn("answered_ts", ts_utc(F.col("__a_raw")))
          .withColumn("__upd_raw", s(raw(b, "updated_at"))).withColumn("updated_at", ts_with_offset(F.col("__upd_raw"))))
    good, bad = reject(d, "olist__order_reviews", F.concat_ws(":", "__rid", "__oid"), [
        (F.col("__rid").isNull() | F.col("__oid").isNull(), "R-ALL-01"),
        (bad_cast(F.col("__upd_raw"), F.col("updated_at")), "R-ALL-02"),
        (F.col("rating").isNull() | ~F.col("rating").between(1, 5), "R-REV-01")],
        "khoá rỗng hoặc điểm review không hợp lệ", b.columns)
    n_lot = good.select("__rid", "__oid").distinct().count() + bad.count()
    good = dedupe(good, ["__rid", "__oid"], [F.col("updated_at").desc_nulls_last()] + PR01)
    orders = (spark.table(t("ecom__orders")).where(F.col("source_system") == SRC)
              .select(F.col("source_order_id").alias("__oid"), "customer_key", F.lit(True).alias("__oid_ok")))
    g = good.join(orders, "__oid", "left")
    out = g.select(
        F.concat(F.lit(f"{SRC}:"), "__rid", F.lit(":"), "__oid").alias("review_key"), *src_cols(),
        F.col("__rid").alias("source_review_id"), key(F.col("__oid")).alias("order_key"),
        F.lit(None).cast("string").alias("product_key"), "customer_key",
        "rating", "title", "body", F.lit("pt").alias("language"),
        "created_ts", F.to_date(F.to_timestamp(F.col("__c_raw"))).alias("created_date_local"), "answered_ts",
        F.lit(None).cast("int").alias("helpful_votes"), F.lit(True).alias("is_verified_purchase"),
        F.lit(None).cast("string").alias("sentiment_label"), F.lit(None).cast("double").alias("sentiment_score"),
        F.lit(None).cast("string").alias("sentiment_model"), F.lit(None).cast("array<string>").alias("aspects"),
        F.lit(None).cast("boolean").alias("is_rating_text_mismatch"),
        F.lit(False).alias("is_synthetic"), "updated_at",
        flags((F.col("title").isNull() & F.col("body").isNull(), "R-REV-02"),
              (F.col("body").isNotNull() & (F.size(F.split(F.col("body"), " ")) < 3), "R-REV-03"),
              (F.col("__oid_ok").isNull(), "R-REV-05"),
              (bad_cast(F.col("__c_raw"), F.col("created_ts")) | bad_cast(F.col("__a_raw"), F.col("answered_ts")),
               "R-ALL-03")).alias("dq_flags"),
        *tech_cols())
    finish("ecom__reviews", "olist__order_reviews", lot, n_lot, out, bad, ["review_key"], guard=True)


# ------------------------------------------------------------------ chạy
STEPS = {"1": [geolocation, category_map], "2": [customers, sellers, products], "3": [transactions], "4": [reviews]}
TABLES = {"1": ["ecom__geolocation", "ecom__category_map"], "2": ["ecom__customers", "ecom__sellers", "ecom__products"],
          "3": ["ecom__orders", "ecom__order_items", "ecom__payments"], "4": ["ecom__reviews"]}

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.{SCHEMA}")
run = ["1", "2", "3", "4"] if args.step == "all" else [args.step]
for st in run:
    for fn in STEPS[st]:
        fn()

print(f"=== silver Olist -> {CAT}.{SCHEMA} (bước {args.step})")
for line in SUMMARY:
    print(line)
for st in run:
    for name in TABLES[st]:
        print(f"     {name:20} dq_flags: {flag_counts(name)}")
if "3" in run:
    spark.table(t("ecom__orders")).where(F.col("source_system") == SRC).groupBy("status").count().orderBy("status").show()
if any(line.startswith("LỆCH") for line in SUMMARY):
    raise SystemExit("Đối soát lệch: bronze != silver + cách ly")
spark.stop()
