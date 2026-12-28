"""bronze.uci_retail__invoices (UK, 1 dòng = 1 dòng hoá đơn) -> silver chung (data_design/01 §2, 04 §3):
ecom__customers, ecom__products, ecom__category_map, ecom__orders, ecom__order_items, ecom__returns.

- 1 Invoice thường (không phải C…) = 1 đơn, order_key = uci_retail:<Invoice>, trạng thái chung delivered
  (returned nếu hoá đơn huỷ khớp toàn bộ số lượng). Mỗi StockCode sản phẩm trong hoá đơn = 1 dòng hàng.
- R-UCI-01: hoá đơn C… -> ecom__returns, ghép hoá đơn gốc theo PR-16; không ghép được -> R-UCI-06.
- R-UCI-02: StockCode không phải sản phẩm (POST, DOT, M, BANK CHARGES…): POST/DOT -> freight_value, còn lại bỏ khỏi
  doanh thu (đếm, cờ trên đơn).
- R-UCI-03 khách trống -> uci_retail:guest-<Invoice>, is_guest. R-UCI-04 Price < 0 -> cách ly. R-UCI-05 Price/Quantity = 0,
  R-UCI-07 Country không ra mã ISO, R-UCI-08 Quantity âm ở hoá đơn thường -> cờ. PR-02 trùng hoàn toàn: giữ 1.
- Sản phẩm: tên = mô tả phổ biến nhất (PR-15); danh mục chung bằng luật từ khoá (mapping_method = keyword).
- Giờ UCI là giờ London không múi giờ -> UTC; tiền GBP -> USD theo ecom__fx_rates.
Đọc toàn bộ bảng (mỗi file lấy lô mới nhất) mỗi lần chạy: nguồn lịch sử, ~1 triệu dòng.
"""
import argparse

from ecom_chung import (F, Window, bao, bat_dau, dedupe, doc_silver, finish, flags, ket_thuc, latest_per_file, raw,
                        reject, s, tech_cols, ts_local, usd, with_fx, write_merge)

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
args = ap.parse_args()
bat_dau("ecom_silver__uci", args.target_schema)

SRC, MARKET, CUR, TB = "uci_retail", "UK", "GBP", "uci_retail__invoices"
FREIGHT = ["POST", "DOT", "C2"]
# Country của UCI -> ISO-3166 alpha-2 (R-UCI-07: không có trong bảng -> NULL + cờ)
ISO = {
    "United Kingdom": "GB", "France": "FR", "USA": "US", "Belgium": "BE", "Australia": "AU", "EIRE": "IE",
    "Germany": "DE", "Portugal": "PT", "Japan": "JP", "Denmark": "DK", "Nigeria": "NG", "Netherlands": "NL",
    "Poland": "PL", "Spain": "ES", "Channel Islands": "JE", "Italy": "IT", "Cyprus": "CY", "Greece": "GR",
    "Norway": "NO", "Austria": "AT", "Sweden": "SE", "United Arab Emirates": "AE", "Finland": "FI",
    "Switzerland": "CH", "Malta": "MT", "Bahrain": "BH", "RSA": "ZA", "Bermuda": "BM", "Hong Kong": "HK",
    "Singapore": "SG", "Thailand": "TH", "Israel": "IL", "Lithuania": "LT", "Lebanon": "LB", "Korea": "KR",
    "Brazil": "BR", "Canada": "CA", "Iceland": "IS", "Saudi Arabia": "SA", "Czech Republic": "CZ",
    "Sweden ": "SE", "Malta ": "MT", "Israel ": "IL", "Japan ": "JP"}
# Luật từ khoá trên tên sản phẩm (00 §6). Thứ tự = ưu tiên; khớp nguyên từ.
KEYWORDS = [
    ("home_furniture", "lighting", ["T-LIGHT", "LIGHT", "LANTERN", "CANDLE", "LAMP", "LIGHTS", "CANDLES"]),
    ("home_kitchen", "kitchen_dining", ["MUG", "MUGS", "CUP", "CUPS", "TEACUP", "PLATE", "PLATES", "BOWL", "BOWLS",
                                        "TEAPOT", "TEA", "CAKE", "CAKESTAND", "BAKING", "KITCHEN", "JAR", "TIN", "TINS",
                                        "LUNCH", "BOTTLE", "SPOON", "SPOONS", "TRAY", "NAPKINS", "APRON", "COASTER",
                                        "COASTERS", "JUG", "CUTLERY", "GLASS", "CASES", "STRAWS", "CHOPSTICKS"]),
    ("gifts_party_art", "party_gift_wrap", ["CARD", "CARDS", "WRAP", "PARTY", "CHRISTMAS", "BUNTING", "BALLOON",
                                             "BALLOONS", "GIFT", "RIBBON", "RIBBONS", "STICKER", "STICKERS", "EASTER",
                                             "VALENTINE", "TISSUE", "CONFETTI", "BANNER", "GARLAND", "XMAS"]),
    ("fashion", "bags_accessories", ["BAG", "BAGS", "PURSE", "NECKLACE", "EARRINGS", "BRACELET", "RING", "HAIR",
                                     "SCARF", "UMBRELLA", "JEWELLERY", "CHARM", "HANDBAG", "SHOPPER", "TOTE"]),
    ("toys_baby", "toys_games", ["TOY", "TOYS", "DOLL", "DOLLY", "GAME", "GAMES", "PUZZLE", "JIGSAW", "CHILDRENS",
                                 "CHILDS", "BABY", "SPACEBOY", "SKITTLES", "DOMINOES", "PLAYHOUSE", "CIRCUS"]),
    ("office_stationery", "stationery", ["PEN", "PENS", "PENCIL", "PENCILS", "NOTEBOOK", "ERASER", "RULER",
                                          "STATIONERY", "CALENDAR", "DIARY", "ENVELOPE", "ENVELOPES", "JOURNAL"]),
    ("tools_construction", "garden", ["GARDEN", "PLANT", "PLANTER", "WATERING", "POT", "BIRD", "BIRDHOUSE", "SEED"]),
    ("home_furniture", "home_decor", ["FRAME", "CUSHION", "CLOCK", "MIRROR", "DOORMAT", "SIGN", "WALL", "DECORATION",
                                      "ORNAMENT", "HOOK", "HOOKS", "DRAWER", "CABINET", "SHELF", "HEART", "HANGING",
                                      "BOX", "BOXES", "BASKET", "STORAGE", "DOORSTOP", "VASE", "WREATH", "COVER",
                                      "THROW", "QUILT", "BLANKET", "TOWEL", "HOT WATER BOTTLE"]),
    ("beauty_health", "bath_body", ["SOAP", "BATH", "LIP", "MAKE", "TOILETRY", "PLASTERS"]),
    # Bổ sung 24/12/2026 từ danh từ hay gặp trong 1.441 sản phẩm còn 'unknown' (M3 lệch miền, không dùng được).
    # Đặt sau nhóm cũ: chỉ gán thêm sản phẩm đang 'unknown', không đổi sản phẩm đã gán.
    ("home_furniture", "lighting", ["LAMPSHADE", "NIGHTLIGHT", "CHANDELIER"]),
    ("home_kitchen", "kitchen_dining", ["PAN", "FRYING", "DOILIES", "DOILY", "NAPKIN", "PANTRY", "CUTTER", "CUTTERS", "CONTAINER",
                                        "PICNIC", "TEATOWEL", "TEATOWELS", "COLANDER", "SAUCER", "SAUCERS",
                                        "EGGCUP", "TOASTRACK", "BREADBIN", "SNACK", "BEAKER", "TUMBLER", "FRUITBOWL"]),
    ("gifts_party_art", "party_gift_wrap", ["FELTCRAFT", "ALBUM", "BADGE", "BADGES", "TINSEL", "FLAG", "CRACKER",
                                             "CRACKERS", "PHOTO", "SCRAPBOOK", "DOILIES", "CHAIN", "BOOK",
                                             "COLOURING", "PAINT", "PAINTING", "KIT", "CRAFT"]),
    ("fashion", "bags_accessories", ["BROOCH", "NECKL", "JEWEL", "DIAMANTE", "WASHBAG", "LUGGAGE", "WARMER", "FAN",
                                     "GLOVES", "SLIPPERS", "HAT", "SOCKS", "BEADS", "BANGLE", "KEYRING",
                                     "WALLET", "SPECTACLE", "COMPACT", "HAIRCLIP", "HAIRCLIPS", "PONCHO"]),
    ("office_stationery", "stationery", ["TAPE", "NOTEPAD", "STAMP", "STAMPS", "MEMO", "FOLDER",
                                          "CHALK", "BLACKBOARD", "LETTERS", "ALPHABET", "CRAYONS"]),
    ("tools_construction", "garden", ["PARASOL", "HAMMOCK", "GARDENING", "MARKER", "WINDMILL", "TRUG", "GNOME", "FEEDER", "BIRDTABLE"]),
    ("home_furniture", "home_decor", ["MAGNET", "MAGNETS", "STOOL", "TABLE", "CHAIR", "RACK", "CURTAIN", "MAT",
                                      "DOOR", "TILE", "TILES", "BIN", "INCENSE", "HOLDER", "CANVAS", "SHELL",
                                      "NUMBER", "ARTIFICIAL", "FLOWER", "FLOWERS", "DECORATIVE", "HANGER",
                                      "WARDROBE", "PLAQUE", "PICTURE", "PRINT", "SCREEN", "BEAD CURTAIN",
                                      "CHIME", "CHIMES", "BELL", "BELLS", "STAND", "PEG", "PEGS", "KNOB",
                                      "KNOBS", "TRINKET", "LAUNDRY", "BATHROOM", "PAPERWEIGHT", "POMANDER", "DIFFUSER", "OIL BURNER", "BUNNY", "HEN"]),
]


def word_hit(col, words):
    pat = r"(^|[^A-Z])(" + "|".join(w.replace("-", r"\-") for w in words) + r")([^A-Z]|$)"
    return F.upper(col).rlike(pat)


def danh_muc(col):
    l1 = l2 = None
    for a, b, ws in KEYWORDS:
        cond = word_hit(col, ws)
        l1 = F.when(cond, F.lit(a)) if l1 is None else l1.when(cond, F.lit(a))
        l2 = F.when(cond, F.lit(b)) if l2 is None else l2.when(cond, F.lit(b))
    return l1.otherwise(F.lit("unknown")), l2.otherwise(F.lit("unknown"))


def key(c):
    return F.concat(F.lit(f"{SRC}:"), c)


b = latest_per_file(TB)
n_bronze = b.count()
d = (b.withColumn("__inv", F.upper(s(raw(b, "invoice"))))
      .withColumn("__code", F.upper(s(raw(b, "stockcode"))))
      .withColumn("__desc", s(F.regexp_replace(raw(b, "description"), r"\s+", " ")))
      .withColumn("__q_raw", s(raw(b, "quantity"))).withColumn("__q", F.col("__q_raw").cast("double").cast("int"))
      .withColumn("__p_raw", s(raw(b, "price"))).withColumn("__p", F.col("__p_raw").cast("decimal(14,4)"))
      .withColumn("__t_raw", s(raw(b, "invoicedate"))).withColumn("__ts", ts_local(F.col("__t_raw"), MARKET))
      .withColumn("__cid", F.regexp_replace(s(raw(b, "customer_id")), r"\.0$", ""))
      .withColumn("__country_raw", s(raw(b, "country"))))
good, bad = reject(d, TB, SRC, MARKET, F.concat_ws(":", "__inv", "__code"), [
    (F.col("__inv").isNull() | F.col("__code").isNull(), "R-ALL-01"),
    (F.col("__t_raw").isNull() | F.col("__ts").isNull(), "R-ALL-02"),
    ((F.col("__q").isNull() | F.col("__p").isNull()), "R-ALL-02"),
    (F.col("__p") < 0, "R-UCI-04")], "thiếu hoá đơn/mã hàng, thời điểm hoặc số không đọc được, giá âm", b.columns)
cols = ["__inv", "__code", "__desc", "__q", "__p", "__t_raw", "__cid", "__country_raw"]
n_good = good.count()
good = dedupe(good, cols, [F.col("_ingest_ts").asc(), F.col("_batch_id").asc()])        # PR-02
good = good.withColumn("__date", F.to_date(F.to_timestamp("__t_raw"))).withColumn("currency", F.lit(CUR)).cache()
n_dup = n_good - good.count()

is_prod = F.col("__code").rlike(r"^[0-9]{5}[A-Z]{0,2}$")
is_cancel = F.col("__inv").startswith("C")
good = (good.withColumn("__prod", is_prod).withColumn("__cancel", is_cancel)
            .withColumn("__freight", ~is_prod & F.col("__code").isin(*FREIGHT))
            .withColumn("__cust", F.when(F.col("__cid").isNotNull(), key(F.col("__cid")))
                        .otherwise(key(F.concat(F.lit("guest-"), F.regexp_replace("__inv", "^C", "")))))
            .withColumn("__iso", F.coalesce(*[F.when(F.col("__country_raw") == k, F.lit(v)) for k, v in ISO.items()])))
good = with_fx(good.withColumnRenamed("__date", "purchase_date_local"), "purchase_date_local", "currency").cache()

# ------------------------------------------------------------------ sản phẩm (PR-15) + danh mục từ khoá
prod_rows = good.where("__prod")
desc_cnt = prod_rows.where("__desc IS NOT NULL").groupBy("__code", "__desc").agg(
    F.count("*").alias("__n"), F.max("__ts").alias("__last"))
w = Window.partitionBy("__code").orderBy(F.col("__n").desc(), F.col("__last").desc(), F.col("__desc"))
best = desc_cnt.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").select("__code", F.col("__desc").alias("title"))
pstats = prod_rows.groupBy("__code").agg(
    F.countDistinct("__desc").alias("n_descriptions"), F.min("__ts").alias("first_seen_ts"),
    F.max("_ingest_ts").alias("_ingest_ts"), F.max("_source").alias("_source"), F.max("_batch_id").alias("_batch_id"),
    F.percentile_approx(F.when(F.col("__p") > 0, F.col("__p")), 0.5).alias("__median_price"))
l1, l2 = danh_muc(F.col("title"))
# M3 (ecom_ml.py): sản phẩm luật từ khoá không gán được thì lấy nhãn mô hình đã đoán, nếu có
pred = doc_silver("ecom__product_category_pred")
products = pstats.join(best, "__code", "left").withColumn("category_l1", l1).withColumn("category_l2", l2) \
    .withColumn("mapping_method", F.lit("keyword"))
if pred is not None:
    pred = pred.select(F.regexp_replace("product_key", f"^{SRC}:", "").alias("__code"),
                       F.col("category_l1").alias("__m3"))
    products = (products.join(pred, "__code", "left")
                .withColumn("mapping_method", F.when((F.col("category_l1") == "unknown") & F.col("__m3").isNotNull(),
                                                     F.lit("model")).otherwise(F.col("mapping_method")))
                .withColumn("category_l1", F.when(F.col("mapping_method") == "model", F.col("__m3"))
                            .otherwise(F.col("category_l1"))))
products = (products
            .select(key(F.col("__code")).alias("product_key"), F.lit(SRC).alias("source_system"),
                    F.lit(MARKET).alias("market"), F.col("__code").alias("source_product_id"), "title",
                    F.lit(None).cast("string").alias("brand"), F.lit(None).cast("string").alias("main_image_url"),
                    F.lit(None).cast("string").alias("source_category"), "category_l1", "category_l2",
                    "mapping_method",
                    F.col("__median_price").cast("decimal(14,2)").alias("list_price_local"), "n_descriptions",
                    "first_seen_ts", F.lit(False).alias("is_synthetic"),
                    flags((F.col("n_descriptions") > 1, "PR-15"), (F.col("title").isNull(), "R-PRD-04"),
                          (F.col("category_l1") == "unknown", "R-META-03")).alias("dq_flags"),
                    *tech_cols()))
finish("ecom__products", TB, None, products, None, ["product_key"], xoa_khac=f"source_system = '{SRC}'",
       note=" sản phẩm")

cmap = (products.groupBy("category_l1", "category_l2").agg(F.count("*").alias("n_products"),
                                                             F.max("mapping_method").alias("mapping_method"))
        .select(F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"),
                F.concat_ws(">", "category_l1", "category_l2").alias("source_category"), "category_l1", "category_l2",
                "mapping_method",
                F.when(F.col("category_l1") == "unknown", 0.0).when(F.col("mapping_method") == "model", 0.45)
                 .otherwise(0.6).alias("mapping_confidence"),
                "n_products", F.array().cast("array<string>").alias("dq_flags"),
                F.lit(None).cast("timestamp").alias("_ingest_ts"), F.lit("rule:uci_keywords").alias("_source"),
                F.lit(None).cast("string").alias("_batch_id"), F.current_timestamp().alias("_silver_ts")))
write_merge(cmap, "ecom__category_map", ["source_system", "source_category"], xoa_khac=f"source_system = '{SRC}'")

# ------------------------------------------------------------------ dòng hàng (hoá đơn thường)
sale = good.where("NOT __cancel")
lines = (sale.where("__prod AND __q > 0").groupBy("__inv", "__code").agg(
    F.sum("__q").alias("quantity"), F.sum(F.col("__q") * F.col("__p")).cast("decimal(14,2)").alias("line_value_local"),
    F.min("__ts").alias("__ts"), F.first("purchase_date_local").alias("purchase_date_local"),
    F.first("fx_rate_to_usd").alias("fx_rate_to_usd"), F.count("*").alias("__n_rows"),
    F.max(F.when(F.col("__p") == 0, 1).otherwise(0)).alias("__zero"),
    F.max("_ingest_ts").alias("_ingest_ts"), F.max("_source").alias("_source"), F.max("_batch_id").alias("_batch_id")))
w_line = Window.partitionBy("__inv").orderBy("__code")
items = (lines.withColumn("line_no", F.row_number().over(w_line))
         .select(key(F.col("__inv")).alias("order_key"), "line_no", F.lit(SRC).alias("source_system"),
                 F.lit(MARKET).alias("market"), F.col("__inv").alias("source_order_id"),
                 key(F.col("__code")).alias("product_key"), F.lit(None).cast("string").alias("seller_key"),
                 F.col("quantity").cast("int").alias("quantity"),
                 (F.col("line_value_local") / F.col("quantity")).cast("decimal(14,2)").alias("unit_price_local"),
                 "line_value_local", F.lit(0).cast("decimal(14,2)").alias("freight_value_local"),
                 F.lit(CUR).alias("currency"), "fx_rate_to_usd",
                 usd(F.col("line_value_local") / F.col("quantity")).alias("unit_price_usd"),
                 usd(F.col("line_value_local")).alias("line_value_usd"),
                 F.lit(0).cast("decimal(14,2)").alias("freight_value_usd"),
                 F.lit(None).cast("timestamp").alias("shipping_limit_ts"), F.lit(None).cast("timestamp").alias("updated_at"),
                 F.lit(False).alias("is_synthetic"),
                 flags((F.col("__zero") == 1, "R-UCI-05"), (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
                 *tech_cols())).cache()

# ------------------------------------------------------------------ trả hàng (hoá đơn C…), PR-16
canc = (good.where("__cancel AND __prod").groupBy("__inv", "__code", "__cust").agg(
    (-F.sum("__q")).alias("__rq"), F.min("__ts").alias("returned_ts"),
    F.sum(-F.col("__q") * F.col("__p")).cast("decimal(14,2)").alias("return_value_local"),
    F.first("purchase_date_local").alias("return_date_local"), F.first("fx_rate_to_usd").alias("fx_rate_to_usd"),
    F.max("_ingest_ts").alias("_ingest_ts"), F.max("_source").alias("_source"), F.max("_batch_id").alias("_batch_id")))
orig = (lines.join(sale.select("__inv", "__cust").distinct(), "__inv")
        .select(F.col("__inv").alias("__oinv"), F.col("__code"), F.col("__cust"), F.col("__ts").alias("__ots"),
                F.col("quantity").alias("__oq")))
cand = canc.join(orig, ["__code", "__cust"], "left").where(
    F.col("__oinv").isNull() | ((F.col("__ots") <= F.col("returned_ts")) & (F.col("__oq") >= F.col("__rq"))))
w_pr16 = Window.partitionBy("__inv", "__code").orderBy(F.col("__ots").desc_nulls_last())
ret = cand.withColumn("__rn", F.row_number().over(w_pr16)).where("__rn = 1")
returns = (ret.select(
    F.concat(F.lit(f"{SRC}:"), "__inv", F.lit(":"), "__code").alias("return_key"), F.lit(SRC).alias("source_system"),
    F.lit(MARKET).alias("market"), F.col("__inv").alias("source_return_id"),
    F.when(F.col("__oinv").isNotNull(), key(F.col("__oinv"))).alias("order_key"),
    key(F.col("__code")).alias("product_key"), F.col("__cust").alias("customer_key"),
    F.col("__rq").cast("int").alias("quantity"), "returned_ts", "return_date_local",
    F.lit(None).cast("string").alias("reason_code"), F.lit("refunded").alias("status"),
    F.lit(CUR).alias("currency"), "return_value_local", "fx_rate_to_usd", usd(F.col("return_value_local")).alias("return_value_usd"),
    F.lit(False).alias("is_synthetic"),
    flags((F.col("__oinv").isNull(), "R-UCI-06"), (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
    *tech_cols())).cache()
finish("ecom__returns", TB, None, returns, None, ["return_key"], xoa_khac=f"source_system = '{SRC}'",
       note=" dòng trả")

# ------------------------------------------------------------------ đơn
ret_by_order = returns.where("order_key IS NOT NULL").groupBy("order_key").agg(
    F.sum("quantity").alias("__ret_q"), F.min("returned_ts").alias("__ret_ts"))
inv = sale.groupBy("__inv").agg(
    F.min("__ts").alias("purchase_ts"), F.first("purchase_date_local").alias("purchase_date_local"),
    F.first("fx_rate_to_usd").alias("fx_rate_to_usd"), F.first("__cust").alias("customer_key"),
    F.first("__cid").alias("source_customer_id"), F.first("__country_raw").alias("__country_raw"),
    F.first("__iso").alias("country"),
    F.sum(F.when(F.col("__freight"), F.col("__q") * F.col("__p")).otherwise(0)).cast("decimal(14,2)").alias("freight_value_local"),
    F.sum(F.when(~F.col("__prod") & ~F.col("__freight"), 1).otherwise(0)).alias("__n_fee"),
    F.sum(F.when(F.col("__prod") & (F.col("__q") < 0), 1).otherwise(0)).alias("__n_neg"),
    F.sum(F.when(F.col("__prod") & (F.col("__q") == 0), 1).otherwise(0)).alias("__n_zero_q"),
    F.max("_ingest_ts").alias("_ingest_ts"), F.max("_source").alias("_source"), F.max("_batch_id").alias("_batch_id"))
agg = items.groupBy(F.col("source_order_id").alias("__inv")).agg(
    F.sum("line_value_local").cast("decimal(14,2)").alias("items_value_local"), F.count("*").cast("int").alias("n_lines"),
    F.sum("quantity").cast("int").alias("n_units"), F.countDistinct("product_key").cast("int").alias("n_products"))
zero = F.lit(0).cast("decimal(14,2)")
g = (inv.join(agg, "__inv", "left").withColumn("order_key", key(F.col("__inv")))
        .join(ret_by_order, "order_key", "left"))
full_ret = F.coalesce(F.col("__ret_q") >= F.col("n_units"), F.lit(False))
items_v = F.coalesce("items_value_local", zero)
freight_v = F.coalesce("freight_value_local", zero)
order_v = (items_v + freight_v).cast("decimal(14,2)")
orders = g.select(
    "order_key", F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"), F.col("__inv").alias("source_order_id"),
    "customer_key", "source_customer_id",
    F.when(full_ret, "returned").otherwise("delivered").alias("status"), F.lit("invoice").alias("source_status"),
    "purchase_ts", F.lit(None).cast("timestamp").alias("paid_ts"), F.lit(None).cast("timestamp").alias("shipped_ts"),
    F.lit(None).cast("timestamp").alias("delivered_ts"), F.lit(None).cast("timestamp").alias("canceled_ts"),
    F.lit(None).cast("date").alias("estimated_delivery_date"), "purchase_date_local", F.lit(CUR).alias("currency"),
    items_v.alias("items_value_local"), freight_v.alias("freight_value_local"), zero.alias("discount_local"),
    order_v.alias("order_value_local"), "fx_rate_to_usd",
    usd(items_v).alias("items_value_usd"), usd(freight_v).alias("freight_value_usd"), usd(zero).alias("discount_usd"),
    usd(order_v).alias("order_value_usd"), F.lit("unknown").alias("payment_method"),
    F.coalesce("n_lines", F.lit(0)).alias("n_lines"), F.coalesce("n_units", F.lit(0)).alias("n_units"),
    F.coalesce("n_products", F.lit(0)).alias("n_products"), F.lit(0).alias("n_sellers"),
    F.lit(None).cast("double").alias("delivery_days"), F.lit(None).cast("int").alias("delay_days"),
    F.lit(None).cast("boolean").alias("is_late"),
    (~full_ret & (F.coalesce("n_lines", F.lit(0)) > 0)).alias("is_valid_sale"),
    F.lit(False).alias("has_timestamp_issue"), F.lit(False).alias("is_synthetic"),
    F.lit(None).cast("timestamp").alias("updated_at"),
    flags((F.col("source_customer_id").isNull(), "R-UCI-03"), (F.col("__n_fee") > 0, "R-UCI-02"),
          (F.col("__n_neg") > 0, "R-UCI-08"), (F.col("__n_zero_q") > 0, "R-UCI-05"),
          (F.col("__country_raw").isNotNull() & F.col("country").isNull(), "R-UCI-07"),
          (F.coalesce("n_lines", F.lit(0)) == 0, "R-UCI-09"),
          (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
    *tech_cols())
finish("ecom__orders", TB, None, orders, bad, ["order_key"], xoa_khac=f"source_system = '{SRC}'", note=" đơn")
finish("ecom__order_items", TB, None, items, None, ["order_key", "line_no"],
       xoa_khac=f"source_system = '{SRC}'", note=" dòng hàng")

# ------------------------------------------------------------------ khách
cus = good.groupBy("__cust").agg(
    F.first("__cid", ignorenulls=True).alias("source_customer_id"), F.min("__ts").alias("first_seen_ts"),
    F.max("__ts").alias("__last"), F.max("_ingest_ts").alias("_ingest_ts"), F.max("_source").alias("_source"),
    F.max("_batch_id").alias("_batch_id"))
w_c = Window.partitionBy("__cust").orderBy(F.col("__ts").desc())
last_country = (good.withColumn("__rn", F.row_number().over(w_c)).where("__rn = 1")
                .select("__cust", "__iso", "__country_raw"))             # PR-11: quốc gia ở hoá đơn mới nhất
customers = (cus.join(last_country, "__cust")
             .select(F.col("__cust").alias("customer_key"), F.lit(SRC).alias("source_system"),
                     F.lit(MARKET).alias("market"), "source_customer_id",
                     F.when(F.col("source_customer_id").isNotNull(), F.array("source_customer_id"))
                      .otherwise(F.array().cast("array<string>")).alias("source_customer_ids"),
                     F.lit(1).alias("n_source_ids"), F.col("__iso").alias("country"),
                     F.lit(None).cast("string").alias("region"), F.lit(None).cast("string").alias("city"),
                     F.lit(None).cast("string").alias("zip_code_prefix"), F.lit(None).cast("double").alias("lat"),
                     F.lit(None).cast("double").alias("lng"), "first_seen_ts",
                     F.col("source_customer_id").isNull().alias("is_guest"), F.lit(False).alias("is_synthetic"),
                     flags((F.col("source_customer_id").isNull(), "R-UCI-03"),
                           (F.col("__country_raw").isNotNull() & F.col("__iso").isNull(), "R-UCI-07")).alias("dq_flags"),
                     *tech_cols()))
finish("ecom__customers", TB, None, customers, None, ["customer_key"], xoa_khac=f"source_system = '{SRC}'",
       note=" khách")

# ------------------------------------------------------------------ đối soát dòng bronze
cnt = good.groupBy().agg(
    F.sum(F.when(~F.col("__cancel") & F.col("__prod") & (F.col("__q") > 0), 1).otherwise(0)).alias("ban"),
    F.sum(F.when(~F.col("__cancel") & F.col("__prod") & (F.col("__q") <= 0), 1).otherwise(0)).alias("am"),
    F.sum(F.when(~F.col("__cancel") & ~F.col("__prod"), 1).otherwise(0)).alias("phi"),
    F.sum(F.when(F.col("__cancel") & F.col("__prod"), 1).otherwise(0)).alias("tra"),
    F.sum(F.when(F.col("__cancel") & ~F.col("__prod"), 1).otherwise(0)).alias("phi_huy")).first()
n_bad = bad.count()
tong = sum(cnt[k] or 0 for k in ("ban", "am", "phi", "tra", "phi_huy")) + n_dup + n_bad
bao(f"{'OK' if tong == n_bronze else 'LỆCH':4} dòng bronze {n_bronze} = dòng bán {cnt['ban']} + qty<=0 {cnt['am']} "
    f"+ phí {cnt['phi']} + trả {cnt['tra']} + phí huỷ {cnt['phi_huy']} + trùng PR-02 {n_dup} + cách ly {n_bad}")
r = returns.agg(F.count("*").alias("n"), F.count("order_key").alias("ok")).first()
bao(f"     trả hàng: {r['n']} dòng, ghép được hoá đơn gốc {r['ok']} (PR-16), không ghép được {r['n'] - r['ok']} (R-UCI-06)")
ket_thuc("silver UCI (UK)", [("ecom__orders", f"source_system = '{SRC}'"), ("ecom__products", f"source_system = '{SRC}'")])
