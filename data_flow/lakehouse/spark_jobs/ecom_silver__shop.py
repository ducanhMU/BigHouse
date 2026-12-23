"""Nền tảng shop (VN, US) -> silver chung (data_design/01 §3, §5; 02 §6.4; 04 §3):

bronze.shop__customers/orders/order_lines/returns/reviews (NiFi INCREMENTAL theo updated_at: một khoá có nhiều bản)
  -> ecom__customers, ecom__orders, ecom__order_items, ecom__payments, ecom__returns, ecom__reviews, ecom__sellers
bronze.shop__order_status_events (Kafka) + mốc thời gian đơn Olist/UCI -> ecom__order_status_history

- Đọc tăng dần theo _ingest_ts (_checkpoint, đọc chồng 1 giờ); --lam-lai đọc lại toàn bộ. Trong lô: PR-01
  (updated_at mới nhất -> _ingest_ts -> _batch_id); ghi MERGE có chặn updated_at (bản cũ không đè bản mới).
- Sản phẩm shop = Amazon metadata (product_key amazon:<asin>, do ecom_silver__amazon ghi). Người bán = store của
  metadata (01 §5.3): seller_key shop:<market>:<store>.
- Tổng đơn tính lại từ ecom__order_items của silver (dòng hàng có thể đến ở lô khác đơn).
- Trạng thái: pending->placed, còn lại giữ tên. R-SHP-01 total lệch, R-SHP-02 line_total lệch, R-SHP-03 trạng thái
  lùi giữa các lần nạp: cờ. Hạn giao (shop không có): ngày gửi + 5 ngày, như luật giao chậm của generator.
- Thanh toán: 1 dòng / đơn đã trả tiền (paid_ts, hoặc COD đã giao).
"""
import argparse

from ecom_chung import (F, Window, bao, bat_dau, date_local, dedupe, doc_silver, finish, flags, ghi_moc, ket_thuc,
                        lo_moi, map_expr, noi_co, pr01, raw, reject, s, slug, tech_cols, ts_iso, usd, values,
                        with_fx, write_merge)

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
ap.add_argument("--lam-lai", action="store_true", help="bỏ qua mốc, đọc lại toàn bộ bronze")
args = ap.parse_args()
bat_dau("ecom_silver__shop", args.target_schema)

SRC, JOB = "shop", "ecom_silver__shop"
STATUS = {"pending": "placed", "paid": "paid", "shipped": "shipped", "delivered": "delivered", "canceled": "canceled",
          "returned": "returned"}
# Thứ tự vòng đời (R-SHP-03, R-OSE-01): canceled là trạng thái cuối, đổi từ canceled sang gì cũng là lùi
RANK = {"placed": 1, "paid": 2, "shipped": 3, "delivered": 4, "returned": 5, "canceled": 9}
HAN_GIAO_NGAY = 5
ZERO = F.lit(0).cast("decimal(14,2)")


def key(c):
    return F.concat(F.lit(f"{SRC}:"), c)


def market_of(c):
    """VN-2026-000123 / VN-C-000871 -> VN."""
    return F.regexp_extract(c, r"^(VN|US)-", 1)


def ver(df, name):
    """PR-01 trên lô: updated_at -> _ingest_ts -> _batch_id."""
    return dedupe(df, [name], [F.col("updated_at").desc_nulls_last()] + pr01())


def doc(name):
    b, moc = lo_moi(JOB, f"shop__{name}", lam_lai=args.lam_lai)
    if b is None:
        bao(f"     shop__{name}: không có lô mới")
    return b, moc


def silver_shop(name, *cols):
    df = doc_silver(name)
    if df is None:
        return None
    return df.where(F.col("source_system") == SRC).select(*cols)


def money(df, c):
    return s(raw(df, c)).cast("decimal(14,2)")


moc_moi = {}

# ------------------------------------------------------------------ khách
b, moc_moi["customers"] = doc("customers")
if b is not None:
    d = (b.withColumn("__cid", s(raw(b, "customer_id")))
          .withColumn("market", F.coalesce(s(raw(b, "market")), market_of(F.col("__cid"))))
          .withColumn("__su_raw", s(raw(b, "signup_ts"))).withColumn("first_seen_ts", ts_iso(F.col("__su_raw")))
          .withColumn("__upd_raw", s(raw(b, "updated_at"))).withColumn("updated_at", ts_iso(F.col("__upd_raw"))))
    good, bad = reject(d, "shop__customers", SRC, F.col("market"), F.col("__cid"), [
        (F.col("__cid").isNull(), "R-ALL-01"),
        (F.col("first_seen_ts").isNull() | F.col("updated_at").isNull(), "R-ALL-02")],
        "thiếu customer_id hoặc signup_ts/updated_at sai kiểu", raw_cols=b.columns)
    n_lot = good.select("__cid").distinct().count() + bad.count()
    good = ver(good, "__cid")
    prov = doc_silver("ref__vn_provinces")
    prov = (prov.select(F.lpad(F.col("province_code").cast("string"), 2, "0").alias("__prov"),
                        F.col("province_name_ascii").alias("__prov_name"))
            if prov is not None else values([("00", None)], ["__prov", "__prov_name"]))
    g = good.withColumn("__prov", s(raw(good, "province"))).join(F.broadcast(prov), "__prov", "left")
    region = F.when(F.col("market") == "VN", F.col("__prov_name")).otherwise(F.upper("__prov"))
    bad_region = F.when(F.col("market") == "VN", F.col("__prov_name").isNull()).otherwise(
        ~F.coalesce(F.col("__prov"), F.lit("")).rlike("^[A-Za-z]{2}$"))
    out = g.select(
        key(F.col("__cid")).alias("customer_key"), F.lit(SRC).alias("source_system"), "market",
        F.col("__cid").alias("source_customer_id"), F.array("__cid").alias("source_customer_ids"),
        F.lit(1).alias("n_source_ids"), F.col("market").alias("country"), region.alias("region"),
        s(raw(g, "city")).alias("city"), F.lit(None).cast("string").alias("zip_code_prefix"),
        F.lit(None).cast("double").alias("lat"), F.lit(None).cast("double").alias("lng"), "first_seen_ts",
        F.lit(False).alias("is_guest"), F.lit(True).alias("is_synthetic"), "updated_at",
        flags((bad_region, "R-ALL-06")).alias("dq_flags"), *tech_cols())
    finish("ecom__customers", "shop__customers", n_lot, out, bad, ["customer_key"], guard=True, thay_het=False)

# ------------------------------------------------------------------ đơn (đầu đơn trong lô)
bo, moc_moi["orders"] = doc("orders")
hdr = None
if bo is not None:
    o = (bo.withColumn("__oid", s(raw(bo, "order_id")))
           .withColumn("market", F.coalesce(s(raw(bo, "market")), market_of(F.col("__oid"))))
           .withColumn("source_status", F.lower(s(raw(bo, "status"))))
           .withColumn("__c_raw", s(raw(bo, "created_at"))).withColumn("purchase_ts", ts_iso(F.col("__c_raw")))
           .withColumn("__upd_raw", s(raw(bo, "updated_at"))).withColumn("updated_at", ts_iso(F.col("__upd_raw")))
           .withColumn("__total_raw", s(raw(bo, "total"))).withColumn("__total", F.col("__total_raw").cast("decimal(14,2)")))
    for c, src_c in {"paid_ts": "paid_at", "shipped_ts": "shipped_at", "delivered_ts": "delivered_at",
                     "canceled_ts": "canceled_at"}.items():
        o = o.withColumn(f"__{c}_raw", s(raw(bo, src_c))).withColumn(c, ts_iso(F.col(f"__{c}_raw")))
    o, rej_o = reject(o, "shop__orders", SRC, F.col("market"), F.col("__oid"), [
        (F.col("__oid").isNull(), "R-ALL-01"),
        (F.col("updated_at").isNull() | (F.col("__c_raw").isNotNull() & F.col("purchase_ts").isNull())
         | F.col("__total").isNull(), "R-ALL-02"),
        (F.col("__c_raw").isNull(), "R-ORD-01")], "thiếu mã đơn, created_at, hoặc total/updated_at sai kiểu",
        raw_cols=bo.columns)
    n_lot_o = o.select("__oid").distinct().count() + rej_o.count()
    o = o.withColumn("status", map_expr(STATUS, F.col("source_status")))
    rank = map_expr({k: v for k, v in RANK.items()}, F.col("status"))
    # R-SHP-03: hạng cao nhất đã thấy (các bản trong lô + bản đang ở silver) > hạng của bản giữ lại
    o = o.withColumn("__rank", rank).withColumn("__max_rank_lo", F.max(F.when(F.col("__rank") < 9, F.col("__rank")))
                                                 .over(Window.partitionBy("__oid")))
    o = ver(o, "__oid")
    cur = silver_shop("ecom__orders", F.col("source_order_id").alias("__oid"), F.col("status").alias("__old_status"))
    if cur is not None:
        o = o.join(cur, "__oid", "left")
    else:
        o = o.withColumn("__old_status", F.lit(None).cast("string"))
    old_rank = map_expr(RANK, F.col("__old_status"))
    max_seen = F.greatest(F.col("__max_rank_lo"), F.when(old_rank < 9, old_rank))
    r_shp03 = (F.col("__rank") < 9) & (F.col("__rank") < max_seen)
    subtotal, ship, disc = money(o, "subtotal"), F.coalesce(money(o, "shipping_fee"), ZERO), F.coalesce(money(o, "discount"), ZERO)
    r_shp01 = F.abs(F.col("__total") - (subtotal + ship - disc)) > 0.01
    r05 = F.coalesce((F.col("paid_ts") < F.col("purchase_ts")) | (F.col("shipped_ts") < F.col("purchase_ts"))
                     | (F.col("delivered_ts") < F.col("shipped_ts")), F.lit(False))
    r04 = (F.col("status") == "delivered") & (F.col("delivered_ts").isNull() | F.col("shipped_ts").isNull())
    opt_bad = F.lit(False)
    for c in ("paid_ts", "shipped_ts", "delivered_ts", "canceled_ts"):
        opt_bad = opt_bad | (F.col(f"__{c}_raw").isNotNull() & F.col(c).isNull())
    pm = F.lower(s(raw(o, "payment_method")))
    hdr = o.select(
        key(F.col("__oid")).alias("order_key"), F.lit(SRC).alias("source_system"), "market",
        F.col("__oid").alias("source_order_id"), key(s(raw(o, "customer_id"))).alias("customer_key"),
        s(raw(o, "customer_id")).alias("source_customer_id"), "status", "source_status",
        "purchase_ts", "paid_ts", "shipped_ts", "delivered_ts", "canceled_ts",
        F.coalesce(s(raw(o, "currency")), map_expr({"VN": "VND", "US": "USD"}, F.col("market"))).alias("currency"),
        ship.alias("freight_value_local"), disc.alias("discount_local"), F.col("__total").alias("order_value_local"),
        F.when(pm.isin(*["credit_card", "debit_card", "cod", "e_wallet", "paypal", "bank_transfer"]), pm)
         .otherwise(F.lit("unknown")).alias("payment_method"),
        "updated_at",
        flags((r_shp01, "R-SHP-01"), (r_shp03, "R-SHP-03"), (F.col("status").isNull(), "R-ORD-02"),
              (r04, "R-ORD-04"), (r05, "R-ORD-05"), (opt_bad, "R-ALL-03"),
              (F.col("purchase_ts") > F.to_timestamp("_ingest_ts") + F.expr("INTERVAL 5 MINUTES"), "R-ALL-09")
              ).alias("__hdr_flags"),
        *tech_cols())
    hdr = hdr.withColumn("purchase_date_local", date_local(F.col("purchase_ts"), F.col("market"))).cache()

# ------------------------------------------------------------------ dòng hàng
bl, moc_moi["order_lines"] = doc("order_lines")
lines_orders = None
if bl is not None:
    i = (bl.withColumn("__oid", s(raw(bl, "order_id")))
           .withColumn("__line_raw", s(raw(bl, "line_no"))).withColumn("line_no", F.col("__line_raw").cast("int"))
           .withColumn("__q_raw", s(raw(bl, "quantity"))).withColumn("quantity", F.col("__q_raw").cast("int"))
           .withColumn("__price", money(bl, "unit_price")).withColumn("__lt", money(bl, "line_total"))
           .withColumn("__upd_raw", s(raw(bl, "updated_at"))).withColumn("updated_at", ts_iso(F.col("__upd_raw")))
           .withColumn("market", market_of(F.col("__oid"))))
    i, rej_i = reject(i, "shop__order_lines", SRC, F.col("market"), F.concat_ws(":", "__oid", "__line_raw"), [
        (F.col("__oid").isNull() | F.col("line_no").isNull(), "R-ALL-01"),
        (F.col("quantity").isNull() | F.col("updated_at").isNull(), "R-ALL-02"),
        (F.col("__price").isNull() | (F.col("__price") < 0), "R-ITM-01")],
        "khoá rỗng, số lượng/updated_at sai kiểu hoặc giá không hợp lệ", raw_cols=bl.columns)
    n_lot_i = i.select("__oid", "line_no").distinct().count() + rej_i.count()
    i = ver(i.withColumn("__lk", F.concat_ws(":", "__oid", F.col("line_no").cast("string"))), "__lk")
    # ngữ cảnh đơn: lô hiện tại, không có thì silver
    ctx_cols = [F.col("source_order_id").alias("__oid"), F.col("purchase_date_local"), F.col("currency"),
                F.lit(True).alias("__oid_ok")]
    ctx = hdr.select(*ctx_cols) if hdr is not None else None
    old = silver_shop("ecom__orders", *ctx_cols)
    if old is not None:
        ctx = old if ctx is None else ctx.unionByName(old.join(ctx.select("__oid"), "__oid", "left_anti"))
    i = i.join(ctx, "__oid", "left") if ctx is not None else i.withColumn("__oid_ok", F.lit(None).cast("boolean")) \
        .withColumn("purchase_date_local", F.lit(None).cast("date")).withColumn("currency", F.lit(None).cast("string"))
    i = i.withColumn("currency", F.coalesce("currency", map_expr({"VN": "VND", "US": "USD"}, F.col("market"))))
    prods = doc_silver("ecom__products")
    prods = (prods.where(F.col("source_system") == "amazon")
             .select(F.col("product_key"), F.col("store").alias("__store"), F.lit(True).alias("__prod_ok"))
             if prods is not None and "store" in prods.columns else None)
    i = i.withColumn("product_key", F.concat(F.lit("amazon:"), s(raw(i, "asin"))))
    i = i.join(F.broadcast(prods), "product_key", "left") if prods is not None else \
        i.withColumn("__store", F.lit(None).cast("string")).withColumn("__prod_ok", F.lit(None).cast("boolean"))
    i = with_fx(i, "purchase_date_local", "currency")
    lv = (F.col("quantity") * F.col("__price")).cast("decimal(14,2)")
    store = F.when(slug(F.col("__store")) != "", slug(F.col("__store")))
    items = i.select(
        key(F.col("__oid")).alias("order_key"), "line_no", F.lit(SRC).alias("source_system"), "market",
        F.col("__oid").alias("source_order_id"), "product_key",
        F.when(store.isNotNull(), F.concat(F.lit(f"{SRC}:"), "market", F.lit(":"), store)).alias("seller_key"),
        "quantity", F.col("__price").alias("unit_price_local"), F.coalesce("__lt", lv).alias("line_value_local"),
        ZERO.alias("freight_value_local"), "currency", "fx_rate_to_usd",
        usd(F.col("__price")).alias("unit_price_usd"), usd(F.coalesce("__lt", lv)).alias("line_value_usd"),
        usd(ZERO).alias("freight_value_usd"), F.lit(None).cast("timestamp").alias("shipping_limit_ts"),
        "updated_at", F.lit(True).alias("is_synthetic"),
        flags((F.abs(F.col("__lt") - lv) > 0.01, "R-SHP-02"), (F.col("__price") == 0, "R-ITM-04"),
              (F.col("__oid_ok").isNull() | F.col("__prod_ok").isNull(), "R-ITM-05"),
              (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
        F.col("__store").alias("__store"), *tech_cols()).cache()
    finish("ecom__order_items", "shop__order_lines", n_lot_i, items.drop("__store"), rej_i, ["order_key", "line_no"],
           guard=True, thay_het=False)
    # người bán = store (01 §5.3)
    sellers = (items.where("seller_key IS NOT NULL").groupBy("seller_key", "market")
               .agg(F.first("__store").alias("seller_name"), F.max("_ingest_ts").alias("_ingest_ts"))
               .select("seller_key", F.lit(SRC).alias("source_system"), "market",
                       F.col("seller_name").alias("source_seller_id"), "seller_name",
                       F.col("market").alias("country"), F.lit(None).cast("string").alias("region"),
                       F.lit(None).cast("string").alias("city"), F.lit(None).cast("string").alias("zip_code_prefix"),
                       F.lit(None).cast("double").alias("lat"), F.lit(None).cast("double").alias("lng"),
                       F.lit(True).alias("is_synthetic"), F.array().cast("array<string>").alias("dq_flags"),
                       "_ingest_ts", F.lit("amazon:store").alias("_source"), F.lit(None).cast("string").alias("_batch_id"),
                       F.current_timestamp().alias("_silver_ts")))
    write_merge(sellers, "ecom__sellers", ["seller_key"], chi_them=True)
    lines_orders = items.select("order_key").distinct()

# ------------------------------------------------------------------ đơn: tổng từ dòng hàng silver
if hdr is not None or lines_orders is not None:
    hcols = [c for c in (hdr.columns if hdr is not None else [])]
    head = hdr
    if lines_orders is not None:
        # đơn chỉ có dòng hàng đổi: lấy lại đầu đơn từ silver (giữ cờ đầu đơn đã có)
        old = doc_silver("ecom__orders")
        if old is not None:
            item_flags = ["R-ITM-05", "R-ALL-08", "R-SHP-02"]
            old = (old.where(F.col("source_system") == SRC).join(lines_orders, "order_key")
                   .withColumn("__hdr_flags", F.filter("dq_flags", lambda x: ~x.isin(*item_flags))))
            if head is not None:
                old = old.join(head.select("order_key"), "order_key", "left_anti")
                head = head.unionByName(old.select(*hcols))
            else:
                hcols = ["order_key", "source_system", "market", "source_order_id", "customer_key", "source_customer_id",
                         "status", "source_status", "purchase_ts", "paid_ts", "shipped_ts", "delivered_ts",
                         "canceled_ts", "currency", "freight_value_local", "discount_local", "order_value_local",
                         "payment_method", "updated_at", "__hdr_flags", "_ingest_ts", "_source", "_batch_id",
                         "_silver_ts", "purchase_date_local"]
                head = old.select(*hcols)
    if head is not None:
        si = doc_silver("ecom__order_items").where(F.col("source_system") == SRC)
        agg = si.groupBy("order_key").agg(
            F.sum("line_value_local").cast("decimal(14,2)").alias("items_value_local"),
            F.count("*").cast("int").alias("n_lines"), F.sum("quantity").cast("int").alias("n_units"),
            F.countDistinct("product_key").cast("int").alias("n_products"),
            F.countDistinct("seller_key").cast("int").alias("n_sellers"),
            F.max(F.array_contains("dq_flags", "R-SHP-02").cast("int")).alias("__r_shp02"),
            F.max(F.array_contains("dq_flags", "R-ITM-05").cast("int")).alias("__r_itm05"))
        cust = silver_shop("ecom__customers", "customer_key", F.lit(True).alias("__cust_ok"))
        g = head.join(agg, "order_key", "left").join(cust, "customer_key", "left")
        g = with_fx(g, "purchase_date_local", "currency")
        items_v = F.coalesce("items_value_local", ZERO)
        r05 = F.array_contains("__hdr_flags", "R-ORD-05")
        tz_date = lambda c: date_local(F.col(c), F.col("market"))  # noqa: E731
        est = F.date_add(tz_date("shipped_ts"), HAN_GIAO_NGAY)
        delay = F.when(~r05, F.datediff(tz_date("delivered_ts"), est))
        orders = g.select(
            "order_key", "source_system", "market", "source_order_id", "customer_key", "source_customer_id",
            "status", "source_status", "purchase_ts", "paid_ts", "shipped_ts", "delivered_ts", "canceled_ts",
            est.alias("estimated_delivery_date"), "purchase_date_local", "currency",
            items_v.alias("items_value_local"), "freight_value_local", "discount_local", "order_value_local",
            "fx_rate_to_usd", usd(items_v).alias("items_value_usd"), usd(F.col("freight_value_local")).alias("freight_value_usd"),
            usd(F.col("discount_local")).alias("discount_usd"), usd(F.col("order_value_local")).alias("order_value_usd"),
            "payment_method",
            F.coalesce("n_lines", F.lit(0)).alias("n_lines"), F.coalesce("n_units", F.lit(0)).alias("n_units"),
            F.coalesce("n_products", F.lit(0)).alias("n_products"), F.coalesce("n_sellers", F.lit(0)).alias("n_sellers"),
            F.when(~r05, (F.unix_timestamp("delivered_ts") - F.unix_timestamp("purchase_ts")) / 86400.0).alias("delivery_days"),
            delay.alias("delay_days"), (delay > 0).alias("is_late"),
            (F.col("status").isNotNull() & ~F.col("status").isin("canceled", "returned")
             & (F.coalesce("n_lines", F.lit(0)) > 0)).alias("is_valid_sale"),
            (F.array_contains("__hdr_flags", "R-ORD-04") | r05).alias("has_timestamp_issue"),
            F.lit(True).alias("is_synthetic"), "updated_at",
            noi_co("__hdr_flags", flags((F.col("__r_shp02") == 1, "R-SHP-02"), (F.col("__r_itm05") == 1, "R-ITM-05"),
                                        (F.col("__cust_ok").isNull(), "R-ORD-06"),
                                        (F.col("n_lines").isNull(), "R-ORD-07"),
                                        (F.col("fx_rate_to_usd").isNull(), "R-ALL-08"))).alias("dq_flags"),
            "_ingest_ts", "_source", "_batch_id", F.current_timestamp().alias("_silver_ts")).cache()
        if hdr is not None:
            finish("ecom__orders", "shop__orders", n_lot_o, orders.join(hdr.select("order_key"), "order_key", "left_semi"),
                   rej_o, ["order_key"], guard=True, thay_het=False)
            rest = orders.join(hdr.select("order_key"), "order_key", "left_anti")
            if lines_orders is not None:
                write_merge(rest, "ecom__orders", ["order_key"], guard_updated_at=True)
        else:
            write_merge(orders, "ecom__orders", ["order_key"], guard_updated_at=True)
        bao(f"     ecom__orders (shop): tính lại tổng cho {orders.count()} đơn")

        # thanh toán: 1 dòng / đơn đã trả tiền
        paid = orders.where(F.col("paid_ts").isNotNull()
                            | ((F.col("payment_method") == "cod") & F.col("delivered_ts").isNotNull()))
        payments = paid.select(
            "order_key", F.lit(1).alias("payment_seq"), "source_system", "market", "source_order_id", "payment_method",
            F.col("payment_method").alias("source_payment_type"), F.lit(1).alias("installments"), "currency",
            F.col("order_value_local").alias("payment_value_local"), "fx_rate_to_usd",
            F.col("order_value_usd").alias("payment_value_usd"),
            F.coalesce("paid_ts", "delivered_ts").alias("paid_ts"), "updated_at", F.lit(True).alias("is_synthetic"),
            flags((F.col("payment_method") == "unknown", "R-PAY-01"),
                  (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
            "_ingest_ts", "_source", "_batch_id", "_silver_ts")
        write_merge(payments, "ecom__payments", ["order_key", "payment_seq"], guard_updated_at=True)
        orders.unpersist()

# ------------------------------------------------------------------ trả hàng
br, moc_moi["returns"] = doc("returns")
if br is not None:
    r = (br.withColumn("__rid", s(raw(br, "return_id"))).withColumn("__oid", s(raw(br, "order_id")))
           .withColumn("line_no", s(raw(br, "line_no")).cast("int")).withColumn("market", market_of(F.col("__rid")))
           .withColumn("__rq_raw", s(raw(br, "requested_at"))).withColumn("returned_ts", ts_iso(F.col("__rq_raw")))
           .withColumn("__upd_raw", s(raw(br, "updated_at"))).withColumn("updated_at", ts_iso(F.col("__upd_raw"))))
    r, rej_r = reject(r, "shop__returns", SRC, F.col("market"), F.col("__rid"), [
        (F.col("__rid").isNull() | F.col("__oid").isNull(), "R-ALL-01"),
        (F.col("returned_ts").isNull() | F.col("updated_at").isNull() | F.col("line_no").isNull(), "R-ALL-02")],
        "thiếu mã, requested_at/line_no/updated_at sai kiểu", raw_cols=br.columns)
    n_lot_r = r.select("__rid").distinct().count() + rej_r.count()
    r = ver(r, "__rid").withColumn("order_key", key(F.col("__oid")))
    it = doc_silver("ecom__order_items").where(F.col("source_system") == SRC).select(
        "order_key", "line_no", "product_key", "quantity", "line_value_local", "currency", F.lit(True).alias("__line_ok"))
    od = silver_shop("ecom__orders", "order_key", "customer_key")
    r = r.join(it, ["order_key", "line_no"], "left").join(od, "order_key", "left")
    r = r.withColumn("return_date_local", date_local(F.col("returned_ts"), F.col("market")))
    r = r.withColumn("currency", F.coalesce("currency", map_expr({"VN": "VND", "US": "USD"}, F.col("market"))))
    r = with_fx(r, "return_date_local", "currency")
    returns = r.select(
        key(F.col("__rid")).alias("return_key"), F.lit(SRC).alias("source_system"), "market",
        F.col("__rid").alias("source_return_id"), "order_key", "line_no", "product_key", "customer_key", "quantity",
        "returned_ts", "return_date_local", F.lower(s(raw(r, "reason_code"))).alias("reason_code"),
        F.lower(s(raw(r, "status"))).alias("status"), "currency", F.col("line_value_local").alias("return_value_local"),
        "fx_rate_to_usd", usd(F.col("line_value_local")).alias("return_value_usd"), "updated_at",
        F.lit(True).alias("is_synthetic"),
        flags((F.col("__line_ok").isNull(), "R-ITM-05"), (F.col("fx_rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
        *tech_cols())
    finish("ecom__returns", "shop__returns", n_lot_r, returns, rej_r, ["return_key"], guard=True, thay_het=False)

# ------------------------------------------------------------------ review gắn đơn (synthetic)
bv, moc_moi["reviews"] = doc("reviews")
if bv is not None:
    v = (bv.withColumn("__vid", s(raw(bv, "review_id"))).withColumn("__oid", s(raw(bv, "order_id")))
           .withColumn("market", market_of(F.col("__oid")))
           .withColumn("rating", s(raw(bv, "rating")).cast("int"))
           .withColumn("title", s(F.regexp_replace(raw(bv, "title"), r"\s+", " ")))
           .withColumn("body", s(F.regexp_replace(raw(bv, "body"), r"\s+", " ")))
           .withColumn("__c_raw", s(raw(bv, "created_at"))).withColumn("created_ts", ts_iso(F.col("__c_raw")))
           .withColumn("__upd_raw", s(raw(bv, "updated_at"))).withColumn("updated_at", ts_iso(F.col("__upd_raw"))))
    v, rej_v = reject(v, "shop__reviews", SRC, F.col("market"), F.col("__vid"), [
        (F.col("__vid").isNull(), "R-ALL-01"),
        (F.col("created_ts").isNull() | F.col("updated_at").isNull(), "R-ALL-02"),
        (F.col("rating").isNull() | ~F.col("rating").between(1, 5), "R-REV-01")],
        "thiếu mã, thời điểm sai kiểu hoặc rating ngoài 1–5", raw_cols=bv.columns)
    n_lot_v = v.select("__vid").distinct().count() + rej_v.count()
    v = ver(v, "__vid").withColumn("order_key", key(F.col("__oid")))
    od = silver_shop("ecom__orders", "order_key", F.lit(True).alias("__oid_ok"))
    v = v.join(od, "order_key", "left")
    reviews = v.select(
        key(F.col("__vid")).alias("review_key"), F.lit(SRC).alias("source_system"), "market",
        F.col("__vid").alias("source_review_id"), "order_key",
        F.concat(F.lit("amazon:"), s(raw(v, "asin"))).alias("product_key"),
        key(s(raw(v, "customer_id"))).alias("customer_key"), "rating", "title", "body",
        F.lit("en").alias("language"), "created_ts", date_local(F.col("created_ts"), F.col("market")).alias("created_date_local"),
        F.lit(None).cast("timestamp").alias("answered_ts"), F.lit(None).cast("int").alias("helpful_votes"),
        F.lit(True).alias("is_verified_purchase"),
        F.lit(None).cast("string").alias("sentiment_label"), F.lit(None).cast("double").alias("sentiment_score"),
        F.lit(None).cast("string").alias("sentiment_model"), F.lit(None).cast("array<string>").alias("aspects"),
        F.lit(None).cast("boolean").alias("is_rating_text_mismatch"), F.lit(True).alias("is_synthetic"), "updated_at",
        flags((F.col("title").isNull() & F.col("body").isNull(), "R-REV-02"),
              (F.col("body").isNotNull() & (F.size(F.split(F.col("body"), " ")) < 3), "R-REV-03"),
              (F.col("__oid_ok").isNull(), "R-REV-05")).alias("dq_flags"),
        *tech_cols())
    finish("ecom__reviews", "shop__reviews", n_lot_v, reviews, rej_v, ["review_key"], guard=True, thay_het=False)

# ------------------------------------------------------------------ lịch sử trạng thái
RANK_E = map_expr(RANK, F.col("status"))
bs, moc_moi["order_status_events"] = doc("order_status_events")
if bs is not None:
    e = (bs.withColumn("__eid", s(raw(bs, "event_id"))).withColumn("__oid", s(raw(bs, "order_id")))
           .withColumn("market", F.coalesce(s(raw(bs, "market")), market_of(F.col("__oid"))))
           .withColumn("source_status", F.lower(s(raw(bs, "status"))))
           .withColumn("__prev", F.lower(s(raw(bs, "previous_status"))))
           .withColumn("__ts_raw", s(raw(bs, "event_ts"))).withColumn("status_ts", ts_iso(F.col("__ts_raw"))))
    e, rej_e = reject(e, "shop__order_status_events", SRC, F.col("market"),
                      F.concat_ws(":", raw(bs, "_kafka_topic"), raw(bs, "_kafka_partition"), raw(bs, "_kafka_offset")), [
                          (F.col("__eid").isNull() | F.col("__oid").isNull() | F.col("source_status").isNull(), "R-ALL-01"),
                          (F.col("status_ts").isNull(), "R-ALL-02")],
                      "thiếu event_id/order_id/status hoặc event_ts sai kiểu", raw_json=raw(bs, "_raw"))
    n_lot_e = e.select("__eid").distinct().count() + rej_e.count()
    e = dedupe(e, ["__eid"], [F.col("_ingest_ts").asc(), F.col("_batch_id").asc()])        # PR-12
    e = (e.withColumn("status", map_expr(STATUS, F.col("source_status")))
          .withColumn("previous_status", map_expr(STATUS, F.col("__prev"))))
    od = silver_shop("ecom__orders", F.col("source_order_id").alias("__oid"), F.lit(True).alias("__oid_ok"))
    e = e.join(od, "__oid", "left")
    hist = e.select(
        key(F.col("__oid")).alias("order_key"), "status", "status_ts", F.lit(SRC).alias("source_system"), "market",
        "source_status", "previous_status", F.col("__eid").alias("source_event_id"),
        date_local(F.col("status_ts"), F.col("market")).alias("status_date_local"), F.lit("kafka").alias("derived_from"),
        flags((map_expr(RANK, F.col("status")) < map_expr(RANK, F.col("previous_status")), "R-OSE-01"),
              (F.col("status").isNull(), "R-ORD-02"), (F.col("__oid_ok").isNull(), "R-EVT-08")).alias("dq_flags"),
        *tech_cols())
    # nhiều sự kiện cùng (đơn, trạng thái, thời điểm) khác event_id: giữ một
    n_ev = hist.count()
    hist = dedupe(hist, ["order_key", "status", "status_ts"], [F.col("source_event_id")])
    finish("ecom__order_status_history", "shop__order_status_events", n_lot_e, hist, rej_e,
           ["order_key", "status", "status_ts"], thay_het=False, n_kept=lambda o: n_ev,
           note=" sự kiện", partition=("source_system",))

# Olist/UCI: suy từ mốc thời gian của đơn (02 §6.4), dựng lại toàn bộ mỗi lần (vài trăm nghìn đơn)
od = doc_silver("ecom__orders")
if od is not None:
    od = od.where(F.col("source_system").isin("olist", "uci_retail"))
    moc = [("placed", "purchase_ts"), ("paid", "paid_ts"), ("shipped", "shipped_ts"), ("delivered", "delivered_ts"),
           ("canceled", "canceled_ts")]
    parts = [od.where(F.col(c).isNotNull() & ((F.col("source_system") == "olist") | F.lit(st == "placed")))
             .select("order_key", F.lit(st).alias("status"), F.col(c).alias("status_ts"), "source_system", "market",
                     "source_status", "_ingest_ts", "_source", "_batch_id") for st, c in moc]
    # UCI: hoá đơn = đặt + giao cùng lúc; đơn huỷ Olist chưa có mốc huỷ -> thời điểm cập nhật cuối
    parts.append(od.where("source_system = 'uci_retail'").select(
        "order_key", F.lit("delivered").alias("status"), F.col("purchase_ts").alias("status_ts"), "source_system", "market",
        "source_status", "_ingest_ts", "_source", "_batch_id"))
    parts.append(od.where("source_system = 'olist' AND status = 'canceled' AND canceled_ts IS NULL")
                 .select("order_key", F.lit("canceled").alias("status"),
                         F.coalesce("updated_at", "paid_ts", "purchase_ts").alias("status_ts"), "source_system", "market",
                         "source_status", "_ingest_ts", "_source", "_batch_id"))
    h = parts[0]
    for p_ in parts[1:]:
        h = h.unionByName(p_)
    w = Window.partitionBy("order_key").orderBy("status_ts", map_expr(RANK, F.col("status")))
    h = (h.withColumn("previous_status", F.lag("status").over(w))
          .withColumn("status_date_local", date_local(F.col("status_ts"), F.col("market"))))
    hist2 = h.select(
        "order_key", "status", "status_ts", "source_system", "market", "source_status", "previous_status",
        F.lit(None).cast("string").alias("source_event_id"), "status_date_local", F.lit("timestamps").alias("derived_from"),
        flags((map_expr(RANK, F.col("status")) < map_expr(RANK, F.col("previous_status")), "R-OSE-01")).alias("dq_flags"),
        "_ingest_ts", "_source", "_batch_id", F.current_timestamp().alias("_silver_ts"))
    hist2 = dedupe(hist2, ["order_key", "status", "status_ts"], [F.col("status")])
    write_merge(hist2, "ecom__order_status_history", ["order_key", "status", "status_ts"], partition=("source_system",),
                xoa_khac="source_system IN ('olist', 'uci_retail')")
    bao(f"     ecom__order_status_history: {hist2.count()} mốc suy từ đơn Olist/UCI")

for name, m in moc_moi.items():
    ghi_moc(JOB, f"shop__{name}", m)
if hdr is not None:
    hdr.unpersist()
ket_thuc("silver shop (VN, US)", [("ecom__orders", f"source_system = '{SRC}'"),
                                  ("ecom__order_items", f"source_system = '{SRC}'"),
                                  ("ecom__order_status_history", None)])
