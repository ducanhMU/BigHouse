"""bronze.olist__orders + bronze.olist__order_items -> silver.ecom__orders, silver.ecom__order_items (+ ecom__rejected).

Bản P0 (demo) theo data_design/01 §1, §5 và 04:
- Ép kiểu từ chuỗi nguyên văn ở bronze; giờ Olist là giờ Brazil -> UTC (+ ngày địa phương).
- Khử trùng PR-01 (updated_at → _ingest_ts → _batch_id), PR-03 (trạng thái đi xa hơn thắng).
- Rule: R-ALL-01/02, R-ORD-01,02,04,05; R-ITM-01..05. P1 vào ecom__rejected, P2/P3 vào dq_flags.
- Trạng thái chung (placed/paid/shipped/delivered/canceled/returned) + giữ trạng thái gốc.
Chưa có ở P0: customer_key (cần bảng customers), quy đổi USD (cần tỷ giá), thanh toán.
Ghi: tính lại toàn bộ từ bronze rồi thay bảng (createOrReplace) — đơn giản, chạy lại cho cùng kết quả.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ecom_silver__olist_orders").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

TZ, SRC, MARKET, CUR = "America/Sao_Paulo", "olist", "BR", "BRL"
STATUS_MAP = {"created": "placed", "approved": "paid", "invoiced": "paid", "processing": "paid",
              "shipped": "shipped", "delivered": "delivered", "canceled": "canceled", "unavailable": "canceled"}
RANK_PR03 = {"canceled": 1, "unavailable": 1, "delivered": 2, "shipped": 3, "invoiced": 4,
             "processing": 5, "approved": 6, "created": 7}


def col_like(df, name):
    """Tên cột bronze có thể khác chút (vd 'shipping _limit_date' -> 'shipping__limit_date')."""
    want = name.replace("_", "")
    for c in df.columns:
        if c.replace("_", "") == want:
            return F.col(c)
    return F.lit(None).cast("string")


def ts_local(c):            # chuỗi 'YYYY-MM-DD HH:MI:SS' theo giờ Brazil -> timestamp (giờ tường)
    return F.to_timestamp(F.trim(c))


def ts_utc(c):              # giờ Brazil -> thời điểm UTC
    return F.to_utc_timestamp(ts_local(c), TZ)


def ts_with_offset(c):      # updated_at dạng '2026-12-01 03:00:00.12+00' -> timestamp
    return F.to_timestamp(F.regexp_replace(F.trim(c), r"([+-]\d{2})$", "$1:00"))


def flags(*pairs):          # [(điều kiện, mã)] -> array các mã dính
    return F.filter(F.array(*[F.when(cond, F.lit(code)) for cond, code in pairs]), lambda x: x.isNotNull())


def map_expr(d, c):
    e = None
    for k, v in d.items():
        e = (F.when(c == k, F.lit(v)) if e is None else e.when(c == k, F.lit(v)))
    return e


# ------------------------------------------------------------------ đơn hàng
bo = spark.table("iceberg.bronze.olist__orders")
o = (bo
     .withColumn("source_order_id", F.trim(col_like(bo, "order_id")))
     .withColumn("source_status", F.lower(F.trim(col_like(bo, "order_status"))))
     .withColumn("purchase_local", ts_local(col_like(bo, "order_purchase_timestamp")))
     .withColumn("upd", ts_with_offset(col_like(bo, "updated_at")))
     .withColumn("ingest", F.to_timestamp(F.col("_ingest_ts"))))

rej_o = o.where(F.col("source_order_id").isNull() | (F.col("source_order_id") == "") | F.col("purchase_local").isNull())
rej_o = rej_o.select(
    F.lit("bronze.olist__orders").alias("source_table"), F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"),
    F.col("source_order_id").alias("record_key"),
    F.filter(F.array(F.when(F.col("source_order_id").isNull() | (F.col("source_order_id") == ""), F.lit("R-ALL-01")),
                     F.when(F.col("purchase_local").isNull(), F.lit("R-ORD-01"))), lambda x: x.isNotNull()).alias("rule_codes"),
    F.lit("thiếu mã đơn hoặc thời điểm đặt").alias("reason"),
    F.to_json(F.struct(*[F.col(c) for c in bo.columns])).alias("raw_record"),
    "_batch_id", F.col("ingest").alias("_ingest_ts"), F.current_timestamp().alias("rejected_at"))

# PR-01 updated_at mới nhất; cùng updated_at -> PR-03 (trạng thái đi xa hơn); rồi _ingest_ts, _batch_id
w = Window.partitionBy("source_order_id").orderBy(
    F.col("upd").desc_nulls_last(), map_expr(RANK_PR03, F.col("source_status")).asc_nulls_last(),
    F.col("ingest").desc(), F.col("_batch_id").desc())
o = o.where(F.col("source_order_id").isNotNull() & (F.col("source_order_id") != "") & F.col("purchase_local").isNotNull())
o = o.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

o = (o
     .withColumn("purchase_ts", F.to_utc_timestamp(F.col("purchase_local"), TZ))
     .withColumn("paid_ts", ts_utc(col_like(bo, "order_approved_at")))
     .withColumn("shipped_ts", ts_utc(col_like(bo, "order_delivered_carrier_date")))
     .withColumn("delivered_ts", ts_utc(col_like(bo, "order_delivered_customer_date")))
     .withColumn("estimated_delivery_date", F.to_date(ts_local(col_like(bo, "order_estimated_delivery_date"))))
     .withColumn("purchase_date_local", F.to_date(F.col("purchase_local")))
     .withColumn("status", map_expr(STATUS_MAP, F.col("source_status"))))

bad_status = F.col("status").isNull()
r_ord_04 = (F.col("source_status") == "delivered") & (F.col("delivered_ts").isNull() | F.col("paid_ts").isNull())
r_ord_05 = ((F.col("paid_ts") < F.col("purchase_ts")) | (F.col("delivered_ts") < F.col("purchase_ts"))
            | (F.col("shipped_ts") < F.col("paid_ts")))
o = (o
     .withColumn("has_timestamp_issue", F.coalesce(r_ord_04 | r_ord_05, F.lit(False)))
     .withColumn("_r05", F.coalesce(r_ord_05, F.lit(False)))
     .withColumn("dq_flags", flags((bad_status, "R-ORD-02"), (r_ord_04, "R-ORD-04"), (r_ord_05, "R-ORD-05")))
     .withColumn("delivery_days", F.when(~F.col("_r05"),
                 (F.unix_timestamp("delivered_ts") - F.unix_timestamp("purchase_ts")) / 86400.0))
     .withColumn("delay_days", F.when(~F.col("_r05"), F.datediff(
                 F.to_date(F.from_utc_timestamp("delivered_ts", TZ)), F.col("estimated_delivery_date"))))
     .withColumn("is_late", F.col("delay_days") > 0)
     .withColumn("is_valid_sale", ~bad_status & ~F.col("status").isin("canceled", "returned")))

# ------------------------------------------------------------------ dòng hàng
bi = spark.table("iceberg.bronze.olist__order_items")
i = (bi
     .withColumn("source_order_id", F.trim(col_like(bi, "order_id")))
     .withColumn("line_no", F.trim(col_like(bi, "order_item_id")).cast("int"))
     .withColumn("price", F.trim(col_like(bi, "price")).cast("decimal(14,2)"))
     .withColumn("freight_raw", F.trim(col_like(bi, "freight_value")).cast("decimal(14,2)"))
     .withColumn("upd", ts_with_offset(col_like(bi, "updated_at")))
     .withColumn("ingest", F.to_timestamp(F.col("_ingest_ts"))))

c_key = F.col("source_order_id").isNull() | (F.col("source_order_id") == "") | F.col("line_no").isNull()
c_itm1 = F.col("price").isNull() | (F.col("price") < 0)
c_itm2 = F.col("freight_raw") < 0
bad_i = c_key | c_itm1 | F.coalesce(c_itm2, F.lit(False))
rej_i = i.where(bad_i).select(
    F.lit("bronze.olist__order_items").alias("source_table"), F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"),
    F.concat_ws(":", "source_order_id", F.col("line_no").cast("string")).alias("record_key"),
    F.filter(F.array(F.when(c_key, F.lit("R-ALL-01")), F.when(c_itm1, F.lit("R-ITM-01")), F.when(c_itm2, F.lit("R-ITM-02"))),
             lambda x: x.isNotNull()).alias("rule_codes"),
    F.lit("khoá rỗng hoặc giá/phí vận chuyển không hợp lệ").alias("reason"),
    F.to_json(F.struct(*[F.col(c) for c in bi.columns])).alias("raw_record"),
    "_batch_id", F.col("ingest").alias("_ingest_ts"), F.current_timestamp().alias("rejected_at"))

wi = Window.partitionBy("source_order_id", "line_no").orderBy(
    F.col("upd").desc_nulls_last(), F.col("ingest").desc(), F.col("_batch_id").desc())
i = i.where(~bad_i).withColumn("_rn", F.row_number().over(wi)).where("_rn = 1").drop("_rn")

orders_ok = o.select("source_order_id").withColumn("_has_order", F.lit(True))
i = (i.join(orders_ok, "source_order_id", "left")
     .withColumn("freight_value_local", F.coalesce(F.col("freight_raw"), F.lit(0).cast("decimal(14,2)")))
     .withColumn("dq_flags", flags((F.col("freight_raw").isNull(), "R-ITM-03"), (F.col("price") == 0, "R-ITM-04"),
                                   (F.col("_has_order").isNull(), "R-ITM-05")))
     .select(
         F.concat(F.lit(f"{SRC}:"), "source_order_id").alias("order_key"),
         "line_no", F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"),
         "source_order_id",
         F.concat(F.lit(f"{SRC}:"), F.trim(col_like(bi, "product_id"))).alias("product_key"),
         F.concat(F.lit(f"{SRC}:"), F.trim(col_like(bi, "seller_id"))).alias("seller_key"),
         F.lit(1).alias("quantity"),
         F.col("price").alias("unit_price_local"),
         F.col("price").alias("line_value_local"),
         "freight_value_local",
         F.lit(CUR).alias("currency"),
         F.lit(None).cast("decimal(14,2)").alias("line_value_usd"),
         ts_utc(col_like(bi, "shipping_limit_date")).alias("shipping_limit_ts"),
         F.col("upd").alias("updated_at"),
         F.lit(False).alias("is_synthetic"),
         "dq_flags", "_ingest_ts", "_source", "_batch_id",
         F.current_timestamp().alias("_silver_ts")))

agg = (i.groupBy("source_order_id").agg(
    F.sum("line_value_local").cast("decimal(14,2)").alias("items_value_local"),
    F.sum("freight_value_local").cast("decimal(14,2)").alias("freight_value_local"),
    F.count("*").cast("int").alias("n_lines"),
    F.sum("quantity").cast("int").alias("n_units"),
    F.countDistinct("product_key").cast("int").alias("n_products"),
    F.countDistinct("seller_key").cast("int").alias("n_sellers")))

zero = F.lit(0).cast("decimal(14,2)")
orders = (o.join(agg, "source_order_id", "left")
          .select(
              F.concat(F.lit(f"{SRC}:"), "source_order_id").alias("order_key"),
              F.lit(SRC).alias("source_system"), F.lit(MARKET).alias("market"), "source_order_id",
              F.lit(None).cast("string").alias("customer_key"),
              F.trim(col_like(bo, "customer_id")).alias("source_customer_id"),
              "status", "source_status",
              "purchase_ts", "paid_ts", "shipped_ts", "delivered_ts", F.lit(None).cast("timestamp").alias("canceled_ts"),
              "estimated_delivery_date", "purchase_date_local",
              F.lit(CUR).alias("currency"),
              F.coalesce("items_value_local", zero).alias("items_value_local"),
              F.coalesce("freight_value_local", zero).alias("freight_value_local"),
              zero.alias("discount_local"),
              (F.coalesce("items_value_local", zero) + F.coalesce("freight_value_local", zero)).cast("decimal(14,2)").alias("order_value_local"),
              F.lit(None).cast("decimal(18,8)").alias("fx_rate_to_usd"),
              F.lit(None).cast("decimal(14,2)").alias("order_value_usd"),
              F.lit("unknown").alias("payment_method"),
              F.coalesce("n_lines", F.lit(0)).alias("n_lines"), F.coalesce("n_units", F.lit(0)).alias("n_units"),
              F.coalesce("n_products", F.lit(0)).alias("n_products"), F.coalesce("n_sellers", F.lit(0)).alias("n_sellers"),
              "delivery_days", "delay_days", "is_late", "is_valid_sale", "has_timestamp_issue",
              F.lit(False).alias("is_synthetic"),
              F.col("upd").alias("updated_at"),
              "dq_flags", F.col("ingest").alias("_ingest_ts"), "_source", "_batch_id",
              F.current_timestamp().alias("_silver_ts")))

items = i.withColumn("_ingest_ts", F.to_timestamp("_ingest_ts"))

# ------------------------------------------------------------------ ghi
orders.writeTo("iceberg.silver.ecom__orders").using("iceberg").partitionedBy(F.col("market")).createOrReplace()
items.writeTo("iceberg.silver.ecom__order_items").using("iceberg").partitionedBy(F.col("market")).createOrReplace()

rejected = rej_o.unionByName(rej_i)
if spark.catalog.tableExists("iceberg.silver.ecom__rejected"):
    spark.sql("DELETE FROM iceberg.silver.ecom__rejected "
              "WHERE source_table IN ('bronze.olist__orders', 'bronze.olist__order_items')")
    rejected.writeTo("iceberg.silver.ecom__rejected").append()
else:
    rejected.writeTo("iceberg.silver.ecom__rejected").using("iceberg").partitionedBy(F.col("source_system")).create()

# ------------------------------------------------------------------ báo cáo (đối soát: bronze = silver + rejected)
so = spark.table("iceberg.silver.ecom__orders")
si = spark.table("iceberg.silver.ecom__order_items")
print("=== silver (P0 Olist)")
print("bronze orders (đơn khác nhau):", bo.select("order_id").distinct().count(),
      "| silver.ecom__orders:", so.count(), "| rejected:", rej_o.count())
print("bronze items (dòng khác nhau):", bi.select("order_id", "order_item_id").distinct().count(),
      "| silver.ecom__order_items:", si.count(), "| rejected:", rej_i.count())
so.select(F.explode("dq_flags").alias("rule")).groupBy("rule").count().orderBy("rule").show(truncate=False)
si.select(F.explode("dq_flags").alias("rule")).groupBy("rule").count().orderBy("rule").show(truncate=False)
so.groupBy("status").count().orderBy("status").show()
spark.stop()
