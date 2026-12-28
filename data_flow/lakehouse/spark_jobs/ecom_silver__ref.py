"""Tham chiếu: bronze.ecb__fx_daily + seed ref__vnd_usd_monthly -> silver.ecom__fx_rates (data_design/01 §4, 00 §5).

ECB công bố 1 EUR = rate_per_eur đơn vị tiền X, mỗi ngày làm việc. Quy về USD:
  rate_to_usd(X, ngày) = rate_per_eur(USD) / rate_per_eur(X)     (EUR: rate_per_eur(USD); USD: 1)
VND không có ở ECB: 1 / vnd_per_usd của seed theo tháng (fx_source = 'seed').
Bảng có ĐỦ MỌI NGÀY từ ngày ECB đầu tiên tới hôm nay: ngày không công bố (cuối tuần, lễ, sau ngày mới nhất) lấy
tỷ giá ngày gần nhất trước đó (is_carried_forward = true).

Rule: R-ALL-01 (thiếu ngày/tiền), R-ALL-02 (ngày sai kiểu) -> cách ly; R-FX-01 tỷ giá 'N/A'/<= 0 -> bỏ dòng (P2,
ECB dùng N/A cho tiền đã ngừng), đếm trong tóm tắt.
"""
import argparse

from ecom_chung import F, Window, bat_dau, bao, bronze, doc_silver, finish, flags, ket_thuc, latest_per_file, raw, \
    reject, s, sp

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
args = ap.parse_args()
bat_dau("ecom_silver__ref", args.target_schema)


def fx_rates():
    b = latest_per_file("ecb__fx_daily") if bronze("ecb__fx_daily") is not None else None
    if b is None:
        raise SystemExit("Chưa có bronze.ecb__fx_daily (file_landing.py ecb)")
    d = (b.withColumn("__d_raw", s(raw(b, "date"))).withColumn("rate_date", F.to_date("__d_raw"))
          .withColumn("currency", F.upper(s(raw(b, "currency"))))
          .withColumn("__r", s(raw(b, "rate_per_eur")).cast("double")))
    good, bad = reject(d, "ecb__fx_daily", "ecb", F.lit(None).cast("string"),
                       F.concat_ws(":", "__d_raw", "currency"), [
                           (F.col("__d_raw").isNull() | F.col("currency").isNull(), "R-ALL-01"),
                           (F.col("rate_date").isNull() & F.col("__d_raw").isNotNull(), "R-ALL-02")],
                       "thiếu hoặc sai ngày / mã tiền", b.columns)
    n_na = good.where("__r IS NULL OR __r <= 0").count()
    good = good.where("__r > 0")
    n_lot = good.select("rate_date", "currency").distinct().count() + bad.count()
    # nhiều file trùng ngày (file lịch sử + file ngày): giữ bản nạp sau
    w = Window.partitionBy("rate_date", "currency").orderBy(F.col("_ingest_ts").desc(), F.col("_batch_id").desc())
    good = good.withColumn("__rn", F.row_number().over(w)).where("__rn = 1")
    usd = good.where("currency = 'USD'").select("rate_date", F.col("__r").alias("__usd"))
    ecb = (good.join(usd, "rate_date")
           .select("rate_date", "currency", (F.col("__usd") / F.col("__r")).alias("rate_to_usd"),
                   F.lit("ecb").alias("fx_source"), "_ingest_ts", "_source", "_batch_id"))
    eur = (usd.join(good.select("rate_date", "_ingest_ts", "_source", "_batch_id").dropDuplicates(["rate_date"]), "rate_date")
           .select("rate_date", F.lit("EUR").alias("currency"), F.col("__usd").alias("rate_to_usd"),
                   F.lit("ecb").alias("fx_source"), "_ingest_ts", "_source", "_batch_id"))
    usd1 = ecb.where("currency = 'USD'").withColumn("rate_to_usd", F.lit(1.0))
    ecb = ecb.where("currency <> 'USD'").unionByName(eur).unionByName(usd1)

    # VND theo tháng từ seed (đã nạp vào silver bằng dbt seed)
    seed = doc_silver("ref__vnd_usd_monthly")
    rows = ecb
    if seed is not None:
        vnd = seed.select(F.to_date(F.col("rate_month").cast("string")).alias("__m"),
                          F.col("vnd_per_usd").cast("double").alias("__v")).where("__v > 0")
        rows = rows.unionByName(vnd.select(
            F.col("__m").alias("rate_date"), F.lit("VND").alias("currency"), (1 / F.col("__v")).alias("rate_to_usd"),
            F.lit("seed").alias("fx_source"), F.lit(None).cast("string").alias("_ingest_ts"),
            F.lit("seed:ref__vnd_usd_monthly").alias("_source"), F.lit(None).cast("string").alias("_batch_id")))
    else:
        bao("CẢNH BÁO chưa có silver.ref__vnd_usd_monthly (dbt seed) -> không có tỷ giá VND")

    # Đủ mọi ngày: lịch từ ngày đầu tới hôm nay x mỗi tiền, lấy giá trị gần nhất trước đó
    rng = rows.agg(F.min("rate_date").alias("a")).first()["a"]
    cal = sp().sql(f"SELECT explode(sequence(DATE'{rng}', current_date(), INTERVAL 1 DAY)) AS rate_date")
    curs = rows.select("currency").distinct()
    grid = cal.crossJoin(curs)
    j = grid.join(rows.withColumn("__pub", F.lit(True)), ["rate_date", "currency"], "left")
    w = Window.partitionBy("currency").orderBy("rate_date").rowsBetween(Window.unboundedPreceding, 0)
    filled = j
    for c in ["rate_to_usd", "fx_source", "_ingest_ts", "_source", "_batch_id"]:
        filled = filled.withColumn(c, F.last(c, ignorenulls=True).over(w))
    out = (filled.where("rate_to_usd IS NOT NULL")
           .select("rate_date", "currency", F.col("rate_to_usd").cast("decimal(18,12)").alias("rate_to_usd"),
                   "fx_source", F.col("__pub").isNull().alias("is_carried_forward"),
                   flags((F.col("rate_to_usd").isNull(), "R-ALL-08")).alias("dq_flags"),
                   F.to_timestamp("_ingest_ts").alias("_ingest_ts"), "_source", "_batch_id",
                   F.current_timestamp().alias("_silver_ts")))
    n_pub = out.where("NOT is_carried_forward AND fx_source = 'ecb'").count()
    finish("ecom__fx_rates", "ecb__fx_daily", n_lot - 0, out, bad, ["rate_date", "currency"],
           n_kept=lambda o: n_pub - (o.where("NOT is_carried_forward AND fx_source='ecb' AND currency='EUR'").count()),
           note=" ngày công bố", partition=("currency",))
    bao(f"     bỏ {n_na} dòng ECB không có tỷ giá (N/A) | {out.count()} dòng sau khi lấp đủ ngày, "
        f"{out.select('currency').distinct().count()} đồng tiền")


fx_rates()
ket_thuc("silver tham chiếu")
