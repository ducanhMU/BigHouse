"""Hàm dùng chung cho các job silver ecom_silver__*.py (data_design/00, 04). Cùng quy ước với ecom_silver__olist.py.

Job import bằng `from ecom_chung import *` (spark-submit chạy file job bằng python, thư mục của job nằm trong sys.path
của driver). Chỉ dùng DataFrame API, không UDF Python: executor và driver có thể khác bản Python.
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

CAT = "iceberg"
TZ = {"BR": "America/Sao_Paulo", "UK": "Europe/London", "VN": "Asia/Ho_Chi_Minh", "US": "America/New_York"}
CUR = {"BR": "BRL", "UK": "GBP", "VN": "VND", "US": "USD"}
SRC_OF = {"BR": "olist", "UK": "uci_retail", "VN": "shop", "US": "shop"}
PAYMENTS = ["credit_card", "debit_card", "boleto", "voucher", "cod", "e_wallet", "paypal", "bank_transfer"]

_ctx = {"spark": None, "schema": "silver", "summary": []}


def bat_dau(ten, schema_arg=None):
    """SparkSession + schema đích (--target-schema → LH_DEV_SCHEMA → silver)."""
    spark = SparkSession.builder.appName(ten).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    _ctx.update(spark=spark, schema=schema_arg or os.environ.get("LH_DEV_SCHEMA") or "silver")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.{_ctx['schema']}")
    return spark


def sp():
    return _ctx["spark"]


def t(name):
    return f"{CAT}.{_ctx['schema']}.{name}"


def co_bang(name):
    return sp().catalog.tableExists(name)


def doc_silver(name):
    """Bảng silver: ưu tiên schema đích (dev), không có thì đọc silver thật. Không có cả hai → None."""
    for n in (t(name), f"{CAT}.silver.{name}"):
        if co_bang(n):
            return sp().table(n)
    return None


# ------------------------------------------------------------------ đọc bronze
def bronze(name):
    n = f"{CAT}.bronze.{name}"
    return sp().table(n) if co_bang(n) else None


def latest_lot(name):
    """Bảng nạp FULL: lô mới nhất là ảnh đầy đủ."""
    df = bronze(name)
    lot = df.agg(F.max("_batch_id")).first()[0]
    return df.where(F.col("_batch_id") == lot), lot


def latest_per_file(name):
    """Bảng file: mỗi file lấy lô mới nhất (file nạp lại thì bỏ bản cũ)."""
    df = bronze(name)
    w = Window.partitionBy("_file_path")
    return df.withColumn("__lot", F.max("_batch_id").over(w)).where(F.col("_batch_id") == F.col("__lot")).drop("__lot")


def raw(df, name):
    """Cột bronze theo tên (bỏ qua _ và khoảng trắng); không có thì NULL."""
    want = name.replace("_", "").replace(" ", "").lower()
    for c in df.columns:
        if c.replace("_", "").replace(" ", "").lower() == want:
            return F.col(f"`{c}`")
    return F.lit(None).cast("string")


# ------------------------------------------------------------------ checkpoint (bảng append: Kafka, INCREMENTAL)
def _ck_table():
    return t("_checkpoint")


def doc_moc(job, src):
    if not co_bang(_ck_table()):
        return None
    r = sp().table(_ck_table()).where((F.col("job") == job) & (F.col("source_table") == src)).first()
    return r["watermark"] if r else None


def ghi_moc(job, src, moc):
    if moc is None:
        return
    df = sp().sql(f"SELECT '{job}' AS job, '{src}' AS source_table, '{moc}' AS watermark, current_timestamp() AS updated_at")
    if not co_bang(_ck_table()):
        df.writeTo(_ck_table()).using("iceberg").create()
        return
    df.createOrReplaceTempView("__moc")
    sp().sql(f"""MERGE INTO {_ck_table()} tg USING __moc sr ON tg.job = sr.job AND tg.source_table = sr.source_table
                 WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")


def lo_moi(job, name, chong_lan_gio=1, lam_lai=False):
    """Dòng bronze có _ingest_ts > mốc − chong_lan_gio giờ (đọc chồng để không sót lô NiFi ghi chậm; MERGE theo khoá
    nên đọc lại không sinh trùng). Trả (df, mốc mới) hoặc (None, None) nếu không có gì mới."""
    df = bronze(name)
    if df is None:
        return None, None
    df = df.withColumn("__its", F.to_timestamp("_ingest_ts"))
    moc = None if lam_lai else doc_moc(job, name)
    if moc:
        df = df.where(F.col("__its") > F.to_timestamp(F.lit(moc)) - F.expr(f"INTERVAL {chong_lan_gio} HOURS"))
    moi = df.agg(F.max("__its")).first()[0]
    if moi is None or (moc and str(moi) <= moc):
        return None, None
    return df.drop("__its"), str(moi)


# ------------------------------------------------------------------ làm sạch, cờ
def s(c):
    """R-ALL-04: trim, chuỗi rỗng → NULL."""
    v = F.trim(c)
    return F.when(v == "", None).otherwise(v)


def ts_local(c, market_or_tz):
    """Chuỗi giờ địa phương không múi giờ → UTC."""
    tz = TZ.get(market_or_tz, market_or_tz)
    return F.to_utc_timestamp(F.to_timestamp(c), tz)


def ts_iso(c):
    """ISO-8601 có offset ('…+07:00', '…Z', '…+00') → timestamp UTC."""
    return F.to_timestamp(F.regexp_replace(F.trim(c), r"([+-]\d{2})$", "$1:00"))


def date_local(ts_col, market_col):
    """Ngày theo giờ địa phương của thị trường (cột market)."""
    e = None
    for m, tz in TZ.items():
        v = F.to_date(F.from_utc_timestamp(ts_col, tz))
        e = F.when(market_col == m, v) if e is None else e.when(market_col == m, v)
    return e


def slug(c):
    """Chuỗi -> a-z0-9_ (khoá người bán, nhóm danh mục)."""
    return F.regexp_replace(F.regexp_replace(F.lower(c), r"[^a-z0-9]+", "_"), r"^_+|_+$", "")


def to_int(c):
    return c.cast("double").cast("int")


def bad_cast(raw_c, casted):
    return raw_c.isNotNull() & casted.isNull()


def flags(*pairs):
    """[(điều kiện, mã rule)] → array mã dính (bỏ NULL, không trùng)."""
    arr = F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(code)) for cond, code in pairs])
    return F.array_distinct(F.filter(arr, lambda x: x.isNotNull()))


def noi_co(*arrs):
    return F.array_distinct(F.filter(F.concat(*[F.coalesce(a, F.array().cast("array<string>")) for a in arrs]),
                                     lambda x: x.isNotNull()))


def map_expr(d, c, default=None):
    e = None
    for k, v in d.items():
        e = F.when(c == k, F.lit(v)) if e is None else e.when(c == k, F.lit(v))
    if default is not None:
        e = e.otherwise(default)
    return e


def tech_cols():
    return [F.to_timestamp("_ingest_ts").alias("_ingest_ts"), F.col("_source"), F.col("_batch_id"),
            F.current_timestamp().alias("_silver_ts")]


def dedupe(df, keys, order_cols):
    w = Window.partitionBy(*keys).orderBy(*order_cols)
    return df.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").drop("__rn")


def pr01():
    """PR-01 khi không có updated_at: _ingest_ts mới nhất -> _batch_id lớn nhất."""
    return [F.col("_ingest_ts").desc(), F.col("_batch_id").desc()]


def values(rows, cols):
    """Bảng nhỏ bằng SQL VALUES (không dùng createDataFrame)."""
    def q(v):
        return "NULL" if v is None else "'" + str(v).replace("'", "''") + "'"
    v = ", ".join("(" + ", ".join(q(x) for x in r) + ")" for r in rows)
    return sp().sql(f"SELECT * FROM VALUES {v} AS x({', '.join(cols)})")


# ------------------------------------------------------------------ cách ly, ghi, đối soát
def reject(df, source_table, src, market_col, key_expr, checks, reason, raw_cols=None, raw_json=None):
    """Dòng dính ít nhất một rule P1 → (sạch, cách ly). market_col: cột hoặc giá trị thị trường."""
    hit = F.lit(False)
    for cond, _ in checks:
        hit = hit | F.coalesce(cond, F.lit(False))
    rec = raw_json if raw_json is not None else F.to_json(F.struct(*[F.col(f"`{c}`") for c in raw_cols]))
    bad = df.where(hit).select(
        F.lit(f"bronze.{source_table}").alias("source_table"), F.lit(src).alias("source_system"),
        (market_col if not isinstance(market_col, str) else F.lit(market_col)).alias("market"),
        key_expr.cast("string").alias("record_key"), flags(*checks).alias("rule_codes"),
        F.lit(reason).alias("reason"), rec.alias("raw_record"), F.col("_batch_id"),
        F.to_timestamp("_ingest_ts").alias("_ingest_ts"), F.current_timestamp().alias("rejected_at"))
    return df.where(~hit), bad


def _them_cot(df, target):
    have = {f.name: f.dataType for f in sp().table(target).schema.fields}
    new = [f for f in df.schema.fields if f.name not in have]
    if new:
        cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in new)
        sp().sql(f"ALTER TABLE {target} ADD COLUMNS ({cols})")
    for c, typ in have.items():
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast(typ))
    return df


def write_merge(df, name, keys, guard_updated_at=False, chi_them=False, partition=("market",), xoa_khac=None):
    """MERGE theo khoá (00 §7). chi_them: chỉ INSERT (PR-12, bản đầu thắng). xoa_khac: điều kiện SQL trên bảng đích
    (vd "source_system = 'uci_retail'") — dòng thuộc phạm vi đó mà không còn trong nguồn thì xoá (nguồn nạp lại toàn bộ)."""
    target = t(name)
    if not co_bang(target):
        w = df.writeTo(target).using("iceberg")
        parts = [F.col(p) if isinstance(p, str) else p for p in partition if (not isinstance(p, str) or p in df.columns)]
        if parts:
            w = w.partitionedBy(*parts)
        w.create()
        return
    df = _them_cot(df, target)
    view = f"src_{name}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"tg.{k} <=> sr.{k}" for k in keys)
    guard = (" AND (tg.updated_at IS NULL OR sr.updated_at IS NULL OR sr.updated_at >= tg.updated_at)"
             if guard_updated_at else "")
    matched = "" if chi_them else f"WHEN MATCHED{guard} THEN UPDATE SET *"
    xoa = f"WHEN NOT MATCHED BY SOURCE AND tg.{xoa_khac} THEN DELETE" if xoa_khac else ""
    sp().sql(f"MERGE INTO {target} tg USING {view} sr ON {on} {matched} WHEN NOT MATCHED THEN INSERT * {xoa}")


def write_rejected(bad, source_table, thay_het=True):
    """thay_het: thay toàn bộ phần cách ly của bảng bronze đó (job đọc lại toàn bộ). Ngược lại MERGE theo record_key
    (job tăng dần)."""
    target = t("ecom__rejected")
    if not co_bang(target):
        bad.writeTo(target).using("iceberg").partitionedBy(F.col("source_system")).create()
        return
    if thay_het:
        sp().sql(f"DELETE FROM {target} WHERE source_table = 'bronze.{source_table}'")
        bad.writeTo(target).append()
    else:
        write_merge(bad, "ecom__rejected", ["source_table", "record_key"], partition=("source_system",))


def finish(name, source_table, n_lot, out, bad, keys, guard=False, n_kept=None, note="", thay_het=True, **kw):
    """Ghi + đối soát: số khoá ở nguồn = số khoá vào silver + số dòng cách ly. bad=None: không đụng ecom__rejected."""
    out = out.cache()
    n_out = out.count()
    n_bad = 0 if bad is None else bad.count()
    write_merge(out, name, keys, guard, **kw)
    if bad is not None:             # nhiều bảng silver từ một bảng bronze: chỉ một lần gọi ghi phần cách ly
        write_rejected(bad, source_table, thay_het)
    kept = n_out if n_kept is None else n_kept(out)
    ok = "OK" if n_lot is None or n_lot == kept + n_bad else "LỆCH"
    _ctx["summary"].append(f"{ok:4} {name:26} <- bronze.{source_table}: "
                           + (f"{n_lot} = " if n_lot is not None else "")
                           + f"silver {kept}{note} + cách ly {n_bad}" + (f" (silver {n_out} dòng)" if n_kept else ""))
    out.unpersist()


def bao(line):
    _ctx["summary"].append(line)


def ket_thuc(tieu_de, bang_co=()):
    print(f"=== {tieu_de} -> {CAT}.{_ctx['schema']}")
    for line in _ctx["summary"]:
        print(line)
    for name, where in bang_co:
        df = doc_silver(name)
        if df is None:
            continue
        if where:
            df = df.where(where)
        rows = df.select(F.explode("dq_flags").alias("rule")).groupBy("rule").count().orderBy("rule").collect()
        print(f"     {name:26} dq_flags: " + (", ".join(f"{r['rule']}={r['count']}" for r in rows) or "không có cờ"))
    if any(line.startswith("LỆCH") for line in _ctx["summary"]):
        raise SystemExit("Đối soát lệch: nguồn != silver + cách ly")
    sp().stop()


# ------------------------------------------------------------------ tỷ giá
def fx_theo_ngay(dates, date_col, cur_col):
    """(ngày, tiền) → fx_rate_to_usd, as-of ngày gần nhất <= ngày giao dịch. Chưa có ecom__fx_rates → None."""
    fx = doc_silver("ecom__fx_rates")
    if fx is None:
        return None
    fx = fx.select(F.col("rate_date"), F.col("currency").alias("__cur"), "rate_to_usd")
    d = (dates.select(F.col(date_col).alias("__d"), F.col(cur_col).alias("__cur"))
         .where("__d IS NOT NULL AND __cur IS NOT NULL").distinct())
    return (d.join(F.broadcast(fx), (fx["__cur"] == d["__cur"]) & (F.col("rate_date") <= F.col("__d")))
            .groupBy(d["__d"], d["__cur"]).agg(F.max_by("rate_to_usd", "rate_date").cast("decimal(18,12)").alias("fx_rate_to_usd"))
            .withColumnRenamed("__d", date_col).withColumnRenamed("__cur", cur_col))


def with_fx(df, date_col, cur_col):
    fx = fx_theo_ngay(df, date_col, cur_col)
    if fx is None:
        return df.withColumn("fx_rate_to_usd", F.lit(None).cast("decimal(18,12)"))
    return df.join(F.broadcast(fx), [date_col, cur_col], "left")


def usd(c):
    return (c * F.col("fx_rate_to_usd")).cast("decimal(14,2)")
