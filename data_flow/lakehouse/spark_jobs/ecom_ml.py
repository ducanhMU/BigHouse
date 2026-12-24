"""Spark ML (data_design/03 §6): huấn luyện M1–M4, chấm dữ liệu silver bằng phiên bản đang active.

  M1  cảm xúc review 3 lớp  gold.ml__review_training  → silver.ecom__reviews (en) + ecom__support_tickets.sentiment_*
  M2  intent ticket 27 lớp  gold.ml__ticket_training  → silver.ecom__support_tickets.intent_*
  M3  danh mục từ tên       gold.ml__category_training → sản phẩm UCI đang 'unknown' (mapping_method = 'model')
  M4  chủ đề phàn nàn (LDA) review tiêu cực theo danh mục → gold.cx__complaint_topics
  M5  phiên có mua (GBT)    gold.ml__session_features → gold.ml__session_purchase_scores (phiên 3 ngày gần nhất)
                            + gold.ml__m5_feature_importance
  M6  gợi ý sản phẩm (ALS)  gold.reco__interactions → gold.reco__user_top_n, gold.reco__item_similar
  lexicon-pt-v1             review tiếng Bồ Đào Nha (Olist) → silver.ecom__reviews.sentiment_* (luật, không học)

Mô hình lưu s3a://warehouse/models/<tên>/<phiên bản>/, đánh giá ghi gold.ml__model_runs (is_active = bản mới nhất).
Huấn luyện khi chưa có bản active, hoặc --huan-luyen, hoặc bản active quá tuổi: M1–M4 học trên dữ liệu tĩnh (Amazon,
Bitext) nên không tự học lại; M5 7 ngày; M6 mỗi lượt (gợi ý phải theo tương tác mới).
Chấm review: chỉ dòng chưa có điểm M1 (mọi phiên bản), --cham-lai thì chấm lại cả dòng chấm bằng bản cũ. Chấm lại
toàn bộ 4,6 triệu review làm Spark chạy > 1 giờ và gold phải dựng lại (thong-luong-silver-gold.md §5).
Ghi lại _silver_ts để gold incremental thấy thay đổi.

Chỉ dùng DataFrame/ML API của JVM (không UDF Python), như ecom_chung.py.
"""
import argparse
from datetime import datetime, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.clustering import LDA
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import (CountVectorizer, HashingTF, IDF, IndexToString, NGram, OneHotEncoder, RegexTokenizer,
                                StopWordsRemover, StringIndexer, StringIndexerModel, VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.recommendation import ALS
from pyspark.sql import Window
from pyspark.sql import functions as F

from ecom_chung import bat_dau, co_bang, sp, t

ap = argparse.ArgumentParser()
ap.add_argument("--target-schema", default=None)
ap.add_argument("--phan", default="all", choices=["all", "train", "score"])
ap.add_argument("--huan-luyen", action="store_true", help="huấn luyện lại dù bản active còn mới")
ap.add_argument("--cham-lai", action="store_true", help="chấm lại cả review đã chấm bằng bản M1 cũ (nặng)")
ap.add_argument("--ap-m3", action="store_true",
                help="áp M3 lên sản phẩm UCI 'unknown' (mặc định TẮT: kiểm tay 24/12 sai phần lớn, xem score_m3_uci)")
args = ap.parse_args()

spark = bat_dau("ecom_ml", args.target_schema)
GOLD = "iceberg.gold"
RUNS = f"{GOLD}.ml__model_runs"
MODELS = "s3a://warehouse/models"
VER = datetime.now(timezone.utc).strftime("%Y%m%d%H%M")
TOKEN = r"[^\p{L}\p{N}']+"
tom_tat = []


def bang_nho(rows, cols):
    """DataFrame nhỏ từ list Python dựng hoàn toàn bằng biểu thức JVM (createDataFrame(list) tạo RDD Python, executor
    Python 3.10 ≠ driver 3.12 thì lỗi PYTHON_VERSION_MISMATCH)."""
    structs = [F.struct(*[(v if hasattr(v, "_jc") else F.lit(v)).alias(c) for v, c in zip(r, cols)]) for r in rows]
    return spark.range(1).select(F.explode(F.array(*structs)).alias("r")).select("r.*")


def bao(s):
    print(s, flush=True)
    tom_tat.append(s)


# ------------------------------------------------------------------ pipeline văn bản chung (M1–M3)
def pipeline_van_ban(label, so_dac_trung, reg):
    tok = RegexTokenizer(inputCol="text", outputCol="__w", pattern=TOKEN, toLowercase=True, minTokenLength=2)
    sw = StopWordsRemover(inputCol="__w", outputCol="__w2")
    ng = NGram(n=2, inputCol="__w2", outputCol="__bg")
    h1 = HashingTF(inputCol="__w2", outputCol="__tf1", numFeatures=so_dac_trung)
    h2 = HashingTF(inputCol="__bg", outputCol="__tf2", numFeatures=so_dac_trung)
    va = VectorAssembler(inputCols=["__tf1", "__tf2"], outputCol="__tf")
    idf = IDF(inputCol="__tf", outputCol="features", minDocFreq=3)
    si = StringIndexer(inputCol=label, outputCol="__y", handleInvalid="skip")
    lr = LogisticRegression(featuresCol="features", labelCol="__y", maxIter=40, regParam=reg, family="multinomial")
    return Pipeline(stages=[tok, sw, ng, h1, h2, va, idf, si, lr])


def them_nhan(model):
    """Gắn IndexToString theo nhãn của StringIndexer đã học: cột pred (chuỗi)."""
    labels = model.stages[7].labels
    return PipelineModel(stages=model.stages + [IndexToString(inputCol="prediction", outputCol="pred",
                                                              labels=labels)]), labels


def danh_gia(pred):
    ev = MulticlassClassificationEvaluator(labelCol="__y", predictionCol="prediction")
    return {"f1_macro": ev.setMetricName("f1").evaluate(pred), "accuracy": ev.setMetricName("accuracy").evaluate(pred)}


def ghi_run(ten, so_dong, metrics, uri, tham_so):
    mp = F.create_map(*[x for k, v in metrics.items() for x in (F.lit(k), F.lit(float(v)))])
    df = spark.range(1).select(F.lit(ten).alias("model_name"), F.lit(VER).alias("version"),
                               F.current_timestamp().alias("trained_at"), F.lit(int(so_dong)).cast("long").alias("train_rows"),
                               mp.cast("map<string,double>").alias("metrics"), F.lit(uri).alias("model_uri"),
                               F.lit(True).alias("is_active"), F.lit(tham_so).alias("params"))
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {GOLD}")
    if co_bang(RUNS):
        spark.sql(f"UPDATE {RUNS} SET is_active = false WHERE model_name = '{ten}' AND is_active")
        df.writeTo(RUNS).append()
    else:
        df.writeTo(RUNS).using("iceberg").create()
    bao(f"  {ten} v{VER}: {so_dong:,} dòng huấn luyện, " + ", ".join(f"{k}={v:.3f}" for k, v in metrics.items()))


def active(ten):
    """(version, uri, trained_at) của bản active, hoặc None."""
    if not co_bang(RUNS):
        return None
    r = spark.table(RUNS).where(f"model_name = '{ten}' AND is_active").orderBy(F.desc("trained_at")).first()
    return (r["version"], r["model_uri"], r["trained_at"]) if r else None


# Tuổi tối đa (ngày) của bản active trước khi tự học lại; None = không tự học lại (dữ liệu huấn luyện tĩnh).
TUOI = {"m1-lr": None, "m2-lr": None, "m3-lr": None, "m4-lda": None, "m5-gbt": 7, "m6-als": 0}


def can_huan_luyen(ten):
    a = active(ten)
    if args.huan_luyen or a is None:
        return True
    if TUOI[ten] is None:
        return False
    tuoi = (datetime.now(timezone.utc) - a[2].replace(tzinfo=timezone.utc)).total_seconds() / 86400
    return tuoi >= TUOI[ten]


def can_bang(df, label, moi_lop, seed=42):
    """Lấy tối đa moi_lop dòng mỗi lớp (cân bằng lớp, data_design/03 §6)."""
    dem = {r[label]: r["n"] for r in df.groupBy(label).agg(F.count("*").alias("n")).collect()}
    ty_le = {k: min(1.0, moi_lop * 1.1 / n) for k, n in dem.items() if n}
    return df.sampleBy(label, ty_le, seed)


def huan_luyen_van_ban(ten, train, test, label, so_dac_trung, reg):
    train = train.cache()
    n = train.count()
    model, labels = them_nhan(pipeline_van_ban(label, so_dac_trung, reg).fit(train))
    metrics = danh_gia(model.transform(test))
    metrics["n_classes"] = len(labels)
    uri = f"{MODELS}/{ten}/{VER}"
    model.write().overwrite().save(uri)
    ghi_run(ten, n, metrics, uri, f"hashing={so_dac_trung}x2 (1-gram + 2-gram), idf, lr reg={reg}")
    train.unpersist()


# ------------------------------------------------------------------ huấn luyện
def train_m1():
    d = spark.table(f"{GOLD}.ml__review_training").where("text IS NOT NULL AND length(text) >= 10")
    tr = can_bang(d.where("split = 'train'"), "label", 60000)
    te = d.where("split = 'test'").sample(0.05, seed=7).limit(30000)
    huan_luyen_van_ban("m1-lr", tr, te, "label", 1 << 18, 0.02)


def train_m2():
    d = spark.table(f"{GOLD}.ml__ticket_training").where("text IS NOT NULL")
    huan_luyen_van_ban("m2-lr", d.where("split <> 'test'"), d.where("split = 'test'"), "intent", 1 << 16, 0.005)


def train_m3():
    d = spark.table(f"{GOLD}.ml__category_training").where("title IS NOT NULL").withColumnRenamed("title", "text")
    tr = can_bang(d.where("split = 'train'"), "category_l1", 8000)
    te = d.where("split = 'test'").limit(20000)
    huan_luyen_van_ban("m3-lr", tr, te, "category_l1", 1 << 17, 0.01)


def train_m4():
    """LDA trên review tiêu cực (1–2 sao, Amazon en) cho 10 danh mục nhiều review nhất → gold.cx__complaint_topics."""
    neg = (spark.table(f"{GOLD}.cx__review_sentiment")
           .where("source_system = 'amazon' AND rating <= 2 AND body IS NOT NULL AND category_l1 <> 'unknown'")
           .select("review_key", "category_l1", "rating", F.concat_ws(". ", "title", "body").alias("text")))
    top = [r["category_l1"] for r in neg.groupBy("category_l1").count().orderBy(F.desc("count")).limit(10).collect()]
    extra_sw = StopWordsRemover.loadDefaultStopWords("english") + [
        "product", "one", "would", "get", "got", "just", "like", "use", "used", "also", "even", "really", "item",
        "buy", "bought", "amazon", "it's", "i'm", "don't", "didn't", "doesn't", "can't", "won't", "isn't", "will"]
    out = []
    for cat in top:
        d = neg.where(F.col("category_l1") == cat).sample(0.5, seed=3).limit(15000)
        p = Pipeline(stages=[
            RegexTokenizer(inputCol="text", outputCol="__w", pattern=TOKEN, toLowercase=True, minTokenLength=3),
            StopWordsRemover(inputCol="__w", outputCol="__w2", stopWords=extra_sw),
            CountVectorizer(inputCol="__w2", outputCol="features", vocabSize=4000, minDF=10),
            LDA(k=5, maxIter=25, optimizer="online", seed=11, topicDistributionCol="__topic")]).fit(d)
        vocab, lda = p.stages[2].vocabulary, p.stages[3]
        terms = {r["topic"]: [vocab[i] for i in r["termIndices"]] for r in lda.describeTopics(10).collect()}
        scored = (p.transform(d).withColumn("__arr", vector_to_array("__topic"))
                  .withColumn("topic_id", F.expr("array_position(__arr, array_max(__arr)) - 1"))
                  .withColumn("__w8", F.expr("array_max(__arr)")))
        agg = (scored.groupBy("topic_id").agg(
            F.count("*").alias("n_reviews"),
            F.max_by("text", "__w8").alias("example_review"),
            F.avg("rating").alias("avg_rating")))
        for r in agg.collect():
            out.append((cat, int(r["topic_id"]), ", ".join(terms[r["topic_id"]]), int(r["n_reviews"]),
                        float(r["avg_rating"]), (r["example_review"] or "")[:600]))
    df = bang_nho(out, ["category_l1", "topic_id", "top_terms", "n_reviews", "avg_rating", "example_review"]) \
        .withColumn("model_version", F.lit(f"m4-lda-{VER}")).withColumn("_gold_ts", F.current_timestamp())
    df.writeTo(f"{GOLD}.cx__complaint_topics").using("iceberg").createOrReplace()
    ghi_run("m4-lda", neg.count(), {"n_categories": len(top), "k": 5}, f"{GOLD}.cx__complaint_topics",
            "LDA online k=5, vocab 4000, 15k review tiêu cực/danh mục")


# ------------------------------------------------------------------ M5: phiên có mua (GBT)
# Chỉ tín hiệu có TRƯỚC lúc mua. Bỏ n_events, n_page_views, duration_s (đếm cả checkout/thanh toán/purchase của chính
# phiên đó) và is_logged_in (mua bắt buộc đăng nhập): bản đầu 24/12 có các cột này cho AUC 0,999 = rò rỉ nhãn.
M5_SO = ["start_hour_local", "start_dow_local", "n_searches", "n_zero_result_searches", "n_items_viewed",
         "n_distinct_products_viewed", "avg_viewed_price_usd", "n_add_to_cart", "is_returning"]
M5_LOAI = ["market", "device_category", "traffic_source", "traffic_medium"]


def m5_dac_trung(df):
    for c in M5_SO:
        df = df.withColumn(c, F.coalesce(F.col(c).cast("double"), F.lit(0.0)))
    return df.withColumn("__y", F.col("label").cast("double"))


def m5_cham(model, ten):
    """Phiên 3 ngày gần nhất (theo ngày địa phương) → xác suất mua. Mô hình học trên tập đã giảm mẫu phiên không
    mua (1 : 4) nên xác suất cao hơn tỷ lệ thật: dùng để XẾP HẠNG phiên, không đọc như tỷ lệ."""
    f = spark.table(f"{GOLD}.ml__session_features")
    gan = f.agg(F.max("session_date_local")).first()[0]
    d = m5_dac_trung(f.where(F.col("session_date_local") >= F.date_sub(F.lit(gan), 2)))
    out = (model.transform(d).withColumn("__p", vector_to_array("probability"))
           .select("session_id", "market", "session_date_local", "device_category", "traffic_medium",
                   "n_items_viewed", "n_add_to_cart", F.col("__p")[1].cast("double").alias("p_purchase"),
                   F.col("label").alias("converted"), F.lit(ten).alias("model_version"),
                   F.current_timestamp().alias("_gold_ts")))
    out.writeTo(f"{GOLD}.ml__session_purchase_scores").using("iceberg").createOrReplace()
    bao(f"  M5: chấm {out.count():,} phiên từ {gan} lùi 2 ngày bằng {ten}")


def train_m5():
    d = m5_dac_trung(spark.table(f"{GOLD}.ml__session_features")).withColumn("__r", F.rand(5))
    te = d.where("__r >= 0.8")
    tr = d.where("__r < 0.8").sampleBy("__y", {0.0: 0.25, 1.0: 1.0}, 5).cache()
    n = tr.count()
    idx = [f"__i_{c}" for c in M5_LOAI]
    oh = [f"__o_{c}" for c in M5_LOAI]
    p = Pipeline(stages=[
        StringIndexer(inputCols=M5_LOAI, outputCols=idx, handleInvalid="keep"),
        OneHotEncoder(inputCols=idx, outputCols=oh, handleInvalid="keep"),
        VectorAssembler(inputCols=M5_SO + oh, outputCol="features", handleInvalid="keep"),
        GBTClassifier(labelCol="__y", featuresCol="features", maxIter=40, maxDepth=5, stepSize=0.1, seed=5)])
    model = p.fit(tr)
    pred = model.transform(te).cache()
    ev = BinaryClassificationEvaluator(labelCol="__y", rawPredictionCol="rawPrediction")
    metrics = {"auc": ev.setMetricName("areaUnderROC").evaluate(pred),
               "auc_pr": ev.setMetricName("areaUnderPR").evaluate(pred),
               "base_rate_test": pred.agg(F.avg("__y")).first()[0]}
    # tên đặc trưng từ metadata của VectorAssembler (đọc trên driver, không RDD)
    attrs = pred.schema["features"].metadata["ml_attr"]["attrs"]
    ten_dt = {a["idx"]: a["name"] for nhom in attrs.values() for a in nhom}
    imp = model.stages[-1].featureImportances.toArray()
    rows = sorted(((ten_dt.get(i, str(i)), float(v)) for i, v in enumerate(imp) if v > 0), key=lambda x: -x[1])
    bang_nho(rows, ["feature", "importance"]).withColumn("model_version", F.lit(f"m5-gbt-{VER}")) \
        .withColumn("_gold_ts", F.current_timestamp()) \
        .writeTo(f"{GOLD}.ml__m5_feature_importance").using("iceberg").createOrReplace()
    uri = f"{MODELS}/m5-gbt/{VER}"
    model.write().overwrite().save(uri)
    ghi_run("m5-gbt", n, metrics, uri, "GBT 40 cây sâu 5; train giảm mẫu không mua 1:4; test 20% phân bố thật")
    pred.unpersist()
    tr.unpersist()
    m5_cham(model, f"m5-gbt-{VER}")


def score_m5():
    a = active("m5-gbt")
    if not a:
        bao("  m5-gbt: chưa có bản active, bỏ qua chấm")
        return
    m5_cham(PipelineModel._from_java(spark._jvm.org.apache.spark.ml.PipelineModel.load(a[1])), f"m5-gbt-{a[0]}")


# ------------------------------------------------------------------ M6: gợi ý sản phẩm (ALS implicit)
def als(rank=32):
    return ALS(userCol="u", itemCol="i", ratingCol="w", implicitPrefs=True, rank=rank, regParam=0.05, alpha=10.0,
               maxIter=10, coldStartStrategy="drop", seed=13)


def top_k_khong_trung(rec, da_co, k):
    """rec: (u, recommendations array<struct<i, rating>>) → top k sản phẩm không nằm trong da_co (u, i)."""
    e = rec.select("u", F.posexplode("recommendations").alias("__pos", "__r")) \
        .select("u", "__pos", F.col("__r.i").alias("i"), F.col("__r.rating").alias("score"))
    e = e.join(da_co.select("u", "i"), ["u", "i"], "left_anti")
    w = Window.partitionBy("u").orderBy("__pos")
    return e.withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= k)


def train_m6():
    it = spark.table(f"{GOLD}.reco__interactions").where("weight > 0")
    # chỉ khách có >= 2 sản phẩm (khách 1 sản phẩm như phần lớn Olist không học được gì cho ALS)
    nk = it.groupBy("customer_key").agg(F.count("*").alias("__n"))
    it = it.join(nk.where("__n >= 2"), "customer_key")
    si_u = StringIndexer(inputCol="customer_key", outputCol="__u").fit(it)
    si_i = StringIndexer(inputCol="product_key", outputCol="__i").fit(it)
    d = (si_i.transform(si_u.transform(it))
         .select(F.col("__u").cast("int").alias("u"), F.col("__i").cast("int").alias("i"),
                 F.log1p("weight").cast("float").alias("w"), "customer_key", "product_key", "market",
                 "n_purchases", "__n")).cache()
    n = d.count()

    # Đánh giá: khách >= 5 sản phẩm, giấu ngẫu nhiên 20% sản phẩm của họ; precision@10 trên phần giấu,
    # so với gợi ý "bán chạy nhất chưa tương tác" (baseline phổ biến).
    w = Window.partitionBy("u").orderBy(F.rand(17))
    dd = d.withColumn("__k", F.row_number().over(w)).withColumn("__test", (F.col("__n") >= 5) & (F.col("__k") <= F.ceil(F.col("__n") * 0.2)))
    tr, te = dd.where("NOT __test"), dd.where("__test")
    m = als().fit(tr)
    users = te.select("u").distinct().cache()
    n_users = users.count()
    rec = top_k_khong_trung(m.recommendForUserSubset(users, 60), tr, 10)
    hit = rec.join(te.select("u", "i"), ["u", "i"]).groupBy("u").count()
    p10 = (users.join(hit, "u", "left").agg(F.avg(F.coalesce("count", F.lit(0)) / 10.0)).first()[0]) or 0.0
    pho_bien = tr.groupBy("i").agg(F.sum("w").alias("__s")).orderBy(F.desc("__s")).limit(60) \
        .withColumn("__pos", F.row_number().over(Window.orderBy(F.desc("__s"))))
    base = (users.crossJoin(pho_bien.select("i", "__pos")).join(tr.select("u", "i"), ["u", "i"], "left_anti")
            .withColumn("rank", F.row_number().over(Window.partitionBy("u").orderBy("__pos"))).where("rank <= 10"))
    bh = base.join(te.select("u", "i"), ["u", "i"]).groupBy("u").count()
    p10_base = (users.join(bh, "u", "left").agg(F.avg(F.coalesce("count", F.lit(0)) / 10.0)).first()[0]) or 0.0
    users.unpersist()

    # Mô hình cuối trên toàn bộ tương tác
    m = als().fit(d)
    ver = f"m6-als-{VER}"
    kh = d.groupBy("u").agg(F.first("customer_key").alias("customer_key"), F.first("market").alias("market"))
    sp_ = d.select("i", "product_key").distinct()
    da_mua = d.where("n_purchases > 0")
    top = (top_k_khong_trung(m.recommendForAllUsers(40), da_mua, 10)
           .join(kh, "u").join(sp_, "i")
           .select("customer_key", "market", "rank", "product_key", F.col("score").cast("double").alias("score"),
                   F.lit(ver).alias("model_version"), F.current_timestamp().alias("_gold_ts")))
    top.writeTo(f"{GOLD}.reco__user_top_n").using("iceberg").createOrReplace()

    # Sản phẩm tương tự: cosine vector ALS, trong 2.000 sản phẩm nhiều tương tác nhất (2.000² cặp vừa 1 executor)
    hot = d.groupBy("i").agg(F.count("*").alias("__c")).orderBy(F.desc("__c")).limit(2000)
    f = (m.itemFactors.withColumnRenamed("id", "i").join(hot, "i")
         .withColumn("__nrm", F.expr("sqrt(aggregate(transform(features, x -> x * x), 0D, (a, x) -> a + x))")))
    a, b = f.alias("a"), f.alias("b")
    cap = (a.crossJoin(b).where(F.col("a.i") != F.col("b.i"))
           .select(F.col("a.i").alias("i"), F.col("b.i").alias("j"),
                   (F.expr("aggregate(zip_with(a.features, b.features, (x, y) -> x * y), 0D, (s, x) -> s + x)")
                    / (F.col("a.__nrm") * F.col("b.__nrm"))).alias("score")))
    cap = cap.withColumn("rank", F.row_number().over(Window.partitionBy("i").orderBy(F.desc("score")))).where("rank <= 10")
    sim = (cap.join(sp_, "i").join(sp_.withColumnRenamed("i", "j").withColumnRenamed("product_key", "similar_product_key"), "j")
           .select("product_key", "rank", "similar_product_key", F.col("score").cast("double").alias("score"),
                   F.lit(ver).alias("model_version"), F.current_timestamp().alias("_gold_ts")))
    sim.writeTo(f"{GOLD}.reco__item_similar").using("iceberg").createOrReplace()

    uri = f"{MODELS}/m6-als/{VER}"
    m.write().overwrite().save(uri)
    ghi_run("m6-als", n, {"precision_at_10": p10, "precision_at_10_popular": p10_base, "eval_users": n_users,
                          "n_users": kh.count()},
            uri, "ALS implicit rank 32, reg 0.05, alpha 10, w = log1p(trọng số); khách >= 2 sản phẩm; "
                 "đánh giá giấu 20% sản phẩm của khách >= 5 sản phẩm")
    d.unpersist()


# ------------------------------------------------------------------ chấm điểm
def tai(ten):
    a = active(ten)
    if not a:
        bao(f"  {ten}: chưa có bản active, bỏ qua chấm")
        return None, None, None
    # Nạp bằng JVM: PipelineModel.load của PySpark đọc metadata bằng sc.textFile().first() = RDD Python trên executor
    # (Python 3.10 ≠ driver 3.12 ⇒ PYTHON_VERSION_MISMATCH).
    m = PipelineModel._from_java(spark._jvm.org.apache.spark.ml.PipelineModel.load(a[1]))
    # Bỏ StringIndexer khi chấm (nó đòi cột nhãn); nhãn lấy từ chính stage đó, IndexToString ở cuối đã mang sẵn.
    si = [st for st in m.stages if isinstance(st, StringIndexerModel)][0]
    return PipelineModel(stages=[st for st in m.stages if st is not si]), f"{ten}-{a[0]}", si.labels


def xac_suat(df, labels, ten_lop):
    i = labels.index(ten_lop) if ten_lop in labels else None
    return F.col("__p")[i] if i is not None else F.lit(0.0)


def merge(bang, khoa, df, cot):
    """MERGE các cột cot của df vào silver theo khoá, ghi lại _silver_ts.
    Nguồn ghi ra bảng tạm trước: MERGE copy-on-write của Iceberg không nhận nguồn chứa biểu thức không tất định (UDF
    của mô hình ML, tính từ chính bảng đích). Bảng tạm bỏ sau khi MERGE (DROP thường, không PURGE: Lakekeeper)."""
    tam = t(f"_tam_ml__{bang}")
    df.select(khoa, *cot).writeTo(tam).using("iceberg").createOrReplace()
    set_ = ", ".join(f"t.{c} = s.{c}" for c in cot)
    # MERGE không nhận current_timestamp (không tất định): dùng hằng thời điểm (UTC, session timezone UTC)
    luc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    sp().sql(f"MERGE INTO {t(bang)} t USING {tam} s ON t.{khoa} = s.{khoa} "
             f"WHEN MATCHED THEN UPDATE SET {set_}, t._silver_ts = TIMESTAMP '{luc}'")
    sp().sql(f"DROP TABLE IF EXISTS {tam}")


def score_m1_reviews():
    m, ten, labels = tai("m1-lr")
    if not m:
        return
    r = (spark.table(t("ecom__reviews"))
         .where((f"coalesce(sentiment_model, '') <> '{ten}'" if args.cham_lai
                 else "coalesce(sentiment_model, '') NOT LIKE 'm1-lr-%'")
                + " AND language = 'en' AND coalesce(body, title) IS NOT NULL")
         .select("review_key", "rating", F.concat_ws(". ", "title", "body").alias("text")))
    n = r.count()
    if not n:
        bao("  M1 review: không có review mới")
        return
    p = m.transform(r).withColumn("__p", vector_to_array("probability"))
    out = p.select(
        "review_key", F.col("pred").alias("sentiment_label"),
        (xac_suat(p, labels, "positive") - xac_suat(p, labels, "negative")).cast("double").alias("sentiment_score"),
        F.lit(ten).alias("sentiment_model"),
        (((F.col("rating") >= 4) & (F.col("pred") == "negative")) |
         ((F.col("rating") <= 2) & (F.col("pred") == "positive"))).alias("is_rating_text_mismatch"))
    merge("ecom__reviews", "review_key", out,
          ["sentiment_label", "sentiment_score", "sentiment_model", "is_rating_text_mismatch"])
    bao(f"  M1 review: chấm {n:,} review en bằng {ten}")


# Từ điển cảm xúc tiếng Bồ Đào Nha tối giản (đã bỏ dấu), đủ cho review Olist ngắn.
PT_POS = ("bom boa otimo otima excelente perfeito perfeita adorei amei gostei recomendo rapido rapida satisfeito "
          "satisfeita lindo linda maravilhoso maravilhosa top parabens qualidade certinho correto antes prazo "
          "obrigado obrigada super confiavel eficiente bonito bonita show feliz superou").split()
PT_NEG = ("ruim pessimo pessima horrivel nao nunca atraso atrasado atrasada defeito defeituoso quebrado quebrada "
          "errado errada faltando falta problema reclamacao devolver devolucao cancelar cancelado demora demorou "
          "insatisfeito insatisfeita decepcionado decepcionada enganado fraude lixo pior absurdo veio diferente").split()


def score_lexicon_pt():
    ten = "lexicon-pt-v1"
    r = (spark.table(t("ecom__reviews"))
         .where(f"language = 'pt' AND coalesce(sentiment_model, '') <> '{ten}'")
         .select("review_key", "rating", F.concat_ws(" ", "title", "body").alias("text")))
    if not r.limit(1).count():
        bao("  lexicon-pt: không có review mới")
        return
    lex = bang_nho([(w, 1) for w in PT_POS] + [(w, -1) for w in PT_NEG], ["w", "v"])
    acc = F.translate(F.lower(F.coalesce("text", F.lit(""))), "áàâãäéèêëíìîïóòôõöúùûüç", "aaaaaeeeeiiiiooooouuuuc")
    words = r.withColumn("w", F.explode_outer(F.split(acc, r"[^a-z]+"))).join(F.broadcast(lex), "w", "left")
    agg = words.groupBy("review_key", "rating").agg(F.sum(F.coalesce("v", F.lit(0))).alias("__s"),
                                                    F.count("v").alias("__n"))
    score = (F.col("__s") / (F.col("__n") + F.lit(1))).cast("double")
    lab = (F.when(F.col("__n") == 0, F.lit(None).cast("string"))
           .when(score >= 0.25, "positive").when(score <= -0.25, "negative").otherwise("neutral"))
    out = agg.select("review_key", lab.alias("sentiment_label"),
                     F.when(F.col("__n") > 0, score).alias("sentiment_score"), F.lit(ten).alias("sentiment_model"),
                     (((F.col("rating") >= 4) & (lab == "negative")) |
                      ((F.col("rating") <= 2) & (lab == "positive"))).alias("is_rating_text_mismatch"))
    merge("ecom__reviews", "review_key", out,
          ["sentiment_label", "sentiment_score", "sentiment_model", "is_rating_text_mismatch"])
    bao(f"  lexicon-pt: chấm {agg.count():,} review pt (review không có từ nào trong từ điển: nhãn NULL)")


def score_tickets():
    m2, ten2, _ = tai("m2-lr")
    m1, ten1, labels1 = tai("m1-lr")
    if not m2:
        return
    tk = (spark.table(t("ecom__support_tickets"))
          .where(f"text IS NOT NULL AND coalesce(intent_model, '') <> '{ten2}'").select("ticket_key", "text"))
    n = tk.count()
    if not n:
        bao("  M2 ticket: không có ticket mới")
        return
    g = (spark.table(t("ecom__support_kb")).groupBy("intent").agg(F.max("intent_group").alias("intent_group")))
    p2 = (m2.transform(tk).withColumn("__p", vector_to_array("probability"))
          .select("ticket_key", "text", F.col("pred").alias("intent_pred"),
                  F.expr("array_max(__p)").cast("double").alias("intent_confidence")))
    p2 = p2.join(F.broadcast(g.withColumnRenamed("intent", "intent_pred")), "intent_pred", "left")
    cot = ["intent_pred", "intent_confidence", "intent_model", "intent_group"]
    out = p2.withColumn("intent_model", F.lit(ten2))
    if m1:
        labels = labels1
        out = (m1.transform(out.withColumnRenamed("intent_group", "__ig").withColumnRenamed("intent_pred", "__ip"))
               .withColumn("__p", vector_to_array("probability"))
               .withColumnRenamed("__ig", "intent_group").withColumnRenamed("__ip", "intent_pred"))
        out = out.withColumn("sentiment_label", F.col("pred")).withColumn(
            "sentiment_score", (xac_suat(out, labels, "positive") - xac_suat(out, labels, "negative")).cast("double"))
        cot += ["sentiment_label", "sentiment_score"]
    merge("ecom__support_tickets", "ticket_key", out.select("ticket_key", *cot), cot)
    bao(f"  M2 ticket: chấm {n:,} ticket bằng {ten2}" + (f", cảm xúc bằng {ten1}" if m1 else ""))


def score_m3_uci():
    """MẶC ĐỊNH TẮT (--ap-m3). Kiểm tay 24/12/2026 trên 25 mẫu: phần lớn sai (ghế, lọ đường, chuông gió → books_media_music):
    M3 học tiêu đề Amazon (nhiều sách), mô tả hàng sỉ UCI viết hoa, ngắn, lệch miền. Cần dữ liệu huấn luyện gần UCI
    hoặc mở rộng luật từ khoá trước khi bật.
    Sản phẩm UCI mà luật từ khoá không gán được (và các sản phẩm mô hình đã gán): đoán lại hết mỗi lượt (vài nghìn),
    chỉ MERGE dòng đổi nhãn. Bảng ecom__product_category_pred để job UCI giữ nhãn mô hình khi dựng lại sản phẩm."""
    m, ten, _ = tai("m3-lr")
    if not m:
        return
    nguong = 0.45
    cu = (spark.table(t("ecom__products"))
          .where("source_system = 'uci_retail' AND title IS NOT NULL "
                 "AND (category_l1 = 'unknown' OR mapping_method = 'model')")
          .select("product_key", F.col("title").alias("text"), F.col("category_l1").alias("__cu"),
                  F.coalesce("dq_flags", F.array().cast("array<string>")).alias("__f")))
    n = cu.count()
    if not n:
        bao("  M3 UCI: không có sản phẩm cần đoán")
        return
    p = (m.transform(cu).withColumn("__pa", vector_to_array("probability"))
         .withColumn("mapping_confidence", F.expr("array_max(__pa)").cast("double")))
    moi = F.when(F.col("mapping_confidence") >= nguong, F.col("pred")).otherwise(F.lit("unknown"))
    p = p.withColumn("category_l1", moi).cache()
    p.where("category_l1 <> 'unknown'").select("product_key", "category_l1", "mapping_confidence",
                                                F.lit(ten).alias("model"), F.current_timestamp().alias("_silver_ts")) \
        .writeTo(t("ecom__product_category_pred")).using("iceberg").createOrReplace()
    doi = p.where("category_l1 <> __cu").select(
        "product_key", "category_l1",
        F.when(F.col("category_l1") == "unknown", "keyword").otherwise("model").alias("mapping_method"),
        F.when(F.col("category_l1") == "unknown", F.array_union("__f", F.array(F.lit("R-META-03"))))
         .otherwise(F.array_remove("__f", "R-META-03")).alias("dq_flags")).cache()
    k_doi = doi.count()
    if k_doi:
        merge("ecom__products", "product_key", doi, ["category_l1", "mapping_method", "dq_flags"])
    # category_map của UCI tính lại theo sản phẩm (cùng khoá source_category = l1>l2 như job UCI)
    cm = (spark.table(t("ecom__products")).where("source_system = 'uci_retail'")
          .groupBy("category_l1", "category_l2").agg(F.count("*").alias("n_products"),
                                                     F.max("mapping_method").alias("mapping_method"))
          .select(F.lit("uci_retail").alias("source_system"), F.lit("UK").alias("market"),
                  F.concat_ws(">", "category_l1", "category_l2").alias("source_category"),
                  "category_l1", "category_l2", "mapping_method",
                  F.when(F.col("category_l1") == "unknown", 0.0).when(F.col("mapping_method") == "model", nguong)
                   .otherwise(0.6).alias("mapping_confidence"), "n_products",
                  F.array().cast("array<string>").alias("dq_flags"), F.lit(None).cast("timestamp").alias("_ingest_ts"),
                  F.lit(f"rule:uci_keywords+{ten}").alias("_source"), F.lit(None).cast("string").alias("_batch_id"),
                  F.current_timestamp().alias("_silver_ts")))
    sp().sql(f"DELETE FROM {t('ecom__category_map')} WHERE source_system = 'uci_retail'")
    cm.select(*spark.table(t("ecom__category_map")).columns).writeTo(t("ecom__category_map")).append()
    k = p.where("category_l1 <> 'unknown'").count()
    bao(f"  M3 UCI: {n:,} sản phẩm cần đoán, gán được {k:,} (xác suất ≥ {nguong}), đổi nhãn {k_doi:,} bằng {ten}")


# ------------------------------------------------------------------ chạy
da_hoc = set()
if args.phan in ("all", "train"):
    bao("Huấn luyện")
    for ten, f in (("m1-lr", train_m1), ("m2-lr", train_m2), ("m3-lr", train_m3), ("m4-lda", train_m4),
                   ("m5-gbt", train_m5), ("m6-als", train_m6)):
        if can_huan_luyen(ten):
            f()
            da_hoc.add(ten)
        else:
            bao(f"  {ten}: đã có bản active, không huấn luyện lại" + (f" (< {TUOI[ten]} ngày)" if TUOI[ten] else ""))
if args.phan in ("all", "score"):
    bao("Chấm điểm")
    score_tickets()
    if args.ap_m3:
        score_m3_uci()
    else:
        bao("  M3 UCI: không áp (mặc định tắt, xem score_m3_uci)")
    score_lexicon_pt()
    score_m1_reviews()
    if "m5-gbt" not in da_hoc:
        score_m5()
print("== TÓM TẮT ecom_ml\n" + "\n".join(tom_tat))
