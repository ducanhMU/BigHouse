"""bronze.smoke -> silver.smoke: khử trùng theo khoá, MERGE (mẫu cho job silver thật)."""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("smoke_bronze_to_silver").getOrCreate()

src = spark.table("iceberg.bronze.smoke")
latest = Window.partitionBy("orderkey").orderBy(F.col("_ingest_ts").desc())
dedup = (
    src.withColumn("_rn", F.row_number().over(latest))
    .filter("_rn = 1")
    .select("orderkey", "custkey", "orderstatus", "totalprice", "orderdate", "_ingest_ts")
)
dedup.createOrReplaceTempView("src")

spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.smoke (
        orderkey BIGINT, custkey BIGINT, orderstatus STRING,
        totalprice DOUBLE, orderdate DATE, _ingest_ts TIMESTAMP
    ) USING iceberg
""")
spark.sql("""
    MERGE INTO iceberg.silver.smoke t
    USING src s ON t.orderkey = s.orderkey
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
print("silver.smoke rows:", spark.table("iceberg.silver.smoke").count())
spark.stop()
