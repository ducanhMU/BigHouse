"""Bảo trì bảng Iceberg: rewrite_data_files, expire_snapshots, remove_orphan_files."""
import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
p.add_argument("--namespaces", default="bronze,silver,gold")
p.add_argument("--snapshot-days", type=int, default=7)
p.add_argument("--orphan-days", type=int, default=3)
a = p.parse_args()

spark = SparkSession.builder.appName("iceberg_maintenance").getOrCreate()
now = datetime.now(timezone.utc)
snap_ts = (now - timedelta(days=a.snapshot_days)).strftime("%Y-%m-%d %H:%M:%S")
orphan_ts = (now - timedelta(days=a.orphan_days)).strftime("%Y-%m-%d %H:%M:%S")

failed = []
for ns in a.namespaces.split(","):
    for row in spark.sql(f"SHOW TABLES IN iceberg.{ns}").collect():
        t = f"{ns}.{row.tableName}"
        try:
            spark.sql(f"CALL iceberg.system.rewrite_data_files(table => '{t}', "
                      "options => map('partial-progress.enabled', 'true'))")
            spark.sql(f"CALL iceberg.system.expire_snapshots(table => '{t}', "
                      f"older_than => TIMESTAMP '{snap_ts}', retain_last => 10)")
            spark.sql(f"CALL iceberg.system.remove_orphan_files(table => '{t}', "
                      f"older_than => TIMESTAMP '{orphan_ts}')")
            print(f"OK   {t}")
        except Exception as e:  # một bảng lỗi không chặn bảng khác
            failed.append(t)
            print(f"LỖI {t}: {e}")

spark.stop()
if failed:
    raise SystemExit(f"Bảo trì lỗi {len(failed)} bảng: {failed}")
