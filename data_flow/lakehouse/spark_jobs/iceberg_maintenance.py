"""Bảo trì bảng Iceberg: xoá sự kiện sống quá hạn, rewrite_data_files, expire_snapshots, remove_orphan_files.

Giữ sự kiện sống (VN/US do generator sinh liên tục) --giu-su-kien-ngay ngày để dữ liệu không phình mãi
trên server có hạn. Dữ liệu replay BR/UK (mốc 2010/2017) và đơn hàng không bị xoá.
"""
import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
p.add_argument("--namespaces", default="bronze,silver,gold")
p.add_argument("--snapshot-days", type=int, default=7)
p.add_argument("--orphan-days", type=int, default=3)
p.add_argument("--giu-su-kien-ngay", type=int, default=0, help="0 = không xoá")
a = p.parse_args()

spark = SparkSession.builder.appName("iceberg_maintenance").getOrCreate()
now = datetime.now(timezone.utc)
snap_ts = (now - timedelta(days=a.snapshot_days)).strftime("%Y-%m-%d %H:%M:%S")
orphan_ts = (now - timedelta(days=a.orphan_days)).strftime("%Y-%m-%d %H:%M:%S")

# bảng sự kiện sống -> cột thời gian để xét hạn (bronze dùng lúc nạp vì mọi cột dữ liệu là chuỗi)
SU_KIEN_SONG = {
    "bronze.web__ga4_events": "_ingest_ts",
    "silver.ecom__events": "event_ts",
    "silver.ecom__event_items": "event_ts",
    "silver.ecom__event_receipts": "_ingest_ts",
    "silver.ecom__sessions": "session_start_ts",
}

failed = []
if a.giu_su_kien_ngay > 0:
    han = (now - timedelta(days=a.giu_su_kien_ngay)).strftime("%Y-%m-%d %H:%M:%S")
    for t, cot in SU_KIEN_SONG.items():
        try:
            spark.sql(f"DELETE FROM iceberg.{t} WHERE market IN ('VN', 'US') AND {cot} < TIMESTAMP '{han}'")
            print(f"OK   xoá sự kiện sống trước {han} UTC: {t}")
        except Exception as e:
            failed.append(t)
            print(f"LỖI xoá {t}: {e}")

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
