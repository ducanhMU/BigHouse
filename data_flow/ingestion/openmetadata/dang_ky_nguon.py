#!/usr/bin/env python3
"""Đăng ký DB nguồn vào OpenMetadata, quét metadata, gắn tag + custom property điều khiển luồng nạp (QĐ-003).

Trên server, root, trong /opt/lakehouse:
    python3 data_flow/ingestion/openmetadata/dang_ky_nguon.py            # mọi nguồn khai ở NGUON
    python3 data_flow/ingestion/openmetadata/dang_ky_nguon.py --ghi-de   # đặt lại tag/property theo file này

Mặc định bảng đã có tag Ingest.* thì giữ nguyên, vì sau lần đầu người vận hành chỉnh trên giao diện OpenMetadata.
Thêm nguồn mới: thêm một mục vào NGUON rồi chạy lại. Khoá của mục = tên DB trong PostgreSQL = `nifi_connection`.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "nifi_flows"))
from nifi_chung import E, ROOT, psql  # noqa: E402
sys.path.insert(0, os.path.join(ROOT, "infra", "openmetadata"))
from om_api import Om, q  # noqa: E402

OLIST = ("geolocation", "product_category_name_translation", "customers", "sellers", "products",
         "orders", "order_items", "order_payments", "order_reviews")
NGUON = {
    # Silver (ecom_silver__olist.py) đọc lô _batch_id mới nhất như ảnh đầy đủ của bảng => cả 9 bảng phải là FULL.
    "src-olist-db": dict(
        service="src_olist", schema="olist", mo_ta="Olist (BR) — DB nghiệp vụ nguồn, chỉ đọc",
        bang={t: dict(tag="Daily", ingest_mode="FULL", target_table=f"olist__{t}") for t in OLIST}),
    # Hourly (24/12/2026): dq__freshness đặt hạn 120 phút cho đơn, nạp hằng ngày thì đơn luôn trễ hạn và đối soát
    # purchase ↔ đơn lệch cả ngày. Tạo DB trước: python3 infra/postgres/tao_shop_db.py. Lùi 5 phút: updated_at đặt lúc ghi nhưng chỉ thấy lúc COMMIT,
    # đọc sát hiện tại thì giao dịch chưa commit sẽ bị mốc vượt qua và mất luôn.
    "src-shop-db": dict(
        service="src_shop", schema="shop", mo_ta="Nền tảng shop (VN, US) — generator ghi, ingestion chỉ đọc",
        bang={t: dict(tag="Hourly", ingest_mode="INCREMENTAL", increment_column="updated_at", target_table=f"shop__{t}",
                      fetch_filter="updated_at < now() - interval '5 minutes'")
              for t in ("customers", "products", "orders", "order_lines", "returns", "reviews")}),
}


def quyen_doc(db, schema):
    """User nifi_src: chỉ đọc, dùng chung cho NiFi và OpenMetadata."""
    pw = E.get("PG_NIFI_SRC_PASSWORD") or sys.exit("Thiếu PG_NIFI_SRC_PASSWORD trong .env — chạy `make env`.")
    psql(f"""DO $$BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='nifi_src') THEN CREATE ROLE nifi_src LOGIN; END IF; END$$;
ALTER ROLE nifi_src WITH LOGIN PASSWORD '{pw}' CONNECTION LIMIT 10;
GRANT CONNECT ON DATABASE "{db}" TO nifi_src;""", "postgres")
    psql(f"""GRANT USAGE ON SCHEMA {schema} TO nifi_src;
GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO nifi_src;
DO $$DECLARE o text; BEGIN
  SELECT nspowner::regrole::text INTO o FROM pg_namespace WHERE nspname='{schema}';
  EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA {schema} GRANT SELECT ON TABLES TO nifi_src', o);
END$$;""", db)
    print(f"  OK  user nifi_src chỉ đọc {db}.{schema}")


def dang_ky(om, db, n):
    svc = om.goi("PUT", "/services/databaseServices", {
        "name": n["service"], "displayName": db, "description": n["mo_ta"], "serviceType": "Postgres",
        "connection": {"config": {
            "type": "Postgres", "scheme": "postgresql+psycopg2", "username": "nifi_src",
            "authType": {"password": E["PG_NIFI_SRC_PASSWORD"]}, "hostPort": "postgres:5432",
            "database": db, "ingestAllDatabases": False}}})
    pipe = om.goi("PUT", "/services/ingestionPipelines", {
        "name": f"{n['service']}_metadata", "displayName": f"Quét metadata {db}", "pipelineType": "metadata",
        "service": {"id": svc["id"], "type": "databaseService"},
        "sourceConfig": {"config": {"type": "DatabaseMetadata", "markDeletedTables": True, "includeViews": False,
                                    "schemaFilterPattern": {"includes": [f"^{n['schema']}$"]}}},
        "airflowConfig": {"scheduleInterval": "30 2 * * *"}, "loggerLevel": "INFO"})
    print(f"  OK  service {n['service']} + pipeline quét hằng ngày 02:30 UTC")
    tt = om.chay_pipeline(pipe["id"], f"quét {db}")
    if tt != "success":
        sys.exit(f"  LỖI quét {db}: {tt} — xem log ở OpenMetadata → Settings → Services → {db} → Agents")


def gan_tag(om, db, n, ghi_de):
    dat = giu = 0
    for t, cau_hinh in n["bang"].items():
        fqn = f"{n['service']}.{db}.{n['schema']}.{t}"
        tb = om.goi("GET", f"/tables/name/{q(fqn)}?fields=tags,extension", bo_qua=(404,))
        if not tb:
            sys.exit(f"  LỖI OpenMetadata chưa có bảng {fqn}. Bảng có tồn tại ở nguồn không?")
        tags = [x for x in tb.get("tags") or []]
        if any(x["tagFQN"].startswith("Ingest.") for x in tags) and not ghi_de:
            giu += 1
            continue
        tags = [x for x in tags if not x["tagFQN"].startswith("Ingest.")]
        tags.append({"tagFQN": f"Ingest.{cau_hinh['tag']}", "source": "Classification", "labelType": "Manual", "state": "Confirmed"})
        ext = {**(tb.get("extension") or {}), "nifi_connection": db,
               **{k: v for k, v in cau_hinh.items() if k != "tag"}}
        om.va(f"/tables/{tb['id']}", [{"op": "add", "path": "/tags", "value": tags},
                                      {"op": "add", "path": "/extension", "value": ext}])
        dat += 1
    print(f"  OK  {n['service']}: gắn tag + property cho {dat} bảng, giữ nguyên {giu} bảng đã có tag")


def main():
    om = Om()
    for db, n in NGUON.items():
        print(f"== {db}")
        quyen_doc(db, n["schema"])
        dang_ky(om, db, n)
        gan_tag(om, db, n, "--ghi-de" in sys.argv[1:])
    print("Xong. Xem trên OpenMetadata: Explore → Tables → lọc Tag = Ingest.Daily")


if __name__ == "__main__":
    main()
