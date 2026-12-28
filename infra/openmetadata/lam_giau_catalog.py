#!/usr/bin/env python3
"""Làm giàu catalog cho serving: quét lại lakehouse, nạp mô tả + lineage từ dbt, nối lineage nguồn → bronze → silver,
ghi mô tả cho bảng không qua dbt (nap_mo_ta.py).

Trên server, root, trong /opt/lakehouse (làm trước: DAG infra__dbt__openmetadata chạy xong một lần):
    python3 infra/openmetadata/lam_giau_catalog.py
    python3 infra/openmetadata/lam_giau_catalog.py --chi-lineage     # chỉ nối lineage, không quét lại

Chạy lại không tạo trùng. Sau lần đầu, quét lakehouse (03:00 UTC) và dbt (03:20 UTC) tự chạy hằng ngày;
chạy lại script khi có bảng silver/nguồn mới để nối thêm lineage.
"""
import sys

import nap_mo_ta
from om_api import Om, doc_env, q

SVC = "lakehouse_trino"
# Job Spark không tự báo lineage cho OpenMetadata => khai ở đây, theo DAG ecom__p0__olist_batch
SILVER = {
    "ecom__geolocation": ["olist__geolocation"],
    "ecom__category_map": ["olist__product_category_name_translation"],
    "ecom__customers": ["olist__customers"],
    "ecom__sellers": ["olist__sellers"],
    "ecom__products": ["olist__products"],
    "ecom__orders": ["olist__orders"],
    "ecom__order_items": ["olist__order_items"],
    "ecom__payments": ["olist__order_payments"],
    "ecom__reviews": ["olist__order_reviews"],
}


def quet(om, env):
    svc = om.goi("GET", f"/services/databaseServices/name/{SVC}")
    p = om.goi("GET", f"/services/ingestionPipelines/name/{q(SVC + '.' + SVC + '_metadata')}")
    tt = om.chay_pipeline(p["id"], "quét bảng bronze/silver/gold")
    print(f"  {'OK ' if tt == 'success' else 'LỖI'}  quét lakehouse: {tt}")
    dbt = om.goi("PUT", "/services/ingestionPipelines", {
        "name": f"{SVC}_dbt", "displayName": "Mô tả + lineage từ dbt", "pipelineType": "dbt",
        "service": {"id": svc["id"], "type": "databaseService"},
        "sourceConfig": {"config": {
            "type": "DBT", "dbtUpdateDescriptions": True, "includeTags": False,
            "dbtConfigSource": {
                "dbtConfigType": "s3",
                "dbtSecurityConfig": {"awsAccessKeyId": "openmetadata", "awsSecretAccessKey": env["S3_OPENMETADATA_SECRET"],
                                      "awsRegion": env.get("S3_REGION", "us-east-1"),
                                      "endPointURL": "http://object-storage:9000"},
                "dbtPrefixConfig": {"dbtBucketName": "warehouse", "dbtObjectPrefix": "dbt-artifacts"}}}},
        "airflowConfig": {"scheduleInterval": "20 3 * * *"}, "loggerLevel": "INFO"})
    tt2 = om.chay_pipeline(dbt["id"], "đọc kết quả dbt")
    print(f"  {'OK ' if tt2 == 'success' else 'LỖI'}  dbt: {tt2}")
    return tt == tt2 == "success"


def lineage(om):
    co = {}

    def bang(fqn):
        if fqn not in co:
            t = om.goi("GET", f"/tables/name/{q(fqn)}", bo_qua=(404,))
            co[fqn] = t and t["id"]
        return co[fqn]

    canh = [(f"{SVC}.iceberg.bronze.{b}", f"{SVC}.iceberg.silver.{s}", "Spark") for s, bs in SILVER.items() for b in bs]
    hits = om.goi("GET", "/search/query?q=" + q('tags.tagFQN:"Ingest.Daily"') + "&index=table_search_index&size=1000")
    for h in hits["hits"]["hits"]:
        s = h["_source"]
        dich = (s.get("extension") or {}).get("target_table") or f"{s['service']['name']}__{s['name']}"
        canh.append((s["fullyQualifiedName"], f"{SVC}.iceberg.bronze.{dich}", "NiFi"))
    n, thieu = 0, set()
    for a, b, cong_cu in canh:
        if not (bang(a) and bang(b)):
            thieu |= {x for x in (a, b) if not bang(x)}
            continue
        om.goi("PUT", "/lineage", {"edge": {
            "fromEntity": {"id": bang(a), "type": "table"}, "toEntity": {"id": bang(b), "type": "table"},
            "lineageDetails": {"source": "Manual", "description": f"Nạp bằng {cong_cu}"}}})
        n += 1
    print(f"  OK   lineage: {n} cạnh nguồn → bronze → silver")
    for x in sorted(thieu):
        print(f"  BỎ QUA  chưa có trên OpenMetadata: {x}")


def tong_ket(env):
    """Xem bằng đúng token của serving."""
    om = Om(env.get("OPENMETADATA_SERVING_BOT_TOKEN") or sys.exit("Thiếu token bot serving — chạy tao_bot.py trước."))
    for lop in ("bronze", "silver", "gold"):
        ds = om.goi("GET", f"/tables?databaseSchema={q(f'{SVC}.iceberg.{lop}')}&limit=200&fields=columns")["data"]
        mt = sum(bool((t.get("description") or "").strip()) for t in ds)
        cot = [c for t in ds for c in t["columns"]]
        print(f"  {lop:7} {len(ds):3} bảng, {mt} có mô tả; {sum(bool(c.get('description')) for c in cot)}/{len(cot)} cột có mô tả")


def main():
    om, env, ok = Om(), doc_env(), True
    if "--chi-lineage" not in sys.argv[1:]:
        print("1. Quét lakehouse và dbt")
        ok = quet(om, env)
    print("2. Lineage")
    lineage(om)
    print("3. Mô tả bảng không qua dbt (bronze, gold do Spark ghi)")
    nap_mo_ta.main()
    print("4. Serving đang thấy gì")
    tong_ket(env)
    if not ok:
        sys.exit("Có pipeline lỗi — xem log ở OpenMetadata → Settings → Services → Databases → Lakehouse (Trino) → Agents.")


if __name__ == "__main__":
    main()
