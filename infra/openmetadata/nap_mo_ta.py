#!/usr/bin/env python3
"""Ghi mô tả bảng/cột cho các bảng KHÔNG qua dbt lên OpenMetadata, từ mo_ta_cot.py.

Bảng qua dbt (model gold, source silver, seed) lấy mô tả từ yml của dbt qua pipeline dbt của
OpenMetadata, script này không đụng tới.

Trên server, root, trong /opt/lakehouse (sau khi quét lakehouse đã thấy bảng):
    python3 infra/openmetadata/nap_mo_ta.py            # ghi
    python3 infra/openmetadata/nap_mo_ta.py --xem      # chỉ đếm, không ghi

Mô tả cột của các bảng này lấy mo_ta_cot.py làm chuẩn (ghi đè nếu khác). Mô tả bảng chỉ ghi
khi bảng chưa có mô tả, hoặc bảng có trong mo_ta_cot.BANG. Chạy lại không đổi gì nếu đã khớp.
"""
import sys

from mo_ta_cot import BANG, mo_ta
from om_api import Om, q

SVC = "lakehouse_trino"
# Bảng do Spark ghi thẳng (không có model dbt)
KHONG_QUA_DBT = {
    "silver": ["_checkpoint", "smoke"],
    "gold": ["cx__complaint_topics", "ml__model_runs", "ml__session_purchase_scores",
             "ml__m5_feature_importance", "reco__user_top_n", "reco__item_similar"],
}


def danh_sach(om):
    bronze = om.goi("GET", f"/tables?databaseSchema={q(SVC + '.iceberg.bronze')}&limit=300")["data"]
    out = [("bronze", t["name"]) for t in bronze]
    return out + [(lop, b) for lop, ds in KHONG_QUA_DBT.items() for b in ds]


def nap(om, lop, bang, xem):
    t = om.goi("GET", f"/tables/name/{q(f'{SVC}.iceberg.{lop}.{bang}')}?fields=columns", bo_qua=(404,))
    if not t:
        return "chua_co", 0, 0
    ops, thieu = [], 0
    mt_bang = BANG.get(f"{lop}.{bang}")
    if mt_bang and (t.get("description") or "").strip() != mt_bang:
        ops.append({"op": "add", "path": "/description", "value": mt_bang})
    for i, c in enumerate(t["columns"]):
        d = mo_ta(lop, bang, c["name"])
        if not d:
            thieu += 1
        elif (c.get("description") or "").strip() != d:
            ops.append({"op": "add", "path": f"/columns/{i}/description", "value": d})
    if ops and not xem:
        om.va(f"/tables/{t['id']}", ops)
    return "ok", len(ops), thieu


def main(xem=False):
    om = Om()
    tong, chua_co = 0, []
    for lop, bang in danh_sach(om):
        tt, n, thieu = nap(om, lop, bang, xem)
        if tt == "chua_co":
            chua_co.append(f"{lop}.{bang}")
            continue
        tong += n
        if n or thieu:
            print(f"  {lop}.{bang}: {n} thay đổi" + (f", {thieu} cột chưa có mô tả trong mo_ta_cot.py" if thieu else ""))
    print(f"  {'Sẽ ghi' if xem else 'Đã ghi'} {tong} mô tả")
    for x in chua_co:
        print(f"  BỎ QUA  OpenMetadata chưa thấy bảng {x} (chờ lần quét lakehouse kế tiếp)")


if __name__ == "__main__":
    main(xem="--xem" in sys.argv[1:])
