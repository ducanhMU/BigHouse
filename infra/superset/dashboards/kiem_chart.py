#!/usr/bin/env python3
"""Chạy truy vấn của mọi chart trong các dashboard đánh số ("1. …" … "8. …"), báo chart lỗi/rỗng/chậm.
Chạy: make superset-dashboards (tự kiểm sau khi dựng) — hoặc thêm slug: … kiem_chart.py tong-quan
"""
import os, sys, json, time, requests
U="http://localhost:8088"; S=requests.Session()
t=S.post(U+"/api/v1/security/login",json={"username":os.environ["SUPERSET_ADMIN_USER"],"password":os.environ["SUPERSET_ADMIN_PASSWORD"],"provider":"db"}).json()["access_token"]
S.headers["Authorization"]="Bearer "+t
slugs=sys.argv[1:] or None
loi=0; n=0
for d in S.get(U+"/api/v1/dashboard/?q=(page_size:100)").json()["result"]:
    if d["slug"] in (None,) or (slugs and d["slug"] not in slugs) or not d["dashboard_title"][0].isdigit(): continue
    for c in S.get(U+f"/api/v1/dashboard/{d['id']}/charts").json()["result"]:
        n+=1; t0=time.time()
        r=S.get(U+f"/api/v1/chart/{c['id']}/data/?format=json&force=true")
        dt=time.time()-t0
        try:
            j=r.json(); res=j.get("result",[{}])[0]; rows=res.get("rowcount"); err=res.get("error") or (j.get("message") if r.status_code>=400 else None)
        except Exception as e:
            rows=None; err=r.text[:200]
        if r.status_code>=400 or err or not rows:
            loi+= 1 if (r.status_code>=400 or err) else 0
            print(f"{'LỖI' if (r.status_code>=400 or err) else 'RỖNG'} [{d['slug']}] {c['slice_name']} ({c['id']}): {r.status_code} {str(err)[:300]}")
        elif dt>10: print(f"CHẬM {dt:.0f}s [{d['slug']}] {c['slice_name']}")
print(f"== {n} chart, {loi} lỗi")
sys.exit(1 if loi else 0)
