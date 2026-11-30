"""Đăng ký lakehouse (Trino) vào OpenMetadata + pipeline quét metadata hằng ngày. Idempotent.

Chạy trong image openmetadata/ingestion (có sẵn python + requests). Gọi bởi job `openmetadata-register`.
"""
import base64
import os
import sys
import time

import requests

OM = "http://openmetadata:8585/api/v1"
SERVICE = "lakehouse_trino"


def login():
    pw = base64.b64encode(os.environ["OM_ADMIN_PASSWORD"].encode()).decode()
    r = requests.post(f"{OM}/users/login", json={"email": "admin@open-metadata.org", "password": pw}, timeout=30)
    r.raise_for_status()
    return r.json()["accessToken"]


H = {"Authorization": f"Bearer {login()}", "Content-Type": "application/json"}


def put(path, body, what):
    r = requests.put(f"{OM}{path}", json=body, headers=H, timeout=60)
    if r.status_code >= 300:
        sys.exit(f"LỖI {what}: HTTP {r.status_code} {r.text[:400]}")
    print(f"OK   {what}")
    return r.json()


svc = put("/services/databaseServices", {
    "name": SERVICE,
    "displayName": "Lakehouse (Trino)",
    "description": "Bảng Iceberg bronze/silver/gold qua Trino (user `openmetadata`, chỉ đọc).",
    "serviceType": "Trino",
    "connection": {"config": {
        "type": "Trino",
        "scheme": "trino",
        "hostPort": "trino:8443",
        "username": "openmetadata",
        "authType": {"password": os.environ["TRINO_OPENMETADATA_PASSWORD"]},
        "catalog": "iceberg",
        "connectionArguments": {"http_scheme": "https", "verify": False},
    }},
}, f"database service {SERVICE}")

pipe = put("/services/ingestionPipelines", {
    "name": f"{SERVICE}_metadata",
    "displayName": "Quét metadata lakehouse hằng ngày",
    "pipelineType": "metadata",
    "service": {"id": svc["id"], "type": "databaseService"},
    "sourceConfig": {"config": {
        "type": "DatabaseMetadata",
        "schemaFilterPattern": {"includes": ["^bronze$", "^silver$", "^gold$"]},
        "includeViews": True,
        "markDeletedTables": True,
    }},
    "airflowConfig": {"scheduleInterval": "0 3 * * *"},
    "loggerLevel": "INFO",
}, "pipeline quét metadata (03:00 UTC)")

r = requests.post(f"{OM}/services/ingestionPipelines/deploy/{pipe['id']}", headers=H, timeout=120)
print("deploy:", r.status_code, r.text[:200])
if os.environ.get("RUN_NOW", "1") == "1":
    time.sleep(5)
    r = requests.post(f"{OM}/services/ingestionPipelines/trigger/{pipe['id']}", headers=H, timeout=60)
    print("trigger:", r.status_code, r.text[:200])
print("openmetadata-register: xong")
