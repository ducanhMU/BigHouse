#!/usr/bin/env python3
"""Tạo src-shop-db cho generator: DB, bảng (data_design/schemas/shop.sql), user shop_app chỉ đọc/ghi dữ liệu.

Trên server, root, trong /opt/lakehouse:  make env && python3 infra/postgres/tao_shop_db.py
Chạy lại không mất dữ liệu.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "infra", "scripts", "kiem-tra"))
from kiem_tra import E, compose  # noqa: E402

DB = "src-shop-db"


def psql(sql, db):
    code, out = compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", db, "-qAt",
                        input_=sql)
    if code != 0:
        sys.exit(f"LỖI ({db}): {out[-600:]}")
    return out.strip()


pw = E.get("SHOP_APP_PASSWORD") or sys.exit("Thiếu SHOP_APP_PASSWORD trong .env — chạy `make env`.")
psql(f"""SELECT 'CREATE ROLE shop_app LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'shop_app') \\gexec
ALTER ROLE shop_app WITH LOGIN PASSWORD '{pw}' CONNECTION LIMIT 20;
SELECT 'CREATE DATABASE "{DB}"' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '{DB}') \\gexec
REVOKE ALL ON DATABASE "{DB}" FROM PUBLIC;
GRANT CONNECT ON DATABASE "{DB}" TO shop_app;""", "postgres")
with open(os.path.join(ROOT, "data_flow", "data_design", "schemas", "shop.sql"), encoding="utf-8") as f:
    psql(f.read(), DB)
psql("""GRANT USAGE ON SCHEMA shop TO shop_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA shop TO shop_app;""", DB)
bang = psql("SELECT string_agg(tablename, ', ' ORDER BY tablename) FROM pg_tables WHERE schemaname = 'shop'", DB)
print(f"OK  {DB}: {bang}\nOK  user shop_app (mật khẩu: SHOP_APP_PASSWORD trong .env)")
