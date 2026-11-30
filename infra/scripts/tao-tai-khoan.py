#!/usr/bin/env python3
"""Cấp tài khoản cá nhân cho thành viên trên mọi hệ thống, theo docs/quy-tac-dung-chung.md §3.

    python3 infra/scripts/tao-tai-khoan.py thu_hien data_flow
    python3 infra/scripts/tao-tai-khoan.py xuan_kien serving
    python3 infra/scripts/tao-tai-khoan.py thu_hien data_flow --chi-in   # không ghi file vào home, chỉ in ra

Chạy trên server bằng người làm hạ tầng (có quyền docker; cần sudo để đặt file vào home người dùng).
Idempotent: chạy lại thì đặt lại mật khẩu mới cho mọi hệ thống và ghi đè file thông tin đăng nhập.
"""
import base64
import json
import os
import secrets
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "kiem-tra"))
from kiem_tra import E, compose, http, running  # noqa: E402

VAI_TRO = {
    #            Airflow   Superset  Grafana   OpenMetadata     PG
    "data_flow": ("Op",     "Alpha",  "Editor", "DataSteward",   "nifi_ro"),
    "serving":   ("Viewer", "Gamma",  "Editor", "DataConsumer",  "serving_rw"),
}

if len(sys.argv) < 3 or sys.argv[2] not in VAI_TRO:
    sys.exit(__doc__)
user, role = sys.argv[1], sys.argv[2]
assert user.replace("_", "").isalnum() and user.islower(), "tên user: chữ thường, số, gạch dưới"
af_role, ss_role, gf_role, om_role, pg_mode = VAI_TRO[role]
pw = secrets.token_hex(12) + "Aa1!"          # đủ điều kiện độ phức tạp của OpenMetadata
svcs = running()
out = []


def step(name, ok, note=""):
    print(f"  {'OK ' if ok else 'LỖI'} {name} {note}")


# ---- Trino: thêm vào secrets/trino-users.txt + groups.txt đã có trong repo
f = os.path.join(ROOT, "secrets", "trino-users.txt")
lines = [ln for ln in open(f).read().splitlines() if not ln.startswith(f"{user}:")]
lines.append(f"{user}:{pw}")
open(f, "w").write("\n".join(lines) + "\n")
code, o = compose("up", "-d", "--no-deps", "--force-recreate", "trino-auth-init")
step("Trino", code == 0, "(nạp sau ≤ 1 phút; nhóm theo infra/trino/etc/groups.txt)")
out.append(("Trino", "https://localhost:8443 (JDBC) · http://localhost:8080 (UI)", user))

# ---- Airflow
if "airflow-apiserver" in svcs:
    a = ("exec", "-T", "airflow-apiserver", "airflow", "users")
    code, o = compose(*a, "create", "-u", user, "-p", pw, "-r", af_role, "-f", user, "-l", "lakehouse",
                      "-e", f"{user}@lakehouse.local")
    if code != 0:
        compose(*a, "reset-password", "-u", user, "-p", pw)
    step("Airflow", True, af_role)
    out.append(("Airflow", "http://localhost:8081", f"{user} ({af_role})"))

# ---- Superset
if "superset" in svcs:
    code, o = compose("exec", "-T", "superset", "superset", "fab", "create-user", "--role", ss_role,
                      "--username", user, "--password", pw, "--firstname", user, "--lastname", "lakehouse",
                      "--email", f"{user}@lakehouse.local")
    if "already exist" in o.lower() or code != 0:
        compose("exec", "-T", "superset", "superset", "fab", "reset-password", "--username", user, "--password", pw)
    step("Superset", True, f"{ss_role} (thêm role sql_lab trên UI nếu cần SQL Lab)")
    out.append(("Superset", "http://localhost:8088", f"{user} ({ss_role})"))

# ---- Grafana
if "grafana" in svcs:
    auth = "Basic " + base64.b64encode(f"admin:{E['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()
    h = {"Authorization": auth}
    code, r = http("GET", f"http://127.0.0.1:3000/api/users/lookup?loginOrEmail={user}", headers=h)
    if code == 200:
        uid = r["id"]
        http("PUT", f"http://127.0.0.1:3000/api/admin/users/{uid}/password", {"password": pw}, headers=h)
    else:
        code, r = http("POST", "http://127.0.0.1:3000/api/admin/users",
                       {"name": user, "login": user, "email": f"{user}@lakehouse.local", "password": pw}, headers=h)
        uid = r["id"]
    code, _ = http("PATCH", f"http://127.0.0.1:3000/api/orgs/1/users/{uid}", {"role": gf_role}, headers=h)
    step("Grafana", code == 200, gf_role)
    out.append(("Grafana", "http://localhost:3000", f"{user} ({gf_role})"))

# ---- OpenMetadata
if "openmetadata" in svcs:
    b = base64.b64encode(E["OM_ADMIN_PASSWORD"].encode()).decode()
    _, r = http("POST", "http://127.0.0.1:8585/api/v1/users/login", {"email": "admin@open-metadata.org", "password": b})
    h = {"Authorization": f"Bearer {r['accessToken']}"}
    _, role_obj = http("GET", f"http://127.0.0.1:8585/api/v1/roles/name/{om_role}", headers=h)
    email = f"{user}@lakehouse.local"
    code, r = http("POST", "http://127.0.0.1:8585/api/v1/users", {
        "name": user, "email": email, "roles": [role_obj["id"]], "isBot": False,
        "createPasswordType": "ADMIN_CREATE", "password": pw, "confirmPassword": pw}, headers=h)
    if code >= 300:  # đã có: đặt lại mật khẩu
        code, r = http("PUT", "http://127.0.0.1:8585/api/v1/users/changePassword", {
            "username": user, "newPassword": pw, "confirmPassword": pw, "requestType": "USER"}, headers=h)
    step("OpenMetadata", code < 300, f"{om_role} — đăng nhập bằng email {email}")
    out.append(("OpenMetadata", "http://localhost:8585", f"{email} ({om_role})"))

# ---- PostgreSQL
if "postgres" in svcs:
    db = "nifi" if pg_mode == "nifi_ro" else "serving"
    grants = ("GRANT USAGE ON SCHEMA public TO {u}; GRANT SELECT ON ALL TABLES IN SCHEMA public TO {u};"
              if pg_mode == "nifi_ro" else
              "GRANT USAGE, CREATE ON SCHEMA public TO {u}; GRANT ALL ON ALL TABLES IN SCHEMA public TO {u};")
    sql = (f"SELECT 'CREATE ROLE {user} LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='{user}') \\gexec\n"
           f"ALTER ROLE {user} WITH LOGIN PASSWORD '{pw}' CONNECTION LIMIT 10;\n"
           f"GRANT CONNECT ON DATABASE {db} TO {user};\n")
    code1, o1 = compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "postgres", input_=sql)
    code2, o2 = compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", db,
                        "-c", grants.format(u=user))
    step("PostgreSQL", code1 == 0 and code2 == 0, f"DB {db} ({'chỉ đọc' if pg_mode == 'nifi_ro' else 'đọc/ghi'})")
    out.append(("PostgreSQL", f"localhost:5432/{db}", user))

# ---- Ghi file thông tin đăng nhập vào home người dùng
body = [f"# Tài khoản lakehouse của {user} (vai trò {role}). Mật khẩu chung cho mọi hệ thống dưới đây.",
        f"# Đổi mật khẩu: nhờ người làm hạ tầng chạy lại tao-tai-khoan.py. KHÔNG gửi file này qua chat.",
        f"MAT_KHAU={pw}", ""] + [f"{n:13} {url:55} {login}" for n, url, login in out]
text = "\n".join(body) + "\n"
if "--chi-in" in sys.argv:
    print("\n" + text)
else:
    p = subprocess.run(["sudo", "install", "-m", "600", "-o", user, "-g", user, "/dev/stdin",
                        f"/home/{user}/.lakehouse-credentials"], input=text, text=True, capture_output=True)
    print(f"\n  {'OK ' if p.returncode == 0 else 'LỖI'} ghi /home/{user}/.lakehouse-credentials {p.stderr.strip()}")
