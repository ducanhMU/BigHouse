#!/usr/bin/env python3
"""Kiểm hệ thống thông suốt (`make test`). Chỉ dùng thư viện chuẩn của Python.

Mỗi bài kiểm in OK / LỖI / BỎ QUA (service không chạy vì profile tắt).
Mã thoát 0 khi không có LỖI. Xem docs/thiet-ke-ha-tang-core.md §19.

    python3 infra/scripts/kiem-tra/kiem_tra.py            # mọi bài kiểm
    python3 infra/scripts/kiem-tra/kiem_tra.py trino kafka  # chỉ vài bài
"""
import base64
import http.cookiejar as cookiejar
import json
import os
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
sys.path.insert(0, os.path.dirname(__file__))


def load_env():
    env = {}
    with open(os.path.join(ROOT, ".env")) as f:
        for line in f:
            if "=" in line and not line.startswith("#"):
                k, v = line.rstrip("\n").split("=", 1)
                env[k] = v
    return env


E = load_env()
CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE
RESULTS = []


def sh(*args, input_=None, timeout=300):
    p = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, input=input_, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip()


def compose(*args, **kw):
    return sh("docker", "compose", *args, **kw)


def running():
    code, out = compose("ps", "--format", "{{.Service}}")
    return set(out.split()) if code == 0 else set()


def http(method, url, body=None, headers=None, opener=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        resp = (opener.open(req, timeout=timeout) if opener
                else urllib.request.urlopen(req, timeout=timeout, context=CTX))
        raw = resp.read().decode()
        return resp.status, (json.loads(raw) if raw[:1] in "[{" else raw)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:400]


def trino(sql, user="etl", pw_key="TRINO_ETL_PASSWORD"):
    return compose("exec", "-T", "-e", f"TRINO_PASSWORD={E[pw_key]}", "trino", "trino",
                   "--server", "https://localhost:8443", "--insecure", "--user", user, "--password",
                   "--execute", sql)


def check(name, needs=()):
    """Decorator: chạy bài kiểm nếu đủ service, ghi kết quả."""
    def wrap(fn):
        def run(svcs):
            missing = [s for s in needs if s not in svcs]
            if missing:
                RESULTS.append((name, "BỎ QUA", f"không chạy: {', '.join(missing)}"))
                print(f"  BỎ QUA  {name}  ({RESULTS[-1][2]})", flush=True)
                return
            try:
                msg = fn()
                RESULTS.append((name, "OK", msg or ""))
            except Exception as e:  # noqa: BLE001
                RESULTS.append((name, "LỖI", str(e)[:300]))
            print(f"  {RESULTS[-1][1]:7} {name}  {RESULTS[-1][2]}", flush=True)
        run.key = fn.__name__
        return run
    return wrap


# ------------------------------------------------------------------ các bài kiểm
@check("1. Container healthy, job init thoát 0")
def suc_khoe():
    code, out = compose("ps", "-a", "--format", "{{.Service}}|{{.State}}|{{.Status}}")
    bad, off = [], []
    jobs = ("-init", "-migrate", "-register")
    for line in out.splitlines():
        svc, state, status = line.split("|", 2)
        if state == "exited" and "Exited (0)" not in status:
            (bad if svc.endswith(jobs) else off).append(f"{svc}: {status}")
        if state == "running" and ("unhealthy" in status or "starting" in status):
            bad.append(f"{svc}: {status}")
        if state in ("restarting", "dead"):
            bad.append(f"{svc}: {state}")
    if bad:
        raise AssertionError("; ".join(bad))
    return f"{len(out.splitlines())} container" + (f"; đang tắt: {', '.join(s.split(':')[0] for s in off)}" if off else "")


@check("2. Tách quyền PostgreSQL", needs=("postgres",))
def postgres():
    code, _ = compose("exec", "-T", "-e", f"PGPASSWORD={E['PG_SUPERSET_PASSWORD']}", "postgres",
                      "psql", "-h", "localhost", "-U", "superset", "-d", "superset", "-tAc", "select 1")
    assert code == 0, "role superset không vào được DB của mình"
    code, _ = compose("exec", "-T", "-e", f"PGPASSWORD={E['PG_SUPERSET_PASSWORD']}", "postgres",
                      "psql", "-h", "localhost", "-U", "superset", "-d", "airflow", "-tAc", "select 1")
    assert code != 0, "role superset VÀO ĐƯỢC DB airflow (sai)"
    return "superset vào DB của mình, bị chặn ở DB airflow"


@check("3. Trino ↔ Lakekeeper ↔ object storage", needs=("trino", "lakekeeper"))
def trino_iceberg():
    code, out = trino("CREATE OR REPLACE TABLE iceberg.bronze.kiem_tra AS SELECT * FROM tpch.tiny.nation; "
                      "SELECT count(*) FROM iceberg.bronze.kiem_tra")
    assert code == 0 and '"25"' in out, out[-300:]
    code, out = trino("SELECT count(*) FROM iceberg.bronze.kiem_tra", "serving_user", "TRINO_SERVING_USER_PASSWORD")
    assert code != 0 and "Access Denied" in out, "serving_user đọc được bronze (sai)"
    trino("DROP TABLE iceberg.bronze.kiem_tra")
    return "ghi/đọc 25 dòng; serving_user bị chặn ở bronze"


@check("4. Lakekeeper thấy namespace", needs=("lakekeeper",))
def lakekeeper():
    code, cfg = http("GET", f"http://127.0.0.1:8181/catalog/v1/config?warehouse={E['LAKEKEEPER_WAREHOUSE']}")
    assert code == 200, cfg
    prefix = {**cfg.get("defaults", {}), **cfg.get("overrides", {})}["prefix"]
    code, ns = http("GET", f"http://127.0.0.1:8181/catalog/v1/{prefix}/namespaces")
    names = {n[0] for n in ns["namespaces"]}
    assert {"bronze", "silver", "gold"} <= names, names
    return f"namespace: {sorted(names)}"


@check("5. Airflow: DAG smoke (Trino → Spark → dbt)", needs=("airflow-scheduler", "spark-master", "trino"))
def airflow():
    a = ("exec", "-T", "airflow-scheduler", "airflow")
    code, out = compose(*a, "dags", "list-import-errors")
    assert "No data found" in out or code == 0 and "error" not in out.lower(), out[-300:]
    compose(*a, "dags", "unpause", "infra__smoke__lakehouse")
    run_id = f"kiem_tra__{int(time.time())}"
    code, out = compose(*a, "dags", "trigger", "infra__smoke__lakehouse", "-r", run_id)
    assert code == 0, out[-300:]
    state = "?"
    for _ in range(60):
        time.sleep(10)
        code, out = compose(*a, "dags", "list-runs", "infra__smoke__lakehouse", "-o", "json")
        line = next((ln for ln in out.splitlines() if ln.startswith("[")), "[]")
        runs = {r["run_id"]: r["state"] for r in json.loads(line)}
        state = runs.get(run_id, "?")
        if state in ("success", "failed"):
            break
    assert state == "success", f"DAG run {run_id}: {state}"
    return f"run {run_id}: success"


@check("6. Spark History thấy job smoke", needs=("spark-history",))
def spark_history():
    code, apps = http("GET", "http://127.0.0.1:18080/api/v1/applications?limit=50")
    names = {x["name"] for x in apps}
    assert "smoke_bronze_to_silver" in names, names
    return f"{len(apps)} ứng dụng"


@check("7. Kafka gửi/nhận", needs=("kafka",))
def kafka():
    kb = "/opt/kafka/bin"
    compose("exec", "-T", "kafka", f"{kb}/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
            "--create", "--if-not-exists", "--topic", "kiem-tra", "--partitions", "1")
    msg = f"kiem-tra-{int(time.time())}"
    code, out = compose("exec", "-T", "kafka", f"{kb}/kafka-console-producer.sh", "--bootstrap-server",
                        "localhost:9092", "--topic", "kiem-tra", input_=msg + "\n")
    assert code == 0, out
    code, out = compose("exec", "-T", "kafka", f"{kb}/kafka-console-consumer.sh", "--bootstrap-server",
                        "localhost:9092", "--topic", "kiem-tra", "--from-beginning", "--timeout-ms", "15000")
    compose("exec", "-T", "kafka", f"{kb}/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
            "--delete", "--topic", "kiem-tra")
    assert msg in out, out[-300:]
    return "gửi và nhận lại được 1 bản ghi"


@check("8. NiFi đăng nhập + nối tới đích", needs=("nifi",))
def nifi():
    from nifi_api import NiFi
    nf = NiFi("https://127.0.0.1:8444", E["NIFI_USERNAME"], E["NIFI_PASSWORD"])
    ver = nf.call("GET", "/flow/about")["about"]["version"]
    code, out = compose("exec", "-T", "nifi", "bash", "-c",
                        "for h in kafka:9092 lakekeeper:8181 postgres:5432 object-storage:9000 airflow-apiserver:8080; do "
                        "(exec 3<>/dev/tcp/${h%:*}/${h#*:}) 2>/dev/null || echo FAIL $h; done")
    assert "FAIL" not in out, out
    return f"NiFi {ver}; nối được Kafka, Lakekeeper, PG, storage, Airflow"


@check("9. Superset truy vấn gold qua Trino", needs=("superset", "trino"))
def superset():
    op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookiejar.CookieJar()))
    _, r = http("POST", "http://127.0.0.1:8088/api/v1/security/login",
                {"username": E["SUPERSET_ADMIN_USER"], "password": E["SUPERSET_ADMIN_PASSWORD"], "provider": "db"}, opener=op)
    h = {"Authorization": f"Bearer {r['access_token']}"}
    _, c = http("GET", "http://127.0.0.1:8088/api/v1/security/csrf_token/", headers=h, opener=op)
    h["X-CSRFToken"] = c["result"]
    code, r = http("POST", "http://127.0.0.1:8088/api/v1/sqllab/execute/",
                   {"database_id": 1, "sql": "SELECT count(*) AS n FROM gold.smoke_summary", "runAsync": False},
                   headers=h, opener=op)
    assert code == 200 and r["data"][0]["n"] > 0, r
    return f"gold.smoke_summary: {r['data'][0]['n']} dòng"


@check("10. OpenMetadata thấy bảng lakehouse", needs=("openmetadata",))
def openmetadata():
    pw = base64.b64encode(E["OM_ADMIN_PASSWORD"].encode()).decode()
    _, r = http("POST", "http://127.0.0.1:8585/api/v1/users/login", {"email": "admin@open-metadata.org", "password": pw})
    h = {"Authorization": f"Bearer {r['accessToken']}"}
    om = "http://127.0.0.1:8585/api/v1"

    def bang():
        _, t = http("GET", f"{om}/tables?service=lakehouse_trino&limit=100", headers=h)
        return [x["fullyQualifiedName"] for x in t.get("data", [])]

    fqns, ghi_chu = bang(), ""
    if not any(f.endswith("gold.smoke_summary") for f in fqns):
        # Lần dựng đầu: OM quét trước khi DAG smoke tạo bảng -> cho quét lại rồi chờ (tối đa ~5 phút)
        _, p = http("GET", f"{om}/services/ingestionPipelines/name/lakehouse_trino.lakehouse_trino_metadata", headers=h)
        http("POST", f"{om}/services/ingestionPipelines/trigger/{p['id']}", headers=h)
        ghi_chu = " (đã cho OM quét lại)"
        for _ in range(30):
            time.sleep(10)
            fqns = bang()
            if any(f.endswith("gold.smoke_summary") for f in fqns):
                break
    assert any(f.endswith("gold.smoke_summary") for f in fqns), fqns
    return f"{len(fqns)} bảng trong service lakehouse_trino{ghi_chu}"


@check("11. Giám sát: Prometheus target + log trong ES", needs=("prometheus", "elasticsearch"))
def giam_sat():
    _, r = http("GET", "http://127.0.0.1:9090/api/v1/targets")
    down = [f"{t['labels']['job']}" for t in r["data"]["activeTargets"] if t["health"] != "up"]
    running_svc = running()
    # target của service đang tắt (profile) thì không tính
    owner = {"airflow": "statsd-exporter", "spark-master": "spark-master", "spark-applications": "spark-master",
             "spark-worker": "spark-worker", "trino": "trino", "lakekeeper": "lakekeeper"}
    down = [j for j in down if owner.get(j, "") in running_svc or j not in owner]
    assert not down, f"target hỏng: {down}"
    code, out = compose("exec", "-T", "elasticsearch", "curl", "-s", "-u", f"elastic:{E['ELASTIC_PASSWORD']}",
                        "localhost:9200/logs-docker-*/_count?q=@timestamp:%3Enow-10m")
    n = json.loads(out)["count"]
    assert n > 0, "không có log 10 phút gần nhất"
    return f"{len(r['data']['activeTargets'])} target; {n} dòng log 10 phút qua"


ALL = [suc_khoe, postgres, trino_iceberg, lakekeeper, airflow, spark_history, kafka, nifi, superset, openmetadata, giam_sat]

if __name__ == "__main__":
    only = set(sys.argv[1:])
    svcs = running()
    print(f"Kiểm hệ thống ({len(svcs)} service đang chạy)")
    for t in ALL:
        if not only or t.key in only:
            t(svcs)
    errs = [r for r in RESULTS if r[1] == "LỖI"]
    print(f"\nTổng: {sum(r[1] == 'OK' for r in RESULTS)} OK, {len(errs)} LỖI, "
          f"{sum(r[1] == 'BỎ QUA' for r in RESULTS)} BỎ QUA")
    sys.exit(1 if errs else 0)
