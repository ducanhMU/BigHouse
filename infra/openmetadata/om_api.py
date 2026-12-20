"""Client nhỏ cho REST API OpenMetadata, chạy trên máy chủ (chỉ thư viện chuẩn). Đăng nhập admin bằng .env."""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.environ.get("LAKEHOUSE_ROOT") or os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
OM = "http://127.0.0.1:8585/api/v1"


def doc_env():
    env = {}
    with open(os.path.join(ROOT, ".env"), encoding="utf-8") as f:
        for ln in f:
            if "=" in ln and not ln.startswith("#"):
                k, v = ln.rstrip("\n").split("=", 1)
                env[k] = v
    return env


def q(s):
    return urllib.parse.quote(s, safe="")


class Om:
    def __init__(self, token=None):
        self.token = token
        if not token:
            pw = base64.b64encode(doc_env()["OM_ADMIN_PASSWORD"].encode()).decode()
            self.token = self.goi("POST", "/users/login", {"email": "admin@open-metadata.org", "password": pw})["accessToken"]

    def goi(self, method, path, body=None, loai="application/json", bo_qua=()):
        """Trả JSON. Mã HTTP nằm trong bo_qua -> trả None; lỗi khác -> RuntimeError."""
        h = {"Content-Type": loai}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(OM + path, method=method, headers=h,
                                     data=json.dumps(body).encode() if body is not None else None)
        try:
            raw = urllib.request.urlopen(req, timeout=90).read().decode()
        except urllib.error.HTTPError as e:
            if e.code in bo_qua:
                return None
            raise RuntimeError(f"{method} {path} -> HTTP {e.code}: {e.read().decode()[:400]}") from None
        except urllib.error.URLError as e:
            sys.exit(f"Không nối được OpenMetadata ({OM}): {e.reason}. Kiểm `docker compose ps openmetadata`.")
        return json.loads(raw) if raw[:1] in ("{", "[") else raw

    def va(self, path, ops):
        return self.goi("PATCH", path, ops, loai="application/json-patch+json")

    def chay_pipeline(self, pid, ten, cho=1500):
        """Deploy + chạy một ingestion pipeline, chờ kết quả. Trả trạng thái cuối (success / partialSuccess / failed)."""
        t0 = int(time.time() * 1000)
        self.goi("POST", f"/services/ingestionPipelines/deploy/{pid}")
        for i in range(20):     # Airflow của OM cần vài giây để thấy DAG mới
            time.sleep(6)
            try:
                self.goi("POST", f"/services/ingestionPipelines/trigger/{pid}")
                break
            except RuntimeError as e:
                loi = e
        else:
            raise RuntimeError(f"Không kích hoạt được pipeline {ten}: {loi}")
        print(f"  ...  đang chạy {ten}", flush=True)
        fqn = self.goi("GET", f"/services/ingestionPipelines/{pid}")["fullyQualifiedName"]
        while time.time() * 1000 - t0 < cho * 1000:
            time.sleep(8)
            r = self.goi("GET", f"/services/ingestionPipelines/{q(fqn)}/pipelineStatus"
                                f"?startTs={t0 - 5000}&endTs={int(time.time() * 1000) + 60000}&limit=5")
            xong = [s for s in (r or {}).get("data", []) if s.get("pipelineState") in ("success", "partialSuccess", "failed")]
            if xong:
                s = xong[0]
                for b in s.get("status") or []:
                    if b.get("errors"):
                        print(f"       {b.get('name')}: {b['errors']} lỗi — "
                              f"{str((b.get('failures') or [{}])[0].get('error'))[:300]}")
                return s["pipelineState"]
        return "hết thời gian chờ"
