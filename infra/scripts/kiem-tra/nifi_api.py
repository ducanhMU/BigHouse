"""Client nhỏ cho REST API của NiFi 2.x (dùng cho script kiểm tra/POC, không cần thư viện ngoài).

Dùng: from nifi_api import NiFi;  nf = NiFi("https://127.0.0.1:8444", user, password)
"""
import json
import ssl
import time
import urllib.parse
import urllib.request

_CTX = ssl.create_default_context()
_CTX.check_hostname = False
_CTX.verify_mode = ssl.CERT_NONE   # NiFi dùng chứng chỉ tự ký


class NiFi:
    def __init__(self, base, user, password):
        self.base = base.rstrip("/") + "/nifi-api"
        data = urllib.parse.urlencode({"username": user, "password": password}).encode()
        req = urllib.request.Request(self.base + "/access/token", data=data, method="POST")
        self.token = urllib.request.urlopen(req, context=_CTX).read().decode()

    def call(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers={
            "Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
        try:
            raw = urllib.request.urlopen(req, context=_CTX).read().decode()
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{method} {path} -> HTTP {e.code}: {e.read().decode()[:500]}") from None
        return json.loads(raw) if raw else {}

    # ---- tiện ích
    def root_id(self):
        return self.call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]

    def bundle(self, kind, type_):
        key = "controllerServiceTypes" if kind == "cs" else "processorTypes"
        path = "/flow/controller-service-types" if kind == "cs" else "/flow/processor-types"
        for t in self.call("GET", path)[key]:
            if t["type"] == type_:
                return t["bundle"]
        raise KeyError(type_)

    def create_pg(self, parent, name, x=0, y=0):
        return self.call("POST", f"/process-groups/{parent}/process-groups", {
            "revision": {"version": 0}, "component": {"name": name, "position": {"x": x, "y": y}}})

    def create_cs(self, pg, type_, name, props=None):
        return self.call("POST", f"/process-groups/{pg}/controller-services", {
            "revision": {"version": 0},
            "component": {"type": type_, "bundle": self.bundle("cs", type_), "name": name,
                          "properties": props or {}}})

    def update_cs(self, cs, props):
        cur = self.call("GET", f"/controller-services/{cs['id']}")
        return self.call("PUT", f"/controller-services/{cs['id']}", {
            "revision": cur["revision"], "component": {"id": cs["id"], "properties": props}})

    def enable_cs(self, cs, state="ENABLED"):
        cur = self.call("GET", f"/controller-services/{cs['id']}")
        self.call("PUT", f"/controller-services/{cs['id']}/run-status",
                  {"revision": cur["revision"], "state": state})
        for _ in range(30):
            c = self.call("GET", f"/controller-services/{cs['id']}")["component"]
            if c["state"] == state:
                return c
            time.sleep(1)
        raise RuntimeError(f"{c['name']} không {state}: {c.get('validationErrors')}")

    def create_proc(self, pg, type_, name, props=None, auto_terminate=(), schedule=None, x=0, y=0):
        comp = {"type": type_, "bundle": self.bundle("proc", type_), "name": name,
                "position": {"x": x, "y": y},
                "config": {"properties": props or {}, "autoTerminatedRelationships": list(auto_terminate)}}
        if schedule:
            comp["config"]["schedulingPeriod"] = schedule
        return self.call("POST", f"/process-groups/{pg}/processors", {"revision": {"version": 0}, "component": comp})

    def connect(self, pg, src, dst, rels):
        return self.call("POST", f"/process-groups/{pg}/connections", {
            "revision": {"version": 0},
            "component": {"source": {"id": src["id"], "groupId": pg, "type": "PROCESSOR"},
                          "destination": {"id": dst["id"], "groupId": pg, "type": "PROCESSOR"},
                          "selectedRelationships": list(rels),
                          "backPressureObjectThreshold": 10000, "backPressureDataSizeThreshold": "1 GB"}})

    def run_proc(self, p, state="RUNNING"):
        cur = self.call("GET", f"/processors/{p['id']}")
        return self.call("PUT", f"/processors/{p['id']}/run-status", {"revision": cur["revision"], "state": state})

    def run_once(self, p):
        cur = self.call("GET", f"/processors/{p['id']}")
        return self.call("PUT", f"/processors/{p['id']}/run-status", {"revision": cur["revision"], "state": "RUN_ONCE"})
