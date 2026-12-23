"""Cấu hình, thời gian, băm cố định: dùng chung cho mọi chế độ."""
import csv
import hashlib
import json
import os
import random
import tempfile
import unicodedata
import uuid
import zlib
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import yaml

GOC = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
UTC = timezone.utc

TT = {  # thị trường: data_design/00 §2
    "BR": dict(tz="America/Sao_Paulo", tien="BRL", mien="br.globalmart.example", nguon="olist"),
    "UK": dict(tz="Europe/London", tien="GBP", mien="uk.globalmart.example", nguon="uci_retail"),
    "VN": dict(tz="Asia/Ho_Chi_Minh", tien="VND", mien="vn.globalmart.example", nguon="shop"),
    "US": dict(tz="America/New_York", tien="USD", mien="us.globalmart.example", nguon="shop"),
}
for _m in TT.values():
    _m["zi"] = ZoneInfo(_m["tz"])


def env(ten, mac_dinh=None, bat_buoc=False):
    v = os.environ.get(ten, mac_dinh)
    if bat_buoc and not v:
        raise SystemExit(f"Thiếu biến môi trường {ten}")
    return v


def doc_cau_hinh(duong=None):
    p = duong or env("GEN_CONFIG") or os.path.join(GOC, "config.yaml")
    with open(p, encoding="utf-8") as f:
        return yaml.safe_load(f)


def doc_seed(ten):
    """Seed dbt (data_flow/lakehouse/dbt/seeds), trong container mount ở /seeds."""
    d = env("GEN_SEEDS") or os.path.join(GOC, "..", "..", "lakehouse", "dbt", "seeds")
    with open(os.path.join(d, ten + ".csv"), encoding="utf-8") as f:
        return list(csv.DictReader(f))


# ---- thời gian: lưu nội bộ bằng epoch giây (float)
def iso(t, zi):
    """ISO-8601 có offset, chính xác tới mili giây, khớp tuyệt đối với micro(t)."""
    return datetime.fromtimestamp(round(t * 1000) / 1000, zi).isoformat(timespec="milliseconds")


def iso_utc(t):
    return iso(t, UTC).replace("+00:00", "Z")


def micro(t):
    return round(t * 1000) * 1000


def tu_chuoi(s, zi):
    """'2017-11-24 10:05:12' (giờ địa phương, không offset) -> epoch."""
    return datetime.fromisoformat(s.strip()).replace(tzinfo=zi).timestamp()


def nua_dem(d, zi):
    return datetime(d.year, d.month, d.day, tzinfo=zi).timestamp()


def ngay_cua(t, zi):
    return datetime.fromtimestamp(t, zi).date()


def cac_ngay(tu, den):
    d = tu
    while d <= den:
        yield d
        d += timedelta(days=1)


def ngay(s):
    return date.fromisoformat(str(s))


# ---- ngẫu nhiên có thể lặp lại
def rng(*khoa):
    return random.Random(":".join(map(str, khoa)))


def uuid_tu(r):
    return str(uuid.UUID(int=r.getrandbits(128), version=4))


def u(*khoa):
    """Số cố định trong [0, 1) theo khoá: quyết định vòng đời đơn mà không cần nhớ gì."""
    h = hashlib.blake2b(":".join(map(str, khoa)).encode(), digest_size=8).digest()
    return int.from_bytes(h, "big") / 2 ** 64


def crc(s):
    return zlib.crc32(str(s).encode())


def chon(r, tron):
    """tron: {giá trị: trọng số}"""
    k = list(tron)
    return r.choices(k, weights=[tron[x] for x in k])[0]


def bo_dau(s):
    s = s.replace("đ", "d").replace("Đ", "D")
    return "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")


def go_sai(r, s):
    """Lỗi gõ: đảo, bỏ, lặp một ký tự."""
    if len(s) < 4:
        return s
    i = r.randrange(1, len(s) - 1)
    k = r.random()
    if k < 0.4:
        return s[:i] + s[i + 1] + s[i] + s[i + 2:]
    if k < 0.7:
        return s[:i] + s[i + 1:]
    return s[:i] + s[i] + s[i:]


# ---- trạng thái trên đĩa (volume /state)
def thu_muc_trang_thai():
    d = env("GEN_STATE") or os.path.join(GOC, ".state")
    os.makedirs(d, exist_ok=True)
    return d


def ghi_json(duong, du_lieu):
    """Ghi nguyên tử: mất điện giữa chừng không để lại file dở."""
    d = os.path.dirname(duong)
    fd, tam = tempfile.mkstemp(dir=d, suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(du_lieu, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tam, duong)


def doc_json(duong, mac_dinh=None):
    try:
        with open(duong, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return mac_dinh


def json_gon(d):
    return json.dumps(d, ensure_ascii=False, separators=(",", ":"))
