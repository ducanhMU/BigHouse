#!/usr/bin/env python3
"""Kiểm message của generator theo data_flow/data_design/schemas/ trước khi gửi vào Kafka / landing.

    pip install jsonschema
    python3 data_flow/sources/generator/kiem_message.py ga4 events.jsonl
    python3 data_flow/sources/generator/kiem_message.py status status.jsonl
    python3 data_flow/sources/generator/kiem_message.py ticket tickets.jsonl
    python3 data_flow/sources/generator/kiem_message.py manifest run-1.json
    <generator in ra stdout> | python3 data_flow/sources/generator/kiem_message.py ga4 -

Message bị chèn lỗi có chủ đích (S-NOID, S-BADNAME…) sẽ báo SAI: đúng ý đồ. Kiểm với kịch bản lỗi tắt thì phải 0 SAI.
"""
import collections
import json
import os
import re
import sys
from datetime import datetime

try:
    from jsonschema import Draft202012Validator
except ImportError:
    sys.exit("Thiếu thư viện: pip install jsonschema")

SCHEMA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data_design", "schemas")
LOAI = {"ga4": "web.ga4.events.v1.json", "status": "shop.oms.order_status.v1.json",
        "ticket": "support.tickets.v1.json", "manifest": "generator.manifest.v1.json"}
TIEN = {"BR": "BRL", "UK": "GBP", "VN": "VND", "US": "USD"}
KHACH = {"BR": "olist:", "UK": "uci_retail:", "VN": "shop:VN-C-", "US": "shop:US-C-"}
SAU = {None: {"pending"}, "pending": {"paid", "shipped", "canceled"}, "paid": {"shipped", "canceled"},
       "shipped": {"delivered"}, "delivered": {"returned"}, "canceled": set(), "returned": set()}
CAN_THAM_SO = {"session_start": ["page_location"], "page_view": ["page_location"], "search": ["search_term", "n_results"],
               "view_item_list": ["item_list_name"], "add_payment_info": ["payment_type"]}
CAN_VALUE = {"view_item", "add_to_cart", "remove_from_cart", "begin_checkout", "add_payment_info", "purchase"}


def gio(s):
    """datetime có múi giờ; None nếu thiếu offset hoặc sai dạng."""
    try:
        m = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d{1,6})?(Z|[+-]\d\d:\d\d)", s)
        return datetime.fromisoformat(m[1] + (m[2] or ".0").ljust(7, "0") + m[3].replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def kiem_gio(m, cot):
    return [f"{c}: cần ISO-8601 có offset, đang là {m[c]!r}" for c in cot if m.get(c) is not None and not gio(m[c])]


def ga4(m, _):
    loi = kiem_gio(m, ("event_ts", "sent_ts", "sent_sim_ts"))
    t = gio(m["event_ts"])
    if t and abs(t.timestamp() - m["event_timestamp"] / 1e6) > 0.001:
        loi.append("event_timestamp (micro giây) không cùng thời điểm với event_ts")
    p = {x["key"]: x["value"] for x in m["event_params"]}
    if len(p) != len(m["event_params"]):
        loi.append("event_params có key lặp")
    if not isinstance(p["ga_session_id"].get("int_value"), int):
        loi.append("ga_session_id phải nằm ở int_value")
    loi += [f"{m['event_name']} thiếu event_params.{k}" for k in CAN_THAM_SO.get(m["event_name"], []) if k not in p]
    if m.get("user_id") and not m["user_id"].startswith(KHACH[m["market"]]):
        loi.append(f"user_id của {m['market']} phải bắt đầu bằng {KHACH[m['market']]}")
    e, it = m.get("ecommerce") or {}, m.get("items") or []
    if m["event_name"] in CAN_VALUE:
        if "value" not in e:
            loi.append("thiếu ecommerce.value")
        elif abs(e["value"] - sum(x.get("price", 0) * x.get("quantity", 1) for x in it)) > 0.01:
            loi.append("ecommerce.value khác tổng price × quantity của items (không gồm phí vận chuyển)")
    if e.get("currency", TIEN[m["market"]]) != TIEN[m["market"]]:
        loi.append(f"currency của {m['market']} phải là {TIEN[m['market']]}")
    if m["market"] == "VN" and any(x.get("price", 0) % 1 for x in it):
        loi.append("giá VND không có số lẻ")
    if m["market"] in ("BR", "UK") and not m.get("sent_sim_ts"):
        loi.append("chế độ replay phải có sent_sim_ts")
    if m["event_name"] == "purchase" and ":" in e["transaction_id"]:
        loi.append("transaction_id là mã đơn gốc, không có tiền tố nguồn")
    return loi


def status(m, nho):
    loi = kiem_gio(m, ("event_ts", "sent_ts"))
    truoc = nho.get(m["order_id"])
    if m.get("previous_status") != truoc:
        loi.append(f"previous_status = {m.get('previous_status')}, nhưng message trước của đơn là {truoc}")
    if m["status"] not in SAU[m.get("previous_status")]:
        loi.append(f"không được chuyển {m.get('previous_status')} → {m['status']}")
    if not m["order_id"].startswith(m["market"]):
        loi.append("market không khớp order_id")
    nho[m["order_id"]] = m["status"]
    return loi


def ticket(m, nho):
    loi = kiem_gio(m, ("created_at",))
    if "{{" in m["text"]:
        loi.append("text còn chỗ trống {{…}}")
    if m["ticket_id"] in nho:
        loi.append("trùng ticket_id")
    nho[m["ticket_id"]] = 1
    return loi


def manifest(m, _):
    return kiem_gio(m, ("started_at", "ended_at")) + (
        ["chế độ replay phải có window"] if m["mode"].startswith("replay") and not m.get("window") else [])


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in LOAI:
        sys.exit(__doc__)
    loai, p = sys.argv[1:]
    with open(os.path.join(SCHEMA, LOAI[loai]), encoding="utf-8") as f:
        v = Draft202012Validator(json.load(f))
    raw = sys.stdin.read() if p == "-" else open(p, encoding="utf-8").read()
    dong = [raw] if loai == "manifest" else [x for x in raw.split("\n") if x.strip()]
    nho, sai, dem, ids = {}, 0, collections.Counter(), collections.Counter()
    for i, ln in enumerate(dong, 1):
        try:
            m = json.loads(ln)
            loi = [f"{'.'.join(map(str, e.absolute_path)) or '(gốc)'}: {e.message[:160]}" for e in v.iter_errors(m)]
        except ValueError as e:
            m, loi = {}, [f"không phải JSON: {e}"]
        loi = loi or globals()[loai](m, nho)      # đúng schema rồi mới kiểm quy tắc nghiệp vụ
        if isinstance(m, dict):
            dem[m.get("event_name") or m.get("status") or loai] += 1
            ids[m.get("event_id")] += 1
        if loi:
            sai += 1
            if sai <= 20:
                print(f"SAI  dòng {i}: " + "; ".join(loi))
    trung = sum(n - 1 for k, n in ids.items() if k and n > 1)
    print(f"{len(dong)} message, {sai} SAI" + (f", {trung} trùng event_id" if trung else "") + " | " +
          ", ".join(f"{k} {n}" for k, n in dem.most_common()))
    sys.exit(1 if sai or not dong else 0)


if __name__ == "__main__":
    main()
