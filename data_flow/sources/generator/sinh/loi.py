"""Chèn lỗi có kiểm soát (data_design/02 §5) và sổ ghi để ra manifest (schemas/generator.manifest.v1.json)."""
import copy
import random
from collections import Counter
from datetime import date

from .chung import crc, iso, micro

TEN_SAI = {"page_view": "pageView", "view_item": "viewItem", "add_to_cart": "add-to-cart", "search": "Search",
           "session_start": "session-start", "view_item_list": "view_items", "begin_checkout": "checkoutBegin",
           "login": "log_in", "remove_from_cart": "removeFromCart", "add_payment_info": "addPaymentInfo"}
THU_TU = ["S-NOID", "S-BADNAME", "S-UNKPROD", "S-FUTURE", "S-LATE", "S-DUP"]
KHONG_DUNG_VOI_MUA = {"S-NOID", "S-BADNAME", "S-UNKPROD"}     # mỗi đơn phải có đúng một phiên mua hợp lệ


class So:
    """Đếm và ghi lỗi đã chèn cho một manifest."""

    def __init__(self):
        self.moi()

    def moi(self):
        self.dem = Counter({"events_sent": 0, "sessions": 0, "purchases": 0})
        self.loi = {}
        self.nhan = []

    def ghi_loi(self, kb, eid=None, sid=None):
        x = self.loi.setdefault(kb, {"scenario": kb, "n": 0})
        x["n"] += 1
        if eid:
            x.setdefault("event_ids", []).append(eid)
        if sid:
            x.setdefault("session_ids", []).append(sid)

    def xuat(self, run_id, mode, markets, seed, window, bat_dau, ket_thuc):
        d = {"run_id": run_id, "mode": mode, "markets": markets, "seed": seed, "window": window,
             "started_at": bat_dau, "ended_at": ket_thuc, "counts": dict(self.dem),
             "injected": [self.loi[k] for k in sorted(self.loi)], "schema_version": 1}
        if self.nhan:
            d["ticket_labels"] = self.nhan
        return d


class ChenLoi:
    def __init__(self, cfg, so, seed, bat=True, co_dinh=True):
        cfg = cfg or {}
        self.ty_le = {k: float(cfg.get(k, 0)) for k in THU_TU} if bat else {}
        drift = (cfg.get("S-DRIFT") or {}) if bat else {}
        self.drift_tu = date.fromisoformat(str(drift["from"])) if drift.get("from") else None
        self.p_bot = float(cfg.get("S-BOT", 0)) if bat else 0
        self.p_orphan = float(cfg.get("S-ORPHAN", 0)) if bat else 0
        self.so, self.seed, self.co_dinh = so, seed, co_dinh

    def _r(self, ev):
        # replay: quyết định theo event_id ⇒ chạy lại một ngày cho đúng kết quả cũ
        return random.Random(f"{self.seed}:{ev.get('event_id')}") if self.co_dinh else random

    def ap_dung(self, ev, t_gui, zi):
        """-> [(trễ giây, sự kiện)]: 0 = gửi ngay."""
        if self.drift_tu and date.today() >= self.drift_tu:
            self._drift(ev)
        if not self.ty_le:
            return [(0, ev)]
        r = self._r(ev)
        mua = ev.get("event_name") == "purchase"
        x, tich = r.random(), 0.0
        for kb in THU_TU:
            tich += self.ty_le[kb]
            if x >= tich:
                continue
            if mua and kb in KHONG_DUNG_VOI_MUA:
                return [(0, ev)]
            return getattr(self, "_" + kb[2:].lower())(ev, r, t_gui, zi)
        return [(0, ev)]

    def _noid(self, ev, r, t_gui, zi):
        bo = r.choice(["event_id", "user_pseudo_id", "ga_session_id"])
        self.so.ghi_loi("S-NOID", None if bo == "event_id" else ev.get("event_id"))
        if bo == "ga_session_id":
            ev["event_params"] = [p for p in ev["event_params"] if p["key"] != "ga_session_id"]
        else:
            ev.pop(bo, None)
        return [(0, ev)]

    def _badname(self, ev, r, t_gui, zi):
        ev["event_name"] = TEN_SAI.get(ev["event_name"], ev["event_name"].upper())
        self.so.ghi_loi("S-BADNAME", ev.get("event_id"))
        return [(0, ev)]

    def _unkprod(self, ev, r, t_gui, zi):
        if not ev.get("items"):
            return [(0, ev)]
        ev["items"] = copy.deepcopy(ev["items"])
        ev["items"][0]["item_id"] = f"UNK{r.randrange(10 ** 7):07d}"
        self.so.ghi_loi("S-UNKPROD", ev.get("event_id"))
        return [(0, ev)]

    def _future(self, ev, r, t_gui, zi):
        t = t_gui + r.uniform(360, 7200)
        ev["event_ts"], ev["event_timestamp"] = iso(t, zi), micro(t)
        self.so.ghi_loi("S-FUTURE", ev.get("event_id"))
        return [(0, ev)]

    def _late(self, ev, r, t_gui, zi):
        self.so.ghi_loi("S-LATE", ev.get("event_id"))
        return [(r.uniform(3600, 48 * 3600), ev)]

    def _dup(self, ev, r, t_gui, zi):
        self.so.ghi_loi("S-DUP", ev.get("event_id"))
        return [(0, ev), (r.uniform(0.5, 120), copy.deepcopy(ev))]

    def _drift(self, ev):
        ev["schema_version"] = 2
        for it in ev.get("items") or []:
            if crc(str(ev.get("event_id")) + str(it.get("item_id"))) % 4 == 0:      # một phần sản phẩm có mã giảm giá
                it["coupon"] = "WINTER10"
        for p in ev.get("event_params", []):
            if p["key"] == "engagement_time_msec" and "int_value" in p["value"]:
                p["value"] = {"string_value": str(p["value"]["int_value"])}
        self.so.ghi_loi("S-DRIFT")
