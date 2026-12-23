"""live-shop (VN, US): phiên theo thời gian thật, đơn ghi vào src-shop-db, vòng đời đơn, review, trả hàng, ticket.

Vòng đời không giữ trong bộ nhớ: mốc kế tiếp của mỗi đơn tính lại từ DB + băm cố định của mã đơn, nên dừng/bật
(máy chủ tắt ban đêm) thì lượt đầu tiên sau khi bật bù đủ các bước đã đến hạn, với đúng thời điểm lẽ ra xảy ra.
"""
import hashlib
import math
import random
import re
import signal
import sys
import time
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta

from . import thi_truong
from .chung import TT, chon, crc, doc_json, env, ghi_json, iso, iso_utc, json_gon, u
from .dau_ra import TOPIC_TT
from .loi import ChenLoi, So
from .may import May
from .phien import Don, Khach, Phien, bot

GIO = {  # lượng truy cập theo giờ địa phương (trung bình = 1 sau khi chuẩn hoá)
    "VN": [.35, .2, .12, .08, .08, .15, .4, .7, .9, 1, 1.1, 1.25, 1.35, 1.1, 1, 1, 1.1, 1.2, 1.3, 1.5, 1.85, 2, 1.6, .85],
    "US": [.3, .18, .12, .1, .1, .2, .45, .7, .9, 1, 1.1, 1.2, 1.3, 1.2, 1.1, 1.1, 1.15, 1.3, 1.45, 1.6, 1.7, 1.55, 1.1, .6]}
TET = {2026: date(2026, 2, 17), 2027: date(2027, 2, 6), 2028: date(2028, 1, 26)}
DIEM = {"dung_hen": [.04, .05, .11, .30, .50], "tre": [.25, .20, .25, .20, .10], "tra_hang": [.40, .25, .20, .10, .05]}
KENH = {"VN": {"app": .5, "chat": .35, "email": .15}, "US": {"email": .5, "chat": .35, "app": .15}}
LY_DO = {"damaged": .25, "wrong_item": .15, "not_as_described": .25, "late_delivery": .1, "changed_mind": .2, "other": .05}
TICKET_KHAC = ["change_order", "change_shipping_address", "payment_issue", "check_invoice", "get_invoice",
               "delivery_options", "complaint", "contact_customer_service", "check_refund_policy"]
CHO_TRONG = re.compile(r"\{\{\s*([^}]+?)\s*\}\}")
REVIEW_DU_PHONG = {1: "Very disappointed, not as described.", 2: "Below expectations.", 3: "It's okay for the price.",
                   4: "Good product, works as expected.", 5: "Excellent, would buy again!"}


def poisson(r, lam):
    if lam <= 0:
        return 0
    if lam > 30:
        return max(0, int(round(r.gauss(lam, math.sqrt(lam)))))
    k, p, l = 0, 1.0, math.exp(-lam)
    while True:
        p *= r.random()
        if p <= l:
            return k
        k += 1


def bam(s):
    return hashlib.sha256(s.encode()).hexdigest()


class Shop:
    def __init__(self, cfg, nguon, ra, args, thu_muc):
        self.cfg, self.lc, self.ra, self.args = cfg, cfg["live"], ra, args
        self.seed = cfg["seed"]
        self.sc = float(self.lc.get("lifecycle_scale", 1))
        self.ty_le = float(args.ty_le) * float(self.lc.get("scale", 1))
        self.r = random.Random()
        cat = {"n": int(self.lc.get("catalog_size", 6000))}
        self.tt = {m: thi_truong.shop(m, nguon, cfg["markets"][m], cat, self.seed) for m in ("VN", "US")}
        self.review = defaultdict(list)
        for x in nguon.amazon_review(cat["n"], self.seed):
            self.review[x["id"]].append((int(round(float(x["diem"]))), x["title"], x["text"]))
        self.bitext = defaultdict(lambda: {"co": [], "khong": []})
        for x in nguon.bitext():
            self.bitext[x["intent"]]["co" if "{{Order Number}}" in x["instruction"] else "khong"].append(x["instruction"])
        self.so = So()
        self.loi = ChenLoi(cfg.get("scenarios"), self.so, self.seed, bat=not args.khong_loi, co_dinh=False)
        self.may = May(ra, self.loi, self.so, live=True, max_eps=self.lc.get("max_events_per_sec", 1000),
                       xu_ly_don=self.tao_don)
        self.f_tt = f"{thu_muc}/live-shop.json"
        st = doc_json(self.f_tt, {})
        self.moc_tick = st.get("tick")
        # ticket không nằm trong DB: lỡ mất /state thì vẫn không cấp lại mã cũ (sàn = số phút từ 2026 × 100)
        san = int((time.time() - 1767225600) // 60) * 100
        self.so_ve = defaultdict(lambda: san, {m: max(int(v), san) for m, v in (st.get("so_ve") or {}).items()})
        for t, ev in st.get("tre", []):
            self.may.day(t, ev)
        self.ve = []
        self.phien_ban = uuid.uuid4().hex[:6]
        from faker import Faker
        self.faker = {"VN": Faker("vi_VN"), "US": Faker("en_US")}
        self.tinh = {t["province_code"]: t for t in self.tt["VN"].tinh}
        self.db = None
        self._ket_noi()
        self._chuan_bi()

    # ---------------------------------------------------------------- DB
    def _ket_noi(self):
        import psycopg
        self.db = psycopg.connect(host=env("SHOP_DB_HOST", "postgres"), port=int(env("SHOP_DB_PORT", "5432")),
                                  dbname=env("SHOP_DB_NAME", "src-shop-db"), user=env("SHOP_DB_USER", "shop_app"),
                                  password=env("SHOP_DB_PASSWORD", bat_buoc=True), connect_timeout=10)

    def q(self, sql, args=(), mot=False):
        with self.db.cursor() as c:
            c.execute(sql, args)
            if c.description is None:
                return c.rowcount
            return c.fetchone() if mot else c.fetchall()

    def _chuan_bi(self):
        sp = self.tt["US"].sp
        with self.db.cursor() as c:
            c.executemany("INSERT INTO shop.products (asin, title, brand, category_path, list_price_usd) "
                          "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (asin) DO NOTHING",
                          [(s.id, s.ten, s.hang, s.path, s.gia_usd) for s in sp])
        self.db.commit()
        self.khach = defaultdict(list)
        for cid, m, tinh, city in self.q("SELECT customer_id, market, province, city FROM shop.customers"):
            self.khach[m].append((cid, tinh, city))
        self.so_tiep = {}
        for loai, bang, cot in (("D", "orders", "order_id"), ("C", "customers", "customer_id"),
                                ("R", "returns", "return_id"), ("V", "reviews", "review_id")):
            for m in ("VN", "US"):
                mau = f"{m}-%" if loai == "D" else f"{m}-{loai}-%"
                v = self.q(f"SELECT coalesce(max(split_part({cot}, '-', 3)::bigint), 0) FROM shop.{bang} "
                           f"WHERE {cot} LIKE %s AND length(split_part({cot}, '-', 3)) < 7", (mau,), mot=True)[0]
                self.so_tiep[(loai, m)] = int(v)
        self.da_review = {x[0] for x in self.q("SELECT order_id FROM shop.reviews")}
        self.db.commit()
        n_dh = self.q("SELECT count(*) FROM shop.orders", mot=True)[0]
        print(f"  shop: {len(sp):,} sản phẩm, {sum(map(len, self.khach.values())):,} khách, {n_dh:,} đơn có sẵn", flush=True)

    def cap_ma(self, loai, m, t=None):
        self.so_tiep[(loai, m)] = self.so_tiep.get((loai, m), 0) + 1
        n = self.so_tiep[(loai, m)]
        if loai == "D":
            return f"{m}-{datetime.fromtimestamp(t or time.time(), TT[m]['zi']).year}-{n:06d}"
        return f"{m}-{loai}-{n:06d}"

    # ---------------------------------------------------------------- khách, đơn
    def _khach_moi(self, m, t):
        f, r = self.faker[m], self.r
        if m == "VN":
            tinh = r.choices(self.tt["VN"].tinh, weights=self.tt["VN"].tinh_w)[0]
            tinh_ma, city = tinh["province_code"], tinh["province_name"]
        else:
            tinh_ma, city = r.choices(thi_truong.US_BANG, weights=thi_truong.US_TRONG_SO)[0]
        cid = self.cap_ma("C", m)
        self.q("INSERT INTO shop.customers (customer_id, market, full_name, email_hash, phone_hash, province, city, "
               "signup_ts) VALUES (%s, %s, %s, %s, %s, %s, %s, to_timestamp(%s))",
               (cid, m, f.name(), bam(f.email()), bam(f.phone_number()), tinh_ma, city, t))
        self.db.commit()
        self.khach[m].append((cid, tinh_ma, city))
        return cid, tinh_ma, city

    def _geo(self, m, tinh_ma, city):
        if m == "VN":
            t = self.tinh.get(tinh_ma)
            return self.tt["VN"].dia_ly_mau(self.r, t) if t else self.tt["VN"].dia_ly_mau(self.r)
        return {"country": "US", "region": tinh_ma, "city": city}

    def _khach_phien(self, m, kh, t):
        cid, tinh_ma, city = kh
        tt = self.tt[m]
        return Khach(thi_truong.upid_co_dinh(cid, t - 30 * 86400), f"shop:{cid}", self.r.random() < 0.4,
                     1 + crc(cid) % 6, tt.thiet_bi(random.Random(cid)), tt.nguon_truy_cap(self.r),
                     self._geo(m, tinh_ma, city))

    def phien_mua(self, m, t):
        r, tt = self.r, self.tt[m]
        try:
            kh = r.choice(self.khach[m]) if self.khach[m] and r.random() < 0.45 else self._khach_moi(m, t)
        except Exception as e:  # noqa: BLE001
            self._loi_db(e)
            return
        sps, dong = [], []
        for _ in range(int(chon(r, {1: .6, 2: .25, 3: .1, 4: .05}))):
            s = tt.chon_sp(r)
            if s not in sps:
                sps.append(s)
                dong.append((s, int(chon(r, {1: .8, 2: .15, 3: .05})), s.gia))
        tam = sum(q * g for _, q, g in dong)
        if m == "VN":
            ship = 0 if tam >= 500000 and r.random() < 0.7 else r.choice([15000, 20000, 25000, 30000, 35000])
            giam = int(round(tam * r.uniform(.05, .15) / 1000)) * 1000 if r.random() < 0.15 else 0
        else:
            ship = 0 if tam >= 35 else 5.99
            giam = round(tam * r.uniform(.05, .15), 2) if r.random() < 0.15 else 0
            tam = round(tam, 2)
        tra = chon(r, tt.tra_mix)
        spec = {"market": m, "customer_id": kh[0], "dong": [(s.id, q, g) for s, q, g in dong], "tam": tam, "ship": ship,
                "giam": giam, "tong": round(tam + ship - giam, 2), "tra": tra, "tien": tt.tien}
        p = Phien(tt, r, self._khach_phien(m, kh, t), t).mua(Don(None, t, dong, ship, tra))
        evs = p.su_kien(t0=t)
        evs[-1]["_don"] = spec
        self._day(evs)

    def phien_xem(self, m, t):
        r, tt = self.r, self.tt[m]
        if self.khach[m] and r.random() < 0.2:
            k = self._khach_phien(m, r.choice(self.khach[m]), t)
        else:
            moi = r.random() < 0.6
            k = Khach(f"{r.randrange(10 ** 8, 2 * 10 ** 9)}.{int(t) - (0 if moi else r.randrange(1, 120) * 86400)}", None,
                      False, 1 if moi else r.randint(2, 8), tt.thiet_bi(r), tt.nguon_truy_cap(r), tt.dia_ly_mau(r))
        self._day(Phien(tt, r, k, t).khong_mua().su_kien(t0=t))

    def phien_bot(self, m, t):
        upid = f"{self.r.randrange(10 ** 8, 2 * 10 ** 9)}.{int(t)}"
        self._day(bot(self.tt[m], self.r, t, upid).su_kien(t0=t))
        self.so.ghi_loi("S-BOT", sid=f"{upid}.{int(t)}")

    def _day(self, evs):
        self.so.dem["sessions"] += 1
        for e in evs:
            self.may.day(e.pop("_t"), e)

    def tao_don(self, ev, t):
        """Gọi đúng lúc gửi purchase: ghi đơn vào DB và commit TRƯỚC, rồi mới phát sự kiện (data_design/07 §2)."""
        s = ev["_don"]
        m = s["market"]
        try:
            oid = self.cap_ma("D", m, t)
            self.q("INSERT INTO shop.orders (order_id, market, customer_id, status, currency, subtotal, shipping_fee, "
                   "discount, total, payment_method, created_at) VALUES (%s, %s, %s, 'pending', %s, %s, %s, %s, %s, %s, "
                   "to_timestamp(%s))", (oid, m, s["customer_id"], s["tien"], s["tam"], s["ship"], s["giam"], s["tong"],
                                         s["tra"], t))
            with self.db.cursor() as c:
                c.executemany("INSERT INTO shop.order_lines (order_id, line_no, asin, quantity, unit_price, line_total) "
                              "VALUES (%s, %s, %s, %s, %s, %s)",
                              [(oid, i, a, q, g, round(q * g, 2)) for i, (a, q, g) in enumerate(s["dong"], 1)])
            self.db.commit()
        except Exception as e:  # noqa: BLE001
            self._loi_db(e)
            return None
        self.so.dem["orders"] += 1
        self.gui_tt(oid, m, None, "pending", t)
        if self.r.random() < self.loi.p_orphan:        # S-ORPHAN: purchase của đơn không bao giờ có trong DB
            gia = {k: v for k, v in ev.items() if k != "_don"}
            gia = {**gia, "event_id": str(uuid.uuid4()), "ecommerce": {**gia["ecommerce"],
                                                                        "transaction_id": f"{oid[:8]}9{oid[8:]}"}}
            gia["_tre"] = True
            self.may.day(t + self.r.uniform(1, 30), gia)
            self.so.ghi_loi("S-ORPHAN", gia["event_id"])
        return oid

    def gui_tt(self, oid, m, truoc, sau, t):
        self.ra.gui(TOPIC_TT, oid, {"event_id": str(uuid.uuid4()), "order_id": oid, "market": m, "status": sau,
                                    "previous_status": truoc, "event_ts": iso(t, TT[m]["zi"]),
                                    "sent_ts": iso_utc(time.time())})
        self.so.dem["status_events"] += 1

    def _loi_db(self, e):
        print(f"  LỖI DB: {str(e).strip()[:300]}", file=sys.stderr, flush=True)
        try:
            self.db.rollback()
        except Exception:  # noqa: BLE001
            try:
                self._ket_noi()
            except Exception:  # noqa: BLE001
                pass

    # ---------------------------------------------------------------- vòng đời
    def _han(self, goc, oid, buoc, khoang):
        lo, hi = khoang
        return goc + (lo + (hi - lo) * u(self.seed, oid, buoc)) * 3600 / self.sc

    def _buoc(self, o):
        lc, oid, m, st, pm = self.lc["lifecycle_hours"], o["id"], o["m"], o["st"], o["pm"]
        huy = u(self.seed, oid, "huy") < float(self.lc.get("p_cancel", 0.04))
        huy_luc = "pending" if pm == "cod" or u(self.seed, oid, "huy_o") < 0.5 else "paid"
        if st == "pending":
            t = self._han(o["c"], oid, "paid", lc["paid"]) if pm != "cod" else self._han(o["c"], oid, "ship", lc["shipped"])
            if huy and huy_luc == "pending":
                return "canceled", o["c"] + (t - o["c"]) * (0.2 + 0.6 * u(self.seed, oid, "huy_t"))
            return ("paid" if pm != "cod" else "shipped"), t
        if st == "paid":
            t = self._han(o["pa"], oid, "ship", lc["shipped"])
            if huy and huy_luc == "paid":
                return "canceled", o["pa"] + (t - o["pa"]) * (0.2 + 0.6 * u(self.seed, oid, "huy_t"))
            return "shipped", t
        if st == "shipped":
            return "delivered", self._han(o["sh"], oid, "giao", lc["delivered"])
        if st == "delivered" and u(self.seed, oid, "tra") < float(self.lc["p_return"][m]):
            return "returned", self._han(o["de"], oid, "tra", lc.get("returned", [24, 240]))
        return None

    def _chuyen(self, o, moi, t):
        cot = {"paid": "paid_at = to_timestamp(%s)", "shipped": "shipped_at = to_timestamp(%s)",
               "delivered": "delivered_at = to_timestamp(%s), paid_at = coalesce(paid_at, to_timestamp(%s))",
               "canceled": "canceled_at = to_timestamp(%s)", "returned": None}[moi]
        set_ = "status = %s" + (", " + cot if cot else "")
        args = [moi] + [t] * (cot.count("%s") if cot else 0) + [o["id"], o["st"]]
        n = self.q(f"UPDATE shop.orders SET {set_} WHERE order_id = %s AND status = %s", args)
        if not n:
            self.db.rollback()
            return False
        if moi == "returned":
            dong = self.q("SELECT line_no FROM shop.order_lines WHERE order_id = %s ORDER BY 1", (o["id"],))
            ly_do = "late_delivery" if self._tre(o) and self.r.random() < 0.5 \
                else chon(self.r, LY_DO)
            self.q("INSERT INTO shop.returns (return_id, order_id, line_no, reason_code, requested_at, status) "
                   "VALUES (%s, %s, %s, %s, to_timestamp(%s), 'requested')",
                   (self.cap_ma("R", o["m"]), o["id"], self.r.choice(dong)[0] if dong else 1, ly_do, t))
        self.db.commit()
        self.gui_tt(o["id"], o["m"], o["st"], moi, t)
        if moi == "canceled" and u(self.seed, o["id"], "tk_huy") < 0.4:
            self.ticket(o["m"], o["cid"], "cancel_order", o["id"], max(o["c"] + 60, t - self.r.uniform(300, 3600)))
        o["st"] = moi
        o[{"paid": "pa", "shipped": "sh", "delivered": "de"}.get(moi, "_")] = t
        if moi == "delivered" and o.get("pa") is None:
            o["pa"] = t
        return True

    def vong_doi(self, now):
        lc, sc = self.lc["lifecycle_hours"], self.sc
        cua_so = (lc.get("returned", [24, 240])[1] + 200) / sc + 2
        dau = self.moc_tick or now
        dem0 = self.so.dem["status_events"]
        rows = self.q("""SELECT order_id, market, status, payment_method, customer_id, extract(epoch FROM created_at),
                                extract(epoch FROM paid_at), extract(epoch FROM shipped_at), extract(epoch FROM delivered_at)
                         FROM shop.orders WHERE status IN ('pending', 'paid', 'shipped')
                            OR (status IN ('delivered', 'returned') AND delivered_at > now() - make_interval(hours => %s))""",
                      (int(cua_so),))
        self.db.commit()
        don = []
        for oid, m, st, pm, cid, c, pa, sh, de in rows:
            o = {"id": oid, "m": m, "st": st, "pm": pm, "cid": cid, "c": float(c),
                 "pa": float(pa) if pa else None, "sh": float(sh) if sh else None, "de": float(de) if de else None}
            don.append(o)
            for _ in range(5):          # bù nhiều bước nếu máy vừa tắt lâu
                b = self._buoc(o) if o["st"] != "returned" else None
                if not b or b[1] > now or not self._chuyen(o, *b):
                    break
            self._sau_giao(o, now, dau)
        self._tra_hang(now, dau)
        n_khac = poisson(self.r, sum(self.lc["orders_per_minute"].values()) * 0.03 * (now - dau) / 60 * self.ty_le)
        gan = [o for o in don if o["c"] > now - 7 * 86400 / sc]
        for _ in range(n_khac if gan else 0):
            o = self.r.choice(gan)
            self.ticket(o["m"], o["cid"], self.r.choice(TICKET_KHAC), o["id"], now)
        self.moc_tick = now
        return self.so.dem["status_events"] - dem0

    def _sau_giao(self, o, now, dau):
        """Ticket hỏi đơn giao chậm, review sau khi nhận hàng."""
        oid, sc = o["id"], self.sc
        if o["sh"]:
            han = o["sh"] + 96 * 3600 / sc
            if dau < han <= now and (o["de"] is None or o["de"] > han) and u(self.seed, oid, "tk_tre") < 0.5:
                self.ticket(o["m"], o["cid"], self.r.choice(["track_order", "delivery_period"]), oid, han)
        if o["de"] and oid not in self.da_review and u(self.seed, oid, "review") < float(self.lc.get("p_review", .35)):
            han = self._han(o["de"], oid, "review_t", [24, 168])
            if han <= now:
                self._viet_review(o, han)

    def _tre(self, o):
        """Giao chậm: từ lúc gửi tới lúc nhận quá 120 giờ (khoảng 30 % đơn chậm nhất)."""
        return bool(o["de"] and o["sh"] and o["de"] - o["sh"] > 120 * 3600 / self.sc)

    def _viet_review(self, o, t):
        loai = "tra_hang" if o["st"] == "returned" else ("tre" if self._tre(o) else "dung_hen")
        diem = self.r.choices([1, 2, 3, 4, 5], weights=DIEM[loai])[0]
        dong = self.q("SELECT line_no, asin FROM shop.order_lines WHERE order_id = %s ORDER BY 1", (o["id"],))
        if not dong:
            return
        line, asin = self.r.choice(dong)
        mau = self.review.get(asin) or []
        cung = [x for x in mau if x[0] == diem] or sorted(mau, key=lambda x: abs(x[0] - diem))[:1]
        _, tieu_de, noi_dung = cung[0] if cung else (diem, None, REVIEW_DU_PHONG[diem])
        try:
            self.q("INSERT INTO shop.reviews (review_id, order_id, line_no, customer_id, asin, rating, title, body, "
                   "created_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, to_timestamp(%s))",
                   (self.cap_ma("V", o["m"]), o["id"], line, o["cid"], asin, diem, tieu_de, noi_dung, t))
            self.db.commit()
            self.da_review.add(o["id"])
            self.so.dem["reviews"] += 1
        except Exception as e:  # noqa: BLE001
            self._loi_db(e)

    def _tra_hang(self, now, dau):
        sc = self.sc
        rows = self.q("""SELECT r.return_id, r.order_id, r.status, extract(epoch FROM r.requested_at), o.market, o.customer_id
                         FROM shop.returns r JOIN shop.orders o USING (order_id)
                         WHERE r.status IN ('requested', 'approved')
                            OR r.requested_at > now() - make_interval(hours => %s)""", (int(60 / sc) + 1,))
        for rid, oid, st, req, m, cid in rows:
            req = float(req)
            han_tk = req + (1 + 47 * u(self.seed, rid, "tk")) * 3600 / sc
            if dau < han_tk <= now and u(self.seed, rid, "tk_co") < 0.5:
                self.ticket(m, cid, self.r.choice(["get_refund", "track_refund"]), oid, han_tk)
            if st == "requested":
                moi = "rejected" if u(self.seed, rid, "tu_choi") < 0.1 else "approved"
                han = self._han(req, rid, "duyet", [24, 72])
            elif st == "approved":
                moi, han = "refunded", self._han(req, rid, "hoan", [72, 192])
            else:
                continue
            if han <= now:
                self.q("UPDATE shop.returns SET status = %s WHERE return_id = %s AND status = %s", (moi, rid, st))
        self.db.commit()

    # ---------------------------------------------------------------- ticket
    def ticket(self, m, cid, intent, oid, t):
        b = self.bitext.get(intent)
        if not b or not (b["co"] or b["khong"]):
            return
        r = self.r
        cau = r.choice(b["co"] if b["co"] and (r.random() < 0.75 or not b["khong"]) else b["khong"])
        f = self.faker[m]

        def dien(x):
            k = x.group(1).lower()
            if "order number" in k:
                return oid
            if "invoice" in k:
                return f"INV-{oid.split('-')[-1]}"
            if "name" in k:
                return f.name()
            if "amount" in k or "refund" in k:
                return "350.000 VND" if m == "VN" else "$42.50"
            if "currency" in k:
                return "VND" if m == "VN" else "$"
            if "city" in k:
                return f.city()
            if "country" in k:
                return "Vietnam" if m == "VN" else "the US"
            if "phone" in k:
                return f.phone_number()
            if "email" in k:
                return "support@globalmart.example"
            if "url" in k or "website" in k:
                return TT[m]["mien"]
            if "hours" in k:
                return "8am to 10pm"
            return k
        self.so_ve[m] += 1
        tid = f"{m}-T-{self.so_ve[m]:06d}"
        text = CHO_TRONG.sub(dien, cau)
        self.ve.append({"ticket_id": tid, "market": m, "customer_id": cid, "channel": chon(r, KENH[m]),
                        "created_at": iso(t, TT[m]["zi"]), "text": text})
        self.so.nhan.append({"ticket_id": tid, "intent": intent, "order_id": oid if oid in text else None})
        self.so.dem["tickets"] += 1

    # ---------------------------------------------------------------- nhịp
    def he_so(self, m, now):
        zi = TT[m]["zi"]
        d = datetime.fromtimestamp(now, zi)
        g = GIO[m]
        x = g[d.hour] / (sum(g) / 24)
        for p in self.cfg["markets"][m].get("peaks") or []:
            if "date" in p and d.strftime("%m-%d") == str(p["date"]):
                x *= p["x"]
            elif p.get("lunar") == "tet" and d.year in TET and 0 <= (d.date() - TET[d.year]).days <= 5:
                x *= p["x"]
            elif p.get("event") in ("black_friday", "cyber_monday"):
                thu5 = next(date(d.year, 11, n) for n in range(22, 29) if date(d.year, 11, n).weekday() == 3)
                if d.date() == thu5 + timedelta(days=1 if p["event"] == "black_friday" else 4):
                    x *= p["x"]
        return x

    def sinh_phien(self, now, dt):
        for m in ("VN", "US"):
            cr = float(self.cfg["markets"][m]["conversion_rate"])
            lam = float(self.lc["orders_per_minute"][m]) / cr / 60 * dt * self.he_so(m, now) * self.ty_le
            for _ in range(poisson(self.r, lam)):
                if self.r.random() < cr:
                    self.phien_mua(m, now)
                else:
                    self.phien_xem(m, now)
                if self.r.random() < self.loi.p_bot:
                    self.phien_bot(m, now)

    def _xa_ve(self, now):
        if not self.ve:
            return
        g = time.gmtime(now)
        duong = f"support/tickets/dt={time.strftime('%Y-%m-%d', g)}/tickets-{time.strftime('%H%M%S', g)}-{self.phien_ban}.jsonl"
        self.ra.file(duong, ("\n".join(json_gon(x) for x in self.ve) + "\n").encode())
        self.ve = []

    def _manifest(self, bd, now):
        g = time.gmtime(bd)
        m = self.so.xuat(f"live-{time.strftime('%Y%m%dT%H%M', g)}-{self.phien_ban}", "live-shop", ["VN", "US"],
                         self.seed, None, iso_utc(bd), iso_utc(now))
        self.ra.file(f"generator/manifest/dt={time.strftime('%Y-%m-%d', time.gmtime(now))}/run-{m['run_id']}.json",
                     (json_gon(m) + "\n").encode())
        self.so.moi()
        return m

    def _luu(self):
        ghi_json(self.f_tt, {"tick": self.moc_tick, "so_ve": dict(self.so_ve), "tre": self.may.con_tre()})

    def chay(self, trong=None):
        dung = []
        signal.signal(signal.SIGTERM, lambda *_: dung.append(1))
        signal.signal(signal.SIGINT, lambda *_: dung.append(1))
        bd = cuoi = time.time()
        moc_mf, moc_ve, moc_tick, moc_luu, moc_log = bd, bd, 0, bd, bd
        ve_phut = float(self.lc.get("ticket_flush_minutes", 15)) * 60
        log = defaultdict(int)
        print(f"live-shop chạy: VN {self.lc['orders_per_minute']['VN']} + US {self.lc['orders_per_minute']['US']} "
              f"đơn/phút × hệ số giờ × {self.ty_le:g}; vòng đời nhanh ×{self.sc:g}", flush=True)
        while not dung:
            now = time.time()
            if trong and now - bd >= trong:
                break
            self.sinh_phien(now, now - cuoi)
            cuoi = now
            n0 = self.so.dem["events_sent"]
            han = time.time() + 1           # tồn đọng thì vẫn phải quay lại lo vòng đời, sinh phiên
            while self.may.tiep() <= now and time.time() < han and not dung:
                self.may.gui_mot()
            log["sk"] += self.so.dem["events_sent"] - n0
            try:
                if now >= moc_tick:
                    log["tt"] += self.vong_doi(now)
                    moc_tick = now + 30
            except Exception as e:  # noqa: BLE001
                self._loi_db(e)
                moc_tick = now + 30
            if now - moc_ve >= ve_phut:
                self._xa_ve(now)
                moc_ve = now
            if time.gmtime(now).tm_hour != time.gmtime(moc_mf).tm_hour:
                self._xa_ve(now)
                self._manifest(moc_mf, now)
                moc_mf = moc_ve = now
            if now - moc_luu >= 60:
                self.ra.flush()
                self._luu()
                moc_luu = now
            if now - moc_log >= 60:
                c = self.so.dem
                print(f"  {time.strftime('%H:%M:%S')} 60s: {log['sk']:,} sự kiện, {log['tt']:,} đổi trạng thái | "
                      f"giờ này: {c['orders']:,} đơn, {c['tickets']:,} ticket, {c['reviews']:,} review | "
                      f"hàng đợi {len(self.may):,}", flush=True)
                log.clear()
                moc_log = now
            time.sleep(0.2)
        now = time.time()
        self._xa_ve(now)
        self._manifest(moc_mf, now)
        self._luu()
        self.ra.xong()
        self.db.close()
        print("Đã dừng, đã lưu trạng thái.", flush=True)
