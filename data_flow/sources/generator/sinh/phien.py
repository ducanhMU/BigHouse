"""Dựng một phiên duyệt web thành chuỗi sự kiện GA4 (data_design/02 §2.2, 07 §2)."""
from urllib.parse import quote

from .chung import iso, micro, uuid_tu

GIAN_CACH = {  # giây trung bình trước mỗi loại sự kiện
    "page_view": 12, "search": 7, "view_item_list": 3, "view_item": 16, "add_to_cart": 10, "remove_from_cart": 9,
    "login": 14, "begin_checkout": 22, "add_payment_info": 35, "purchase": 20}
GIAI_DOAN = {0: .36, 1: .24, 2: .25, 3: .09, 4: .04, 5: .02}   # phiên không mua dừng ở đâu: landing … payment


class Khach:
    __slots__ = ("upid", "user_id", "da_dang_nhap", "so_phien", "thiet_bi", "nguon", "geo")

    def __init__(self, upid, user_id, da_dang_nhap, so_phien, thiet_bi, nguon, geo):
        self.upid, self.user_id, self.da_dang_nhap, self.so_phien = upid, user_id, da_dang_nhap, so_phien
        self.thiet_bi, self.nguon, self.geo = thiet_bi, nguon, geo


class Don:
    """Đơn mà phiên này kết thúc bằng purchase. dong: [(SP, số lượng, đơn giá)]."""
    __slots__ = ("ma", "t", "dong", "phi_ship", "tra", "spec")

    def __init__(self, ma, t, dong, phi_ship, tra, spec=None):
        self.ma, self.t, self.dong, self.phi_ship, self.tra, self.spec = ma, t, dong, phi_ship, tra, spec


def tien(tt, x):
    return int(round(x)) if tt.tien == "VND" else round(x, 2)


class Phien:
    def __init__(self, tt, r, khach, t0):
        self.tt, self.r, self.k = tt, r, khach
        self.gsid = int(t0)
        self.t = 0.0
        self.dang_nhap = khach.da_dang_nhap and bool(khach.user_id)
        self.buoc = []          # (t tương đối, tên, params, items, ecommerce, user_id)

    def _them(self, ten, params=None, items=None, ecom=None, cach=None):
        if self.buoc:
            m = cach or GIAN_CACH.get(ten, 10)
            self.t += self.r.expovariate(1 / m) + (0.4 if m >= 1 else 0.005)
        uid = self.k.user_id if self.dang_nhap else None
        self.buoc.append((self.t, ten, params or {}, items, ecom, uid))

    def _xem(self, s, page=None):
        g = s.gia
        self._them("view_item", {"page_location": page or self.tt.url(f"/p/{s.id}"),
                                 "engagement_time_msec": int(self.r.uniform(3000, 40000))},
                   [s.item(1)], {"currency": self.tt.tien, "value": g})

    def _danh_sach(self, ten_ds, ds):
        self._them("view_item_list", {"item_list_name": ten_ds}, [s.item() for s in ds])

    def _tim(self, sp=None):
        tu, n, ds = self.tt.tim(self.r, sp)
        self._them("search", {"page_location": self.tt.url("/search?q=" + quote(tu)), "search_term": tu, "n_results": n})
        if ds:
            self._danh_sach("search_results", ds)
        return ds

    def _gio(self, ten, dong):
        """dong: [(SP, qty, đơn giá)]"""
        items = [s.item(q, g) for s, q, g in dong]
        return items, {"currency": self.tt.tien, "value": tien(self.tt, sum(q * g for _, q, g in dong))}

    def _dang_nhap(self):
        if self.k.user_id and not self.dang_nhap:
            self.dang_nhap = True
            self._them("login", {"method": "google" if self.r.random() < 0.3 else "password"})

    def _mo_dau(self):
        r, tt = self.r, self.tt
        x = r.random()
        if x < 0.5:
            trang = tt.url("/")
        elif x < 0.8:
            trang = tt.url(f"/p/{tt.chon_sp(r).id}")
        else:
            trang = tt.url(f"/c/{quote(str(tt.chon_sp(r).nhom))}")
        self._them("session_start", {"page_location": trang})
        self._them("page_view", {"page_location": trang, "engagement_time_msec": int(r.uniform(2000, 30000))}, cach=1)

    def _duyet(self, giai_doan):
        """Vài vòng tìm/xem danh sách; trả về các sản phẩm đã xem."""
        r, da_xem = self.r, []
        for _ in range(1 + int(r.expovariate(0.9))):
            ds = self._tim() if r.random() < 0.45 else None
            if ds is None:
                ten, ds = self.tt.danh_sach(r)
                self._danh_sach(ten, ds)
            if giai_doan >= 2 and ds:
                for s in r.sample(ds, min(len(ds), r.randint(1, 3))):
                    self._xem(s)
                    da_xem.append(s)
        return da_xem

    # ---- hai loại phiên
    def khong_mua(self, giai_doan=None):
        r = self.r
        g = giai_doan if giai_doan is not None else int(r.choices(list(GIAI_DOAN), weights=list(GIAI_DOAN.values()))[0])
        self._mo_dau()
        if g >= 2 and self.k.user_id and r.random() < 0.3:
            self._dang_nhap()
        if g == 0:
            return self
        da_xem = self._duyet(g) or [self.tt.chon_sp(r)]
        if g >= 3:
            dong = [(s, 1, s.gia) for s in da_xem[:r.randint(1, 2)]]
            for d in dong:
                self._them("add_to_cart", None, *self._gio("add_to_cart", [d]))
            if len(dong) > 1 and r.random() < 0.3:
                self._them("remove_from_cart", None, *self._gio("remove_from_cart", [dong.pop()]))
            if g >= 4:
                if r.random() < 0.6:
                    self._dang_nhap()
                self._them("begin_checkout", None, *self._gio("begin_checkout", dong))
            if g >= 5:
                self._them("add_payment_info", {"payment_type": self._chon_tra()}, *self._gio("add_payment_info", dong))
        return self

    def mua(self, don):
        r = self.r
        self._mo_dau()
        if r.random() < 0.5:
            self._duyet(2)
        for s, _, _ in don.dong:
            if r.random() < 0.6:
                self._tim(s)
            self._xem(s)
        for d in don.dong:
            self._them("add_to_cart", None, *self._gio("add_to_cart", [d]))
        if r.random() < 0.12:
            s = self.tt.chon_sp(r)
            self._xem(s)
            self._them("add_to_cart", None, *self._gio("add_to_cart", [(s, 1, s.gia)]))
            self._them("remove_from_cart", None, *self._gio("remove_from_cart", [(s, 1, s.gia)]))
        self._dang_nhap()
        self._them("begin_checkout", None, *self._gio("begin_checkout", don.dong))
        self._them("add_payment_info", {"payment_type": don.tra}, *self._gio("add_payment_info", don.dong))
        items, ecom = self._gio("purchase", don.dong)
        ecom.update(shipping=tien(self.tt, don.phi_ship), transaction_id=don.ma)
        self._them("purchase", None, items, ecom)
        return self

    def _chon_tra(self):
        from .chung import chon
        return chon(self.r, self.tt.tra_mix)

    # ---- ra sự kiện
    def su_kien(self, t0=None, t_cuoi=None):
        """Đặt thời điểm thật: bắt đầu ở t0, hoặc kết thúc đúng t_cuoi (phiên mua kết thúc lúc đặt đơn)."""
        lech = (t_cuoi - self.buoc[-1][0]) if t_cuoi is not None else t0
        self.gsid = int(lech)
        tt, k, out = self.tt, self.k, []
        for t_rel, ten, params, items, ecom, uid in self.buoc:
            t = lech + t_rel
            p = [{"key": "ga_session_id", "value": {"int_value": self.gsid}},
                 {"key": "ga_session_number", "value": {"int_value": k.so_phien}}]
            for kk, v in params.items():
                p.append({"key": kk, "value": {"int_value" if isinstance(v, int) else
                                                "double_value" if isinstance(v, float) else "string_value": v}})
            d = {"event_id": uuid_tu(self.r), "event_name": ten, "event_timestamp": micro(t), "event_ts": iso(t, tt.zi),
                 "sent_ts": None, "sent_sim_ts": None, "market": tt.ma, "user_pseudo_id": k.upid, "user_id": uid,
                 "event_params": p, "device": k.thiet_bi, "geo": k.geo, "traffic_source": k.nguon}
            if ecom is not None:
                d["ecommerce"] = dict(ecom)
            if items is not None:
                d["items"] = items
            d["schema_version"] = 1
            d["_t"] = t
            out.append(d)
        return out


def bot(tt, r, t0, upid):
    """S-BOT: hàng trăm sự kiện trong vài giây."""
    k = Khach(upid, None, False, 1, {"category": "desktop", "operating_system": "Linux", "language": "en-us",
                                     "is_app": False}, {"source": "(direct)", "medium": "(none)", "name": None},
              tt.dia_ly_mau(r))
    p = Phien(tt, r, k, t0)
    p._them("session_start", {"page_location": tt.url("/")})
    for _ in range(r.randint(220, 420)):
        s = tt.chon_sp(r)
        if r.random() < 0.5:
            p._them("page_view", {"page_location": tt.url(f"/p/{s.id}"), "engagement_time_msec": 0}, cach=0.02)
        else:
            p._them("view_item", {"page_location": tt.url(f"/p/{s.id}")}, [s.item(1)],
                    {"currency": tt.tien, "value": s.gia}, cach=0.02)
    return p
