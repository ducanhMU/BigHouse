"""Một thị trường: catalog, tìm kiếm, thiết bị, nguồn truy cập, địa lý. Dựng từ dữ liệu bronze thật."""
import bisect
import itertools
import json
import re

from .chung import TT, bo_dau, chon, crc, doc_seed, go_sai

THIET_BI = {
    "BR": {"mobile_web": .50, "desktop": .38, "mobile_app": .08, "tablet": .04},
    "UK": {"desktop": .70, "mobile_web": .22, "tablet": .08},        # 2010
    "VN": {"mobile_app": .60, "mobile_web": .30, "desktop": .10},
    "US": {"mobile_web": .45, "desktop": .35, "mobile_app": .20},
}
NGUON = {
    "BR": {"google/organic": .34, "google/cpc": .22, "(direct)/(none)": .20, "facebook/social": .14, "email/newsletter": .10},
    "UK": {"google/organic": .40, "(direct)/(none)": .30, "google/cpc": .15, "email/newsletter": .15},
    "VN": {"facebook/social": .28, "google/organic": .22, "tiktok/social": .18, "(direct)/(none)": .17, "google/cpc": .10,
           "zalo/social": .05},
    "US": {"google/organic": .32, "google/cpc": .24, "(direct)/(none)": .20, "email/newsletter": .12, "facebook/social": .12},
}
CHIEN_DICH = {"BR": "black_friday_2017", "UK": "christmas_2010", "VN": "1212_sale", "US": "holiday_2026"}
THANH_TOAN = {"UK": {"credit_card": .55, "debit_card": .30, "paypal": .15}}
NGON_NGU = {"BR": {"pt-br": 1}, "UK": {"en-gb": 1}, "VN": {"vi-vn": .85, "en-us": .15}, "US": {"en-us": .9, "es-us": .1}}
HE_DIEU_HANH = {"mobile": {"Android": .6, "iOS": .4}, "desktop": {"Windows": .72, "Macintosh": .24, "Linux": .04},
                "tablet": {"iOS": .6, "Android": .4}}
KHONG_CO = {  # từ khoá không ra kết quả (n_results = 0)
    "pt": ["iphone 15", "geladeira frost free", "pneu aro 15", "passagem aerea", "ps5", "moto eletrica"],
    "en": ["iphone 17 pro max", "ps5 console", "gift card 500", "electric scooter", "airpods pro 3", "lego titanic"],
    "vi": ["xe máy điện", "iphone 17 pro max", "điều hoà daikin", "vé máy bay tết", "sim số đẹp", "laptop gaming rtx"],
}
TU_KHOA_VI = {  # từ khoá tiếng Việt theo danh mục chung (seed ref__amazon_category_l1)
    "beauty_health": ["kem chống nắng", "sữa rửa mặt", "son môi", "serum vitamin c", "máy sấy tóc", "dầu gội", "vitamin tổng hợp"],
    "fashion": ["áo thun nam", "váy công sở", "giày thể thao", "túi xách nữ", "đồng hồ nam", "kính râm", "áo khoác"],
    "home_appliances": ["máy hút bụi", "nồi chiên không dầu", "máy lọc không khí", "quạt điện", "bàn là hơi nước"],
    "gifts_party_art": ["quà sinh nhật", "giấy gói quà", "bút màu", "len đan", "thiệp chúc mừng"],
    "auto": ["phụ kiện ô tô", "camera hành trình", "nước hoa ô tô", "bọc vô lăng", "sạc ô tô"],
    "toys_baby": ["đồ chơi trẻ em", "lego", "xe đẩy em bé", "bình sữa", "búp bê", "xếp hình"],
    "books_media_music": ["sách tiếng anh", "truyện tranh", "đàn ukulele", "tai nghe", "đĩa than"],
    "electronics": ["tai nghe bluetooth", "ốp lưng iphone", "sạc dự phòng", "chuột không dây", "bàn phím cơ", "loa bluetooth"],
    "food_drinks": ["cà phê hạt", "trà xanh", "hạt dinh dưỡng", "socola", "bánh quy"],
    "business_industry": ["máy in nhãn", "găng tay bảo hộ", "thước kẹp", "băng keo"],
    "home_kitchen": ["ấm đun nước", "chảo chống dính", "bộ dao nhà bếp", "hộp đựng thực phẩm", "ga trải giường",
                     "rèm cửa", "bình giữ nhiệt"],
    "office_stationery": ["sổ tay", "bút bi", "giấy a4", "kẹp tài liệu", "ghế văn phòng"],
    "tools_construction": ["máy khoan", "bộ tua vít", "đèn led", "vòi tưới cây", "chậu cây"],
    "pets": ["thức ăn cho mèo", "cát vệ sinh mèo", "đồ chơi cho chó", "vòng cổ chó"],
    "sports_leisure": ["thảm yoga", "tạ tay", "lều cắm trại", "bình nước thể thao", "dây nhảy"],
    "unknown": ["đồ gia dụng", "quà tặng", "phụ kiện"],
}
CHU_DUNG = {"the", "and", "for", "with", "set", "of", "pack", "new", "in", "to", "a", "an", "by", "x", "&", "-", "/"}
QUOC_GIA = {  # Country của UCI -> ISO 3166
    "United Kingdom": "GB", "France": "FR", "USA": "US", "Belgium": "BE", "Australia": "AU", "EIRE": "IE", "Germany": "DE",
    "Portugal": "PT", "Japan": "JP", "Denmark": "DK", "Nigeria": "NG", "Netherlands": "NL", "Poland": "PL", "Spain": "ES",
    "Channel Islands": "JE", "Italy": "IT", "Cyprus": "CY", "Greece": "GR", "Norway": "NO", "Austria": "AT",
    "Sweden": "SE", "United Arab Emirates": "AE", "Finland": "FI", "Switzerland": "CH", "Malta": "MT", "Bahrain": "BH",
    "RSA": "ZA", "Bermuda": "BM", "Hong Kong": "HK", "Singapore": "SG", "Thailand": "TH", "Israel": "IL",
    "Lithuania": "LT", "Lebanon": "LB", "Korea": "KR", "Brazil": "BR", "Canada": "CA", "Iceland": "IS",
    "Saudi Arabia": "SA", "Czech Republic": "CZ", "Iceland ": "IS"}
VN_TINH_TRONG_SO = {"01": 30, "79": 34, "48": 6, "31": 5, "92": 4}       # HN, HCM, Đà Nẵng, Hải Phòng, Cần Thơ
US_BANG = [("CA", "Los Angeles"), ("CA", "San Francisco"), ("NY", "New York"), ("TX", "Houston"), ("TX", "Dallas"),
           ("FL", "Miami"), ("IL", "Chicago"), ("WA", "Seattle"), ("MA", "Boston"), ("GA", "Atlanta"),
           ("PA", "Philadelphia"), ("AZ", "Phoenix"), ("CO", "Denver"), ("NC", "Charlotte"), ("OH", "Columbus"),
           ("MI", "Detroit"), ("NJ", "Newark"), ("VA", "Richmond"), ("OR", "Portland"), ("MN", "Minneapolis")]
US_TRONG_SO = [14, 6, 13, 7, 6, 8, 7, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 2, 2, 2]


class SP:
    __slots__ = ("id", "ten", "hang", "nhom", "gia", "w", "l1", "path", "gia_usd", "chi_so")

    def __init__(self, id, ten, hang, nhom, gia, w, l1=None, path=None, gia_usd=None):
        self.id, self.ten, self.hang, self.nhom, self.gia, self.w = id, ten, hang, nhom, gia, w
        self.l1, self.path, self.gia_usd, self.chi_so = l1, path, gia_usd, 0

    def item(self, qty=None, gia=None):
        d = {"item_id": self.id, "item_name": self.ten, "item_brand": self.hang, "item_category": self.nhom,
             "price": self.gia if gia is None else gia}
        if qty:
            d["quantity"] = qty
        return d


def tach_tu(s):
    return [w for w in re.findall(r"[a-z0-9][a-z0-9'-]+", s.lower()) if w not in CHU_DUNG and len(w) >= 3]


class ThiTruong:
    def __init__(self, ma, cau_hinh, sps, ngon_ngu_tim):
        m = TT[ma]
        self.ma, self.zi, self.tien, self.mien, self.nguon = ma, m["zi"], m["tien"], m["mien"], m["nguon"]
        self.cfg = cau_hinh or {}
        self.ntim = ngon_ngu_tim
        sps = sorted(sps, key=lambda s: -s.w)
        for i, s in enumerate(sps):
            s.chi_so = i
        self.sp, self.theo_id = sps, {s.id: s for s in sps}
        self.cum = list(itertools.accumulate(s.w for s in sps))
        self.theo_nhom, self.theo_l1, self.chi_muc = {}, {}, {}
        for s in sps:       # danh sách đã xếp theo độ phổ biến
            self.theo_nhom.setdefault(s.nhom, []).append(s)
            self.theo_l1.setdefault(s.l1, []).append(s)
            if s.ten:
                for w in set(tach_tu(s.ten)):
                    self.chi_muc.setdefault(w, []).append(s.chi_so)
        self.thiet_bi_mix = self.cfg.get("device_mix") or THIET_BI[ma]
        self.nguon_mix = NGUON[ma]
        self.tra_mix = self.cfg.get("payment_mix") or THANH_TOAN.get(ma, {"credit_card": 1})
        self.dia_ly_mau = None      # hàm(r) -> geo, đặt bởi hàm dựng

    # ---- chọn
    def chon_sp(self, r):
        return self.sp[bisect.bisect_left(self.cum, r.random() * self.cum[-1])]

    def danh_sach(self, r):
        s = self.chon_sp(r)
        ds = self.theo_nhom.get(s.nhom) or [s]
        k = r.randint(6, 12)
        dau = r.randrange(0, max(1, min(len(ds) - k, 20)))       # trang 1 phần lớn, đôi khi trang sau
        return f"category:{s.nhom}", ds[dau:dau + k] or [s]

    def tim(self, r, sp=None):
        """(từ khoá, số kết quả, sản phẩm trang đầu). sp: muốn tìm đúng sản phẩm này."""
        if sp is None and r.random() < 0.08:
            return r.choice(KHONG_CO[self.ntim]), 0, []
        s = sp or self.chon_sp(r)
        if self.ma == "VN" and r.random() < 0.7:
            tu = r.choice(TU_KHOA_VI.get(s.l1) or TU_KHOA_VI["unknown"])
            if r.random() < 0.4:
                tu = bo_dau(tu)
            ds = self.theo_l1.get(s.l1) or [s]
        elif self.ma == "BR" or not s.ten:
            ten = (s.nhom or "produto").replace("_", " ")
            tw = ten.split()
            tu = " ".join(tw[:r.randint(1, len(tw))])
            if r.random() < 0.5:
                tu = bo_dau(tu)
            ds = self.theo_nhom.get(s.nhom) or [s]
        else:
            tw = tach_tu(s.ten) or [s.ten.lower()[:12]]
            k = r.randint(1, min(3, len(tw)))
            i = r.randrange(0, len(tw) - k + 1)
            chon_tu = tw[i:i + k]
            tu = " ".join(chon_tu)
            tap = None
            for w in chon_tu:
                tap = set(self.chi_muc.get(w, ())) if tap is None else tap & set(self.chi_muc.get(w, ()))
            ds = [self.sp[j] for j in sorted(tap or {s.chi_so})]
        n = len(ds)
        if r.random() < 0.1:
            tu = go_sai(r, tu)
            n = max(1, n // 3)
        trang = ds[:10]
        if sp is not None and sp not in trang:
            trang = [sp] + trang[:9]
        return tu, n, trang

    # ---- người dùng
    def thiet_bi(self, r):
        k = chon(r, self.thiet_bi_mix)
        loai = {"mobile_app": "mobile", "mobile_web": "mobile"}.get(k, k)
        d = {"category": loai, "operating_system": chon(r, HE_DIEU_HANH[loai]), "language": chon(r, NGON_NGU[self.ma])}
        d["is_app"] = k == "mobile_app"
        return d

    def nguon_truy_cap(self, r):
        src, med = chon(r, self.nguon_mix).split("/")
        ten = CHIEN_DICH[self.ma] if med in ("cpc", "social", "newsletter") and r.random() < 0.6 else None
        return {"source": src, "medium": med, "name": ten}

    def url(self, duong=""):
        return f"https://{self.mien}{duong}"


def _w(n):
    return (float(n or 0) + 1) ** 0.75


def brazil(nguon, cfg):
    sps = [SP(x["id"], None, None, x["cat"] or None, round(float(x["gia"]), 2), _w(x["n"])) for x in nguon.olist_sp()]
    tt = ThiTruong("BR", cfg, sps, "pt")
    khach = nguon.olist_khach()

    def dia_ly(r, k=None):
        k = k or r.choice(khach)
        return {"country": "BR", "region": k.get("state"), "city": k.get("city")}
    tt.dia_ly_mau = dia_ly
    tt.khach_mau = khach
    return tt


def anh(nguon, cfg):
    tot = {}
    for x in nguon.uci_sp():       # một StockCode nhiều mô tả: lấy mô tả phổ biến nhất (PR-15)
        n = int(x["n"])
        t = tot.setdefault(x["id"], {"n": 0, "best": -1})
        t["n"] += n
        if n > t["best"]:
            t.update(best=n, ten=x["ten"].strip(), gia=round(float(x["gia"]), 2))
    sps = [SP(k, v["ten"], None, None, v["gia"], _w(v["n"])) for k, v in tot.items()]
    for s in sps:
        tw = tach_tu(s.ten)
        s.nhom = tw[-1] if tw else "gift"           # UCI không có danh mục: dùng danh từ cuối của mô tả
    tt = ThiTruong("UK", cfg, sps, "en")
    khach = nguon.uci_khach()

    def dia_ly(r, k=None):
        if k is None and r.random() < 0.85:
            return {"country": "GB", "region": None, "city": None}
        k = k or r.choice(khach)
        return {"country": QUOC_GIA.get((k.get("country") or "").strip(), "GB"), "region": None, "city": None}
    tt.dia_ly_mau = dia_ly
    tt.khach_mau = khach
    return tt


def ty_gia_vnd():
    rows = sorted(doc_seed("ref__vnd_usd_monthly"), key=lambda x: x["rate_month"])
    return float(rows[-1]["vnd_per_usd"])


def gia_vnd(usd, ty_gia):
    return max(10000, int(round(usd * ty_gia / 1000.0)) * 1000)


def shop(ma, nguon, cfg, catalog_cfg, seed):
    """VN, US: catalog lấy từ Amazon metadata (cùng tập sản phẩm cho cả hai, giá theo tiền thị trường)."""
    l1 = {x["source_category"]: x["category_l1"] for x in doc_seed("ref__amazon_category_l1")}
    tg = ty_gia_vnd()
    sps = []
    for x in nguon.amazon_catalog(catalog_cfg["n"], seed):
        usd = round(float(x["gia"]), 2)
        try:
            path = " > ".join(json.loads(x["categories"] or "[]")) or x["main_category"]
        except ValueError:
            path = x["main_category"]
        nhom = x["main_category"] or (path.split(" > ")[0] if path else None) or "Other"
        sps.append(SP(x["id"], x["ten"].strip(), (x["hang"] or "").strip() or None, nhom,
                      gia_vnd(usd, tg) if ma == "VN" else usd, _w(x["rn"]), l1.get(x["nhom"], "unknown"), path, usd))
    tt = ThiTruong(ma, cfg, sps, "vi" if ma == "VN" else "en")
    if ma == "VN":
        tinh = doc_seed("ref__vn_provinces")
        w = [VN_TINH_TRONG_SO.get(t["province_code"], 1) for t in tinh]

        def dia_ly(r, k=None):
            t = k or r.choices(tinh, weights=w)[0]
            ten = t.get("province_name_ascii") or t.get("ten")
            return {"country": "VN", "region": ten, "city": ten}
        tt.tinh, tt.tinh_w = tinh, w
    else:
        def dia_ly(r, k=None):
            st, city = k or r.choices(US_BANG, weights=US_TRONG_SO)[0]
            return {"country": "US", "region": st, "city": city}
    tt.dia_ly_mau = dia_ly
    tt.ty_gia = tg
    return tt


def upid_co_dinh(khoa, moc):
    """user_pseudo_id ổn định cho khách đã biết: cùng người, cùng trình duyệt."""
    return f"{crc(khoa) % 1_900_000_000 + 100_000_000}.{int(moc) - (crc(str(khoa) + 'f') % 400) * 86400}"
