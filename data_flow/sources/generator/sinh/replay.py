"""replay-olist (BR) / replay-uci (UK): dựng phiên quanh đơn thật, phát theo đồng hồ mô phỏng.

Chạy theo ngày (giờ địa phương thị trường). Hết mỗi ngày: ghi manifest + điểm dừng (ngày kế, hàng đợi còn lại),
nên dừng giữa chừng thì chạy lại sẽ tiếp từ đầu ngày dở, sự kiện sinh lại y hệt (cùng event_id).
"""
import os
import re
import time
from collections import defaultdict
from datetime import timedelta

from . import thi_truong
from .chung import (chon, crc, doc_json, ghi_json, iso_utc, json_gon, ngay, ngay_cua, nua_dem, rng, tu_chuoi)
from .loi import ChenLoi, So
from .may import May
from .phien import Don, Khach, Phien, bot

LUI = 3600          # phiên mua bắt đầu tối đa ~45 phút trước lúc đặt đơn
TRUOC = 600         # dựng phiên trước khi cần gửi 10 phút
MA_SP_UCI = re.compile(r"^\d{5}")
PHI_SHIP_UCI = {"POST", "DOT", "C2"}


def ma_khach(k):
    """UCI 'Customer ID' đọc từ Excel thường thành '13085.0': bỏ đuôi .0 để khớp mã khách silver."""
    k = (k or "").strip()
    return k[:-2] if k.endswith(".0") else (k or None)


class Replay:
    def __init__(self, che_do, cfg, nguon, ra, args, thu_muc):
        self.che_do, self.ma = che_do, ("BR" if che_do == "replay-olist" else "UK")
        mc = cfg["markets"][self.ma]
        cua_so = mc["window"]
        self.tu, self.den = ngay(args.tu or cua_so[0]), ngay(args.den or cua_so[1])
        self.cr, self.ty_le, self.seed = float(mc["conversion_rate"]), float(args.ty_le), cfg["seed"]
        self.ra, self.args = ra, args
        self.tt = (thi_truong.brazil if self.ma == "BR" else thi_truong.anh)(nguon, mc)
        self.zi = self.tt.zi
        self.moc = nua_dem(self.tu, self.zi)
        self.don = self._nap_don(nguon)
        self.so = So()
        self.loi = ChenLoi(cfg.get("scenarios"), self.so, self.seed, bat=not args.khong_loi, co_dinh=True)
        rc = cfg.get("replay") or {}
        self.may = May(ra, self.loi, self.so, live=False, toc_do=args.toc_do if args.toc_do is not None else rc.get("toc_do", 0),
                       max_eps=rc.get("max_events_per_sec", 2000))
        self.f_tt = os.path.join(thu_muc, f"{che_do}.json")
        self.lan_chay = time.strftime("%Y%m%dT%H%M%S", time.gmtime())       # tên file landing không bao giờ trùng

    # ---------------------------------------------------------------- đơn thật
    def _nap_don(self, nguon):
        tu, den_sau = str(self.tu), str(self.den + timedelta(days=1))
        theo_ngay = defaultdict(list)
        if self.ma == "BR":
            hang = defaultdict(dict)
            for x in nguon.olist_hang(tu, den_sau):
                d = hang[x["order_id"]].setdefault(x["product_id"], [0, float(x["price"]), 0.0, x["cat"]])
                d[0] += 1
                d[2] += float(x["freight_value"] or 0)
            tra = {x["order_id"]: x["payment_type"] for x in nguon.olist_tra(tu, den_sau)}
            for o in nguon.olist_don(tu, den_sau):
                h = hang.get(o["order_id"])
                if not h:
                    continue
                dong = [(self.tt.theo_id.get(pid) or thi_truong.SP(pid, None, None, v[3], v[1], 1), v[0], v[1])
                        for pid, v in h.items()]
                t = tu_chuoi(o["ts"], self.zi)
                d = Don(o["order_id"], t, dong, sum(v[2] for v in h.values()), tra.get(o["order_id"]) or "credit_card",
                        {"khach": o["khach"], "city": o["city"], "state": o["state"]})
                theo_ngay[ngay_cua(t, self.zi)].append(d)
        else:
            hd = defaultdict(list)
            for x in nguon.uci_hoa_don(tu, den_sau):
                hd[x["invoice"]].append(x)
            r = rng(self.seed, "uci-tra")
            for so_hd, dongs in hd.items():
                sp, ship = {}, 0.0
                for x in dongs:
                    q, g, ma = float(x["quantity"] or 0), float(x["price"] or 0), (x["stockcode"] or "").strip()
                    if ma.upper() in PHI_SHIP_UCI:
                        ship += q * g
                    elif MA_SP_UCI.match(ma) and q > 0 and g > 0:
                        v = sp.setdefault(ma, [0, g, x["description"]])
                        v[0] += int(q)
                if not sp:
                    continue
                dong = [(self.tt.theo_id.get(ma) or thi_truong.SP(ma, (v[2] or "").strip() or None, None, "gift", v[1], 1),
                         v[0], v[1]) for ma, v in sp.items()]
                t = tu_chuoi(dongs[0]["ts"], self.zi)
                d = Don(so_hd, t, dong, max(ship, 0.0), chon(r, self.tt.tra_mix),
                        {"khach": dongs[0]["customer_id"], "country": dongs[0]["country"]})
                theo_ngay[ngay_cua(t, self.zi)].append(d)
        for v in theo_ngay.values():
            v.sort(key=lambda d: (d.t, d.ma))
        n = sum(len(v) for v in theo_ngay.values())
        if not n:
            raise SystemExit(f"Không có đơn nào của {self.ma} trong {self.tu} → {self.den}. Bronze đã có dữ liệu chưa?")
        print(f"  {self.ma}: {n:,} đơn thật trong {self.tu} → {self.den}", flush=True)
        return theo_ngay

    # ---------------------------------------------------------------- khách
    def _khach_don(self, d, r):
        k = ma_khach(d.spec.get("khach"))
        if self.ma == "BR":
            geo = self.tt.dia_ly_mau(r, {"state": d.spec["state"], "city": d.spec["city"]})
            uid = f"olist:{k}"
        else:
            geo = self.tt.dia_ly_mau(r, {"country": d.spec.get("country")})
            uid = f"uci_retail:{k}" if k else None
        if k:
            rk = rng(self.seed, "khach", k)         # cùng khách: cùng trình duyệt, cùng thiết bị
            return Khach(thi_truong.upid_co_dinh(k, self.moc), uid, r.random() < 0.3, 1 + crc(k) % 5,
                         self.tt.thiet_bi(rk), self.tt.nguon_truy_cap(r), geo)
        return Khach(f"{r.randrange(10 ** 8, 2 * 10 ** 9)}.{int(d.t) - 600}", None, False, 1, self.tt.thiet_bi(r),
                     self.tt.nguon_truy_cap(r), geo)

    def _khach_la(self, r, t):
        if r.random() < 0.15:
            k = r.choice(self.tt.khach_mau)
            ma = ma_khach(k["khach"])
            pre = "olist:" if self.ma == "BR" else "uci_retail:"
            rk = rng(self.seed, "khach", ma)
            return Khach(thi_truong.upid_co_dinh(ma, self.moc), pre + ma, r.random() < 0.3, 1 + crc(ma) % 5,
                         self.tt.thiet_bi(rk), self.tt.nguon_truy_cap(r), self.tt.dia_ly_mau(r, k))
        moi = r.random() < 0.6
        dau = int(t) if moi else int(t) - r.randrange(1, 120) * 86400
        return Khach(f"{r.randrange(10 ** 8, 2 * 10 ** 9)}.{dau}", None, False, 1 if moi else r.randint(2, 8),
                     self.tt.thiet_bi(r), self.tt.nguon_truy_cap(r), self.tt.dia_ly_mau(r))

    # ---------------------------------------------------------------- kế hoạch một ngày
    def _ke_hoach(self, d):
        r = rng(self.seed, self.che_do, d, "kh")
        dons = self.don.get(d, [])
        bd = nua_dem(d, self.zi)
        kt = nua_dem(d + timedelta(days=1), self.zi)
        kh = [(x.t - LUI, 0, i) for i, x in enumerate(dons)]
        n = round(len(dons) * (1 / self.cr - 1) * self.ty_le) if dons else round(20 * self.ty_le)
        moc = [x.t for x in dons]
        for i in range(n):          # giờ trong ngày theo đúng phân bố đơn thật của ngày đó
            t = (r.choice(moc) + r.gauss(0, 1800)) if moc else bd + r.uniform(8 * 3600, 22 * 3600)
            kh.append((min(max(t, bd), kt - 120), 1, i))
        for i in range(int(n * self.loi.p_bot + r.random())):
            kh.append((bd + r.uniform(0, 86000), 2, i))
        kh.sort()
        return kh, dons

    def _dung(self, d, j, muc, dons):
        t, loai, i = muc
        r = rng(self.seed, self.che_do, d, j)
        if loai == 0:
            x = dons[i]
            evs = Phien(self.tt, r, self._khach_don(x, r), x.t).mua(x).su_kien(t_cuoi=x.t)
        elif loai == 1:
            evs = Phien(self.tt, r, self._khach_la(r, t), t).khong_mua().su_kien(t0=t)
        else:
            upid = f"{r.randrange(10 ** 8, 2 * 10 ** 9)}.{int(t)}"
            evs = bot(self.tt, r, t, upid).su_kien(t0=t)
            self.so.ghi_loi("S-BOT", sid=f"{upid}.{int(t)}")
        self.so.dem["sessions"] += 1
        for e in evs:
            self.may.day(e.pop("_t"), e)

    def _manifest(self, ten, bd):
        m = self.so.xuat(f"{self.che_do}-{ten}-{self.lan_chay}", self.che_do, [self.ma], self.seed,
                         {"from": str(self.tu), "to": str(self.den)}, iso_utc(bd), iso_utc(time.time()))
        hom_nay = time.strftime("%Y-%m-%d", time.gmtime())
        self.ra.file(f"generator/manifest/dt={hom_nay}/run-{m['run_id']}.json", (json_gon(m) + "\n").encode())
        self.so.moi()
        return m

    # ---------------------------------------------------------------- chạy
    def chay(self):
        st = None if self.args.lam_lai else doc_json(self.f_tt)
        if st and st.get("cua_so") != [str(self.tu), str(self.den)]:
            raise SystemExit(f"Lần trước phát cửa sổ {st.get('cua_so')}, lần này {self.tu} → {self.den}. "
                             "Phát lại từ đầu: thêm --lam-lai")
        if st and st.get("xong"):
            print(f"  Đã phát xong {self.tu} → {self.den} trước đó. Phát lại từ đầu: thêm --lam-lai")
            return
        d = ngay(st["ngay"]) if st else self.tu
        for t, ev in (st or {}).get("hang_doi", []):
            self.may.day(t, ev)
        if st:
            print(f"  Tiếp tục từ {d} ({len(self.may):,} sự kiện còn trong hàng đợi)")
        while d <= self.den:
            bd = time.time()
            kh, dons = self._ke_hoach(d)
            bien = nua_dem(d + timedelta(days=1), self.zi)
            i = 0
            while True:
                t_h = self.may.tiep()
                if i < len(kh) and kh[i][0] <= min(t_h, bien) + TRUOC:
                    self._dung(d, i, kh[i], dons)
                    i += 1
                elif t_h < bien:
                    self.may.gui_mot()
                elif i < len(kh):
                    self._dung(d, i, kh[i], dons)
                    i += 1
                else:
                    break
            self.ra.flush()
            m = self._manifest(str(d), bd)
            ghi_json(self.f_tt, {"cua_so": [str(self.tu), str(self.den)], "ngay": str(d + timedelta(days=1)),
                                 "hang_doi": self.may.tat_ca()})
            c = m["counts"]
            loi = ", ".join(f"{x['scenario']} {x['n']}" for x in m["injected"]) or "không"
            print(f"  {self.ma} {d}: {len(dons):,} đơn, {c['sessions']:,} phiên, {c['events_sent']:,} sự kiện "
                  f"({time.time() - bd:.0f} s) | lỗi chèn: {loi}", flush=True)
            d += timedelta(days=1)
        bd = time.time()
        self.may.chay_den(float("inf"))         # phần bị giữ lại (S-LATE) còn sót sau ngày cuối
        if self.so.dem["events_sent"]:
            self._manifest("duoi", bd)
        self.ra.xong()
        ghi_json(self.f_tt, {"cua_so": [str(self.tu), str(self.den)], "xong": True})
        print(f"XONG {self.che_do} {self.tu} → {self.den}.")
