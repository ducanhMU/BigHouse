"""Hàng đợi sự kiện theo thời điểm gửi; đóng dấu sent_ts / sent_sim_ts; chèn lỗi; giới hạn tốc độ."""
import heapq
import time

from .chung import TT, crc, iso, iso_utc
from .dau_ra import TOPIC_GA4


class May:
    def __init__(self, ra, loi, so, live, toc_do=0.0, max_eps=300, xu_ly_don=None):
        self.ra, self.loi, self.so, self.live = ra, loi, so, live
        self.toc_do, self.max_eps = float(toc_do or 0), int(max_eps or 0)
        self.h, self.seq = [], 0
        self.xu_ly_don = xu_ly_don      # live: hàm(ev, t) tạo đơn trong DB, trả về mã đơn
        self.r0 = self.s0 = None
        self.giay, self.trong_giay = 0, 0

    def day(self, t_gui, ev):
        self.seq += 1
        heapq.heappush(self.h, (t_gui, self.seq, ev))

    def tiep(self):
        return self.h[0][0] if self.h else float("inf")

    def __len__(self):
        return len(self.h)

    def gui_mot(self):
        t_gui, _, ev = heapq.heappop(self.h)
        if "_don" in ev:
            ma = self.xu_ly_don(ev, t_gui)
            if ma is None:              # DB chưa ghi được: thử lại sau 30 giây
                self.day(t_gui + 30, ev)
                return
            ev.pop("_don")
            ev["ecommerce"]["transaction_id"] = ma
        zi = TT[ev.get("market", "VN")]["zi"]
        if ev.pop("_tre", False):
            ra = [(0, ev)]
        else:
            ra = self.loi.ap_dung(ev, t_gui, zi)
        for tre, e in ra:
            if tre:
                e["_tre"] = True
                self.day(t_gui + tre, e)
            else:
                self._phat(t_gui, e, zi)

    def _cho(self, t_gui):
        if not self.live and self.toc_do > 0:
            if self.r0 is None:
                self.r0, self.s0 = time.time(), t_gui
            con = self.r0 + (t_gui - self.s0) / self.toc_do - time.time()
            if con > 0:
                time.sleep(min(con, 60))
        if self.max_eps:
            g = int(time.time())
            if g != self.giay:
                self.giay, self.trong_giay = g, 0
            self.trong_giay += 1
            if self.trong_giay > self.max_eps:
                time.sleep(max(0.0, g + 1 - time.time()))
                self.giay, self.trong_giay = int(time.time()), 1

    def _phat(self, t_gui, e, zi):
        self._cho(t_gui)
        m = {k: v for k, v in e.items() if not k.startswith("_")}
        m["sent_ts"] = iso_utc(time.time())
        if self.live:
            m.pop("sent_sim_ts", None)
        else:           # đồng hồ mô phỏng: lúc gửi + độ trễ mạng nhỏ
            m["sent_sim_ts"] = iso(t_gui + 0.2 + (crc(m.get("event_id")) % 1500) / 1000, zi)
        self.ra.gui(TOPIC_GA4, m.get("user_pseudo_id"), m)
        self.so.dem["events_sent"] += 1
        if m.get("event_name") == "purchase":
            self.so.dem["purchases"] += 1

    def chay_den(self, han):
        """Gửi mọi sự kiện có thời điểm gửi < han (replay)."""
        while self.h and self.h[0][0] < han:
            self.gui_mot()

    def con_tre(self):
        """Sự kiện bị giữ lại (S-LATE, bản lặp): lưu khi dừng để lần sau gửi tiếp."""
        return [[t, ev] for t, _, ev in self.h if ev.get("_tre")]

    def tat_ca(self):
        return [[t, ev] for t, _, ev in self.h]
