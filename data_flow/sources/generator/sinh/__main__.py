"""python -m sinh <chế độ> — xem README.md cạnh thư mục này."""
import argparse
import os
import sys
import time

from .chung import doc_cau_hinh, env, thu_muc_trang_thai


def kiem(cfg):
    """Thử từng kết nối, không ghi gì."""
    ok = True

    def bao(ten, f):
        nonlocal ok
        t = time.time()
        try:
            kq = f()
            print(f"  OK   {ten:<10} {kq} ({time.time() - t:.1f} s)")
        except Exception as e:  # noqa: BLE001
            ok = False
            print(f"  LỖI  {ten:<10} {str(e).strip().splitlines()[0][:200]}")

    def trino():
        from .nguon import Nguon
        n = Nguon(thu_muc_trang_thai())
        c = n._ket_noi().cursor()
        c.execute("SELECT count(*) FROM olist__orders")
        return f"bronze.olist__orders {c.fetchone()[0]:,} dòng"

    def kafka():
        from confluent_kafka.admin import AdminClient
        a = AdminClient({"bootstrap.servers": env("KAFKA_BOOTSTRAP", "kafka:9092"), "broker.address.family": "v4"})
        t = a.list_topics(timeout=10).topics
        thieu = [x for x in ("web.ga4.events", "shop.oms.order_status") if x not in t]
        if thieu:
            raise RuntimeError(f"chưa có topic {thieu} (chạy infra/kafka/kafka_topics.py)")
        return "2 topic có sẵn"

    def db():
        import psycopg
        with psycopg.connect(host=env("SHOP_DB_HOST", "postgres"), port=int(env("SHOP_DB_PORT", "5432")),
                             dbname=env("SHOP_DB_NAME", "src-shop-db"), user=env("SHOP_DB_USER", "shop_app"),
                             password=env("SHOP_DB_PASSWORD", bat_buoc=True), connect_timeout=10) as k:
            n = k.execute("SELECT count(*) FROM shop.orders").fetchone()[0]
        return f"shop.orders {n:,} đơn"

    def s3():
        from .dau_ra import Ra
        r = Ra.__new__(Ra)
        Ra.__init__(r)
        r.s3.list_objects_v2(Bucket="landing", Prefix="generator/", MaxKeys=1)
        return "đọc được landing/generator/"

    bao("Trino", trino)
    bao("Kafka", kafka)
    bao("shop DB", db)
    bao("S3", s3)
    return ok


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m sinh", description="Generator GlobalMart (data_design/02, 07)")
    p.add_argument("che_do", choices=["replay-olist", "replay-uci", "live-shop", "kiem"])
    p.add_argument("--tu", help="replay: ngày đầu (mặc định theo config.yaml)")
    p.add_argument("--den", help="replay: ngày cuối")
    p.add_argument("--toc-do", type=float, help="replay: số giây mô phỏng mỗi giây thật; 0 = nhanh nhất có thể")
    p.add_argument("--ty-le", type=float, default=1.0, help="nhân số phiên không mua (replay) / số phiên (live)")
    p.add_argument("--ra-thu-muc", help="ghi ra thư mục thay vì Kafka + S3 (để kiểm bằng kiem_message.py)")
    p.add_argument("--khong-loi", action="store_true", help="tắt mọi kịch bản chèn lỗi")
    p.add_argument("--lam-moi", action="store_true", help="đọc lại bronze, bỏ đệm")
    p.add_argument("--lam-lai", action="store_true", help="replay: bỏ điểm dừng, phát lại từ đầu cửa sổ")
    p.add_argument("--trong", type=float, help="live: chạy N giây rồi dừng")
    p.add_argument("--config", help="đường dẫn config.yaml")
    a = p.parse_args(argv)
    cfg = doc_cau_hinh(a.config)
    if a.che_do == "kiem":
        sys.exit(0 if kiem(cfg) else 1)

    from .dau_ra import Ra
    from .nguon import Nguon
    st = thu_muc_trang_thai()
    tt_dir = os.path.join(a.ra_thu_muc, "trang_thai") if a.ra_thu_muc else st     # thử không đụng điểm dừng thật
    os.makedirs(tt_dir, exist_ok=True)
    nguon = Nguon(st, a.lam_moi)
    print(f"{a.che_do}: ghi ra {a.ra_thu_muc or 'Kafka + S3 landing'}"
          f"{', KHÔNG chèn lỗi' if a.khong_loi else ''}", flush=True)
    ra = Ra(a.ra_thu_muc)
    if a.che_do == "live-shop":
        from .shop import Shop
        Shop(cfg, nguon, ra, a, tt_dir).chay(a.trong)
    else:
        from .replay import Replay
        Replay(a.che_do, cfg, nguon, ra, a, tt_dir).chay()


if __name__ == "__main__":
    main()
