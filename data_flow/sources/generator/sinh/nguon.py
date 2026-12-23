"""Đọc dữ liệu thật từ bronze qua Trino (user generator, chỉ đọc). Kết quả lưu đệm ở /state/cache.

Bronze: mọi cột là chuỗi. Bảng FULL (Olist) lấy lô mới nhất; bảng từ file lấy lô mới nhất của từng file.
"""
import gzip
import hashlib
import json
import os
import sys
import time

from .chung import env

MOI_NHAT = "(SELECT * FROM {t} WHERE _batch_id = (SELECT max(_batch_id) FROM {t}))"
MOI_NHAT_FILE = "(SELECT * FROM {t} WHERE _batch_id IN (SELECT max(_batch_id) FROM {t} GROUP BY _file_path))"


def moi(t):
    return MOI_NHAT.format(t=t)


def moi_file(t):
    return MOI_NHAT_FILE.format(t=t)


class Nguon:
    def __init__(self, thu_muc, lam_moi=False):
        self.dem = os.path.join(thu_muc, "cache")
        os.makedirs(self.dem, exist_ok=True)
        self.lam_moi = lam_moi
        self._k = None

    def _ket_noi(self):
        if self._k is None:
            import trino
            u = env("TRINO_USER", "generator")
            kw = dict(host=env("TRINO_HOST", "trino"), port=int(env("TRINO_PORT", "8443")), user=u,
                      catalog="iceberg", schema="bronze")
            if not env("TRINO_HTTP_THU"):       # TRINO_HTTP_THU=1: chỉ để thử với một Trino tạm không xác thực
                kw.update(http_scheme="https", verify=False,
                          auth=trino.auth.BasicAuthentication(u, env("TRINO_PASSWORD", bat_buoc=True)))
            self._k = trino.dbapi.connect(**kw)
        return self._k

    def hoi(self, ten, sql):
        """Danh sách dict. Cùng câu SQL thì đọc lại từ đệm (xoá đệm: --lam-moi)."""
        f = os.path.join(self.dem, f"{ten}-{hashlib.sha1(sql.encode()).hexdigest()[:10]}.json.gz")
        if os.path.exists(f) and not self.lam_moi:
            with gzip.open(f, "rt", encoding="utf-8") as g:
                return json.load(g)
        t0 = time.time()
        print(f"  Trino: đọc {ten}...", end=" ", flush=True)
        import urllib3
        urllib3.disable_warnings()
        c = self._ket_noi().cursor()
        try:
            c.execute(sql)
            hang = c.fetchall()
        except Exception as e:  # noqa: BLE001
            print()
            sys.exit(f"LỖI đọc {ten} từ Trino: {str(e)[:500]}")
        cot = [d[0] for d in c.description]
        kq = [dict(zip(cot, h)) for h in hang]
        with gzip.open(f + ".tmp", "wt", encoding="utf-8") as g:
            json.dump(kq, g, ensure_ascii=False)
        os.replace(f + ".tmp", f)
        print(f"{len(kq):,} dòng, {time.time() - t0:.0f} s", flush=True)
        return kq

    # ---------------------------------------------------------------- Olist (BR)
    def olist_don(self, tu, den_sau):
        return self.hoi("olist_don", f"""
            SELECT o.order_id, o.order_purchase_timestamp AS ts, o.order_status AS status,
                   c.customer_unique_id AS khach, c.customer_city AS city, c.customer_state AS state
            FROM {moi('olist__orders')} o JOIN {moi('olist__customers')} c ON o.customer_id = c.customer_id
            WHERE o.order_purchase_timestamp >= '{tu}' AND o.order_purchase_timestamp < '{den_sau}'""")

    def olist_hang(self, tu, den_sau):
        return self.hoi("olist_hang", f"""
            SELECT i.order_id, i.product_id, i.price, i.freight_value, p.product_category_name AS cat
            FROM {moi('olist__order_items')} i
            JOIN {moi('olist__orders')} o ON i.order_id = o.order_id
            LEFT JOIN {moi('olist__products')} p ON p.product_id = i.product_id
            WHERE o.order_purchase_timestamp >= '{tu}' AND o.order_purchase_timestamp < '{den_sau}'""")

    def olist_tra(self, tu, den_sau):
        return self.hoi("olist_tra", f"""
            SELECT pm.order_id, pm.payment_type FROM {moi('olist__order_payments')} pm
            JOIN {moi('olist__orders')} o ON pm.order_id = o.order_id
            WHERE pm.payment_sequential = '1'
              AND o.order_purchase_timestamp >= '{tu}' AND o.order_purchase_timestamp < '{den_sau}'""")

    def olist_sp(self):
        return self.hoi("olist_sp", f"""
            SELECT i.product_id AS id, max(p.product_category_name) AS cat, count(*) AS n,
                   approx_percentile(try_cast(i.price AS double), 0.5) AS gia
            FROM {moi('olist__order_items')} i LEFT JOIN {moi('olist__products')} p ON p.product_id = i.product_id
            WHERE try_cast(i.price AS double) > 0 GROUP BY 1""")

    def olist_khach(self):
        return self.hoi("olist_khach", f"""
            SELECT DISTINCT customer_unique_id AS khach, customer_city AS city, customer_state AS state
            FROM {moi('olist__customers')} ORDER BY 1 LIMIT 30000""")

    # ---------------------------------------------------------------- UCI (UK)
    def uci_hoa_don(self, tu, den_sau):
        return self.hoi("uci_hoa_don", f"""
            SELECT invoice, stockcode, description, quantity, invoicedate AS ts, price, customer_id, country
            FROM {moi_file('uci_retail__invoices')}
            WHERE invoicedate >= '{tu}' AND invoicedate < '{den_sau}' AND invoice NOT LIKE 'C%'""")

    def uci_sp(self):
        return self.hoi("uci_sp", f"""
            SELECT stockcode AS id, description AS ten, count(*) AS n,
                   approx_percentile(try_cast(price AS double), 0.5) AS gia
            FROM {moi_file('uci_retail__invoices')}
            WHERE regexp_like(stockcode, '^[0-9]{{5}}') AND invoice NOT LIKE 'C%'
              AND try_cast(price AS double) > 0 AND description IS NOT NULL
            GROUP BY 1, 2""")

    def uci_khach(self):
        return self.hoi("uci_khach", f"""
            SELECT customer_id AS khach, max(country) AS country FROM {moi_file('uci_retail__invoices')}
            WHERE customer_id IS NOT NULL AND customer_id <> '' GROUP BY 1""")

    # ---------------------------------------------------------------- Amazon (catalog VN, US)
    def _catalog_sql(self, n, seed):
        return f"""
            WITH m AS (
              SELECT parent_asin, title, store, main_category, categories,
                     json_extract_scalar(details, '$.Brand') AS brand,
                     try_cast(price AS double) AS gia, try_cast(rating_number AS bigint) AS rn,
                     regexp_extract(_file_path, 'amazon/meta/([^/]+)/', 1) AS nhom,
                     row_number() OVER (PARTITION BY parent_asin ORDER BY _ingest_ts DESC) AS k
              FROM {moi_file('amazon__item_metadata')}),
            r AS (SELECT parent_asin FROM amazon__reviews GROUP BY 1 HAVING count(*) >= 3)
            SELECT m.parent_asin AS id, m.title AS ten, coalesce(m.brand, m.store) AS hang, m.main_category,
                   m.categories, m.gia, coalesce(m.rn, 0) AS rn, m.nhom
            FROM m JOIN r ON r.parent_asin = m.parent_asin
            WHERE m.k = 1 AND m.gia BETWEEN 1 AND 1500 AND length(m.title) BETWEEN 5 AND 400
            ORDER BY xxhash64(to_utf8(m.parent_asin || '{seed}')) LIMIT {n}"""

    def amazon_catalog(self, n, seed):
        return self.hoi("amazon_catalog", self._catalog_sql(n, seed))

    def amazon_review(self, n, seed):
        return self.hoi("amazon_review", f"""
            WITH c AS ({self._catalog_sql(n, seed)}),
            r AS (SELECT parent_asin, try_cast(rating AS double) AS diem, title, text,
                         row_number() OVER (PARTITION BY parent_asin, try_cast(rating AS double)
                                            ORDER BY xxhash64(to_utf8(coalesce(user_id, '') || coalesce(timestamp, '')))) AS k
                  FROM amazon__reviews WHERE parent_asin IN (SELECT id FROM c))
            SELECT parent_asin AS id, diem, title, text FROM r
            WHERE k <= 2 AND diem BETWEEN 1 AND 5 AND length(text) BETWEEN 20 AND 1500""")

    def bitext(self):
        return self.hoi("bitext", f"SELECT intent, instruction FROM {moi_file('bitext__corpus')} "
                                  "WHERE instruction IS NOT NULL AND intent IS NOT NULL")
