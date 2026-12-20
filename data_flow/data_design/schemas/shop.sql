-- src-shop-db: nền tảng shop (VN, US). Generator (user shop_app) ghi, NiFi (user nifi_src) đọc theo updated_at.
-- Tạo DB + user + bảng: python3 infra/postgres/tao_shop_db.py  (chạy lại không mất dữ liệu)
-- Tiền theo tiền của thị trường (VN: VND, không số lẻ; US: USD). Thời điểm: timestamptz.
CREATE SCHEMA IF NOT EXISTS shop;

CREATE TABLE IF NOT EXISTS shop.customers (
  customer_id text PRIMARY KEY CHECK (customer_id ~ '^(VN|US)-C-[0-9]{6,}$'),   -- VN-C-000871
  market      text NOT NULL CHECK (market IN ('VN', 'US')),
  full_name   text NOT NULL,
  email_hash  text,                       -- sha256, không lưu email thật
  phone_hash  text,
  province    text,                       -- VN: province_code của seed ref__vn_provinces; US: mã bang (CA, NY)
  city        text,
  signup_ts   timestamptz NOT NULL,
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.products (
  asin           text PRIMARY KEY,        -- = parent_asin của bronze.amazon__item_metadata
  title          text NOT NULL,
  brand          text,
  category_path  text,                    -- 'Home & Kitchen > Kitchen & Dining > Kettles'
  list_price_usd numeric(12,2) NOT NULL CHECK (list_price_usd > 0),
  updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.orders (
  order_id       text PRIMARY KEY CHECK (order_id ~ '^(VN|US)-[0-9]{4}-[0-9]{6,}$'),   -- VN-2026-000123
  market         text NOT NULL CHECK (market IN ('VN', 'US')),
  customer_id    text NOT NULL REFERENCES shop.customers,
  status         text NOT NULL CHECK (status IN ('pending', 'paid', 'shipped', 'delivered', 'canceled', 'returned')),
  currency       text NOT NULL CHECK (currency IN ('VND', 'USD')),
  subtotal       numeric(14,2) NOT NULL,  -- tổng line_total
  shipping_fee   numeric(14,2) NOT NULL DEFAULT 0,
  discount       numeric(14,2) NOT NULL DEFAULT 0,
  total          numeric(14,2) NOT NULL,  -- subtotal + shipping_fee - discount
  payment_method text NOT NULL CHECK (payment_method IN
                   ('cod', 'e_wallet', 'bank_transfer', 'credit_card', 'debit_card', 'paypal')),
  created_at     timestamptz NOT NULL,
  paid_at        timestamptz,
  shipped_at     timestamptz,
  delivered_at   timestamptz,
  canceled_at    timestamptz,
  updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.order_lines (
  order_id   text NOT NULL REFERENCES shop.orders,
  line_no    int  NOT NULL CHECK (line_no >= 1),
  asin       text NOT NULL REFERENCES shop.products,
  quantity   int  NOT NULL CHECK (quantity >= 1),
  unit_price numeric(14,2) NOT NULL,
  line_total numeric(14,2) NOT NULL,      -- quantity * unit_price
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (order_id, line_no)
);

CREATE TABLE IF NOT EXISTS shop.returns (
  return_id    text PRIMARY KEY,          -- VN-R-000045
  order_id     text NOT NULL,
  line_no      int  NOT NULL,
  reason_code  text NOT NULL CHECK (reason_code IN
                 ('damaged', 'wrong_item', 'not_as_described', 'late_delivery', 'changed_mind', 'other')),
  requested_at timestamptz NOT NULL,
  status       text NOT NULL CHECK (status IN ('requested', 'approved', 'refunded', 'rejected')),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (order_id, line_no) REFERENCES shop.order_lines
);

CREATE TABLE IF NOT EXISTS shop.reviews (
  review_id   text PRIMARY KEY,           -- VN-V-000310
  order_id    text NOT NULL,
  line_no     int  NOT NULL,
  customer_id text NOT NULL REFERENCES shop.customers,
  asin        text NOT NULL REFERENCES shop.products,
  rating      int  NOT NULL CHECK (rating BETWEEN 1 AND 5),
  title       text,
  body        text,                       -- lấy mẫu từ review Amazon của đúng asin đó
  created_at  timestamptz NOT NULL,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (order_id, line_no) REFERENCES shop.order_lines
);

-- updated_at luôn do DB đặt: NiFi lấy dữ liệu theo cột này, quên cập nhật là mất thay đổi.
CREATE OR REPLACE FUNCTION shop.dat_updated_at() RETURNS trigger LANGUAGE plpgsql AS
$$BEGIN NEW.updated_at := clock_timestamp(); RETURN NEW; END$$;

DO $$DECLARE t text; BEGIN
  FOREACH t IN ARRAY ARRAY['customers', 'products', 'orders', 'order_lines', 'returns', 'reviews'] LOOP
    EXECUTE format('CREATE OR REPLACE TRIGGER dat_updated_at BEFORE INSERT OR UPDATE ON shop.%I '
                   'FOR EACH ROW EXECUTE FUNCTION shop.dat_updated_at()', t);
    EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON shop.%I (updated_at)', t || '_updated_at', t);
  END LOOP;
END$$;
