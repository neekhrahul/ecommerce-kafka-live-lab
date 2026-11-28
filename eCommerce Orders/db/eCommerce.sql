-- =====================================================================
-- E-commerce schema (PostgreSQL 12+)
-- Tables: products, orders, order_details, payments, invoices
-- All objects live in the "app" schema (must already exist), not public.
-- =====================================================================

BEGIN;

SET LOCAL search_path TO app;   -- scope everything below to the app schema

DROP TABLE IF EXISTS invoices      CASCADE;
DROP TABLE IF EXISTS payments      CASCADE;
DROP TABLE IF EXISTS order_details CASCADE;
DROP TABLE IF EXISTS orders        CASCADE;
DROP TABLE IF EXISTS products      CASCADE;

-- ---------------------------------------------------------------------
-- 1. PRODUCTS : catalogue with category and inventory
-- ---------------------------------------------------------------------
CREATE TABLE products (
    product_id      INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku             VARCHAR(50)    NOT NULL UNIQUE,
    product_name    VARCHAR(200)   NOT NULL,
    category        VARCHAR(100)   NOT NULL,
    description     TEXT,
    unit_price      NUMERIC(12,2)  NOT NULL CHECK (unit_price >= 0),
    tax_rate        NUMERIC(5,2)   NOT NULL DEFAULT 18.00 CHECK (tax_rate BETWEEN 0 AND 100),  -- %
    stock_quantity  INT            NOT NULL DEFAULT 0 CHECK (stock_quantity >= 0),
    reorder_level   INT            NOT NULL DEFAULT 10 CHECK (reorder_level >= 0),
    is_active       BOOLEAN        NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX idx_products_category ON products (category);

-- ---------------------------------------------------------------------
-- 2. ORDERS : one row per order with item count, tax and totals
-- ---------------------------------------------------------------------
CREATE TABLE orders (
    order_id         INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_number     VARCHAR(30)    NOT NULL UNIQUE,
    customer_name    VARCHAR(150)   NOT NULL,
    customer_email   VARCHAR(150)   NOT NULL,
    shipping_address TEXT           NOT NULL,
    order_date       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    total_items      INT            NOT NULL CHECK (total_items > 0),      -- sum of quantities
    subtotal         NUMERIC(12,2)  NOT NULL CHECK (subtotal >= 0),
    discount_amount  NUMERIC(12,2)  NOT NULL DEFAULT 0 CHECK (discount_amount >= 0),
    tax_amount       NUMERIC(12,2)  NOT NULL CHECK (tax_amount >= 0),
    total_amount     NUMERIC(12,2)  NOT NULL CHECK (total_amount >= 0),
    currency         CHAR(3)        NOT NULL DEFAULT 'INR',
    order_status     VARCHAR(20)    NOT NULL DEFAULT 'PENDING'
                     CHECK (order_status IN ('PENDING','CONFIRMED','SHIPPED','DELIVERED','CANCELLED','RETURNED')),
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    CONSTRAINT chk_order_total
        CHECK (total_amount = subtotal - discount_amount + tax_amount)
);

CREATE INDEX idx_orders_order_date ON orders (order_date);
CREATE INDEX idx_orders_status     ON orders (order_status);

-- ---------------------------------------------------------------------
-- 3. ORDER_DETAILS : one row per line item (FK -> orders, products)
-- ---------------------------------------------------------------------
CREATE TABLE order_details (
    order_detail_id  INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id         INT            NOT NULL REFERENCES orders(order_id)     ON DELETE CASCADE,
    product_id       INT            NOT NULL REFERENCES products(product_id) ON DELETE RESTRICT,
    quantity         INT            NOT NULL CHECK (quantity > 0),
    unit_price       NUMERIC(12,2)  NOT NULL CHECK (unit_price >= 0),   -- price at time of order
    tax_rate         NUMERIC(5,2)   NOT NULL CHECK (tax_rate BETWEEN 0 AND 100),
    line_subtotal    NUMERIC(12,2)  GENERATED ALWAYS AS (quantity * unit_price) STORED,
    line_tax         NUMERIC(12,2)  GENERATED ALWAYS AS (ROUND(quantity * unit_price * tax_rate / 100, 2)) STORED,
    line_total       NUMERIC(12,2)  GENERATED ALWAYS AS (quantity * unit_price + ROUND(quantity * unit_price * tax_rate / 100, 2)) STORED,
    CONSTRAINT uq_order_product UNIQUE (order_id, product_id)
);

CREATE INDEX idx_order_details_order   ON order_details (order_id);
CREATE INDEX idx_order_details_product ON order_details (product_id);

-- ---------------------------------------------------------------------
-- 4. PAYMENTS : payment attempts / transactions per order
-- ---------------------------------------------------------------------
CREATE TABLE payments (
    payment_id        INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id          INT            NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    payment_mode      VARCHAR(20)    NOT NULL
                      CHECK (payment_mode IN ('UPI','CREDIT_CARD','DEBIT_CARD','NET_BANKING','WALLET','COD')),
    payment_gateway   VARCHAR(50),                       -- e.g. Razorpay, Stripe, PayU
    transaction_id    VARCHAR(100)   UNIQUE,             -- gateway txn reference (NULL for unpaid COD)
    amount            NUMERIC(12,2)  NOT NULL CHECK (amount >= 0),
    currency          CHAR(3)        NOT NULL DEFAULT 'INR',
    payment_status    VARCHAR(20)    NOT NULL DEFAULT 'INITIATED'
                      CHECK (payment_status IN ('INITIATED','SUCCESS','FAILED','PENDING','REFUNDED')),
    card_last4        CHAR(4),                           -- never store full card numbers
    upi_vpa           VARCHAR(100),
    gateway_response  JSONB,                             -- raw response for audit
    paid_at           TIMESTAMPTZ,
    created_at        TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX idx_payments_order  ON payments (order_id);
CREATE INDEX idx_payments_status ON payments (payment_status);

-- ---------------------------------------------------------------------
-- 5. INVOICES : one invoice per order
-- ---------------------------------------------------------------------
CREATE TABLE invoices (
    invoice_id       INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    invoice_number   VARCHAR(30)    NOT NULL UNIQUE,
    order_id         INT            NOT NULL UNIQUE REFERENCES orders(order_id) ON DELETE RESTRICT,
    payment_id       INT            REFERENCES payments(payment_id),
    invoice_date     DATE           NOT NULL DEFAULT CURRENT_DATE,
    due_date         DATE,
    billing_name     VARCHAR(150)   NOT NULL,
    billing_address  TEXT           NOT NULL,
    gstin            VARCHAR(15),                        -- buyer GSTIN (B2B), optional
    subtotal         NUMERIC(12,2)  NOT NULL,
    discount_amount  NUMERIC(12,2)  NOT NULL DEFAULT 0,
    tax_amount       NUMERIC(12,2)  NOT NULL,
    total_amount     NUMERIC(12,2)  NOT NULL,
    invoice_status   VARCHAR(20)    NOT NULL DEFAULT 'ISSUED'
                     CHECK (invoice_status IN ('DRAFT','ISSUED','PAID','CANCELLED')),
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX idx_invoices_invoice_date ON invoices (invoice_date);

-- =====================================================================
-- SAMPLE DATA
-- =====================================================================

-- Products (IDs 1..5)
INSERT INTO products (sku, product_name, category, description, unit_price, tax_rate, stock_quantity, reorder_level) VALUES
('ELEC-MSE-001', 'Wireless Mouse',          'Electronics',    '2.4GHz ergonomic wireless mouse', 799.00, 18.00, 150, 20),
('ELEC-KBD-002', 'Mechanical Keyboard',     'Electronics',    'RGB backlit, blue switches',     3499.00, 18.00,  80, 10),
('APP-TSH-003',  'Cotton T-Shirt',          'Apparel',        '100% cotton, round neck',         499.00, 18.00, 300, 50),
('FTW-RUN-004',  'Running Shoes',           'Footwear',       'Lightweight mesh running shoes', 2999.00, 18.00, 120, 15),
('HOM-BTL-005',  'Stainless Water Bottle',  'Home & Kitchen', '1L insulated steel bottle',       649.00, 18.00, 200, 25);

-- Orders (IDs 1..3)
--  #1: 2 x Mouse (1598.00) + 1 x Keyboard (3499.00) = 5097.00, tax 917.46
--  #2: 3 x T-Shirt (1497.00) + 1 x Shoes (2999.00) = 4496.00, tax 809.28
--  #3: 2 x Bottle (1298.00)                         = 1298.00, tax 233.64
INSERT INTO orders (order_number, customer_name, customer_email, shipping_address, order_date,
                    total_items, subtotal, discount_amount, tax_amount, total_amount, order_status) VALUES
('ORD-2026-0001', 'Aarav Sharma', 'aarav.sharma@example.com', '12 MG Road, Bengaluru, KA 560001',  '2026-11-20 10:15:00+05:30', 3, 5097.00, 0, 917.46, 6014.46, 'DELIVERED'),
('ORD-2026-0002', 'Priya Nair',   'priya.nair@example.com',   '45 Marine Drive, Mumbai, MH 400002', '2026-11-21 14:40:00+05:30', 4, 4496.00, 0, 809.28, 5305.28, 'SHIPPED'),
('ORD-2026-0003', 'Rohan Gupta',  'rohan.gupta@example.com',  '8 Park Street, Kolkata, WB 700016',  '2026-11-22 09:05:00+05:30', 2, 1298.00, 0, 233.64, 1531.64, 'CONFIRMED');

-- Order details (line_subtotal / line_tax / line_total are auto-computed)
INSERT INTO order_details (order_id, product_id, quantity, unit_price, tax_rate) VALUES
(1, 1, 2,  799.00, 18.00),
(1, 2, 1, 3499.00, 18.00),
(2, 3, 3,  499.00, 18.00),
(2, 4, 1, 2999.00, 18.00),
(3, 5, 2,  649.00, 18.00);

-- Deduct inventory for the ordered quantities
UPDATE products p
SET    stock_quantity = p.stock_quantity - d.qty,
       updated_at     = now()
FROM  (SELECT product_id, SUM(quantity) AS qty FROM order_details GROUP BY product_id) d
WHERE  p.product_id = d.product_id;

-- Payments
INSERT INTO payments (order_id, payment_mode, payment_gateway, transaction_id, amount, payment_status,
                      card_last4, upi_vpa, gateway_response, paid_at) VALUES
(1, 'UPI',         'Razorpay', 'pay_RZP8f3K2LmQ91x', 6014.46, 'SUCCESS', NULL,   'aarav@okhdfc',
    '{"bank_ref":"UTR602611201015","method":"upi"}',   '2026-11-20 10:16:12+05:30'),
(2, 'CREDIT_CARD', 'Stripe',   'pi_3QxT7bLk9Zp2Aa',   5305.28, 'SUCCESS', '4242', NULL,
    '{"auth_code":"A1B2C3","network":"VISA"}',        '2026-11-21 14:41:03+05:30'),
(3, 'COD',         NULL,       NULL,                  1531.64, 'PENDING', NULL,   NULL,
    NULL,                                              NULL);

-- Invoices (one per order)
INSERT INTO invoices (invoice_number, order_id, payment_id, invoice_date, due_date, billing_name, billing_address,
                      subtotal, discount_amount, tax_amount, total_amount, invoice_status) VALUES
('INV-2026-0001', 1, 1, '2026-11-20', '2026-11-20', 'Aarav Sharma', '12 MG Road, Bengaluru, KA 560001',  5097.00, 0, 917.46, 6014.46, 'PAID'),
('INV-2026-0002', 2, 2, '2026-11-21', '2026-11-21', 'Priya Nair',   '45 Marine Drive, Mumbai, MH 400002', 4496.00, 0, 809.28, 5305.28, 'PAID'),
('INV-2026-0003', 3, 3, '2026-11-22', '2026-11-29', 'Rohan Gupta',  '8 Park Street, Kolkata, WB 700016',  1298.00, 0, 233.64, 1531.64, 'ISSUED');

COMMIT;

-- =====================================================================
-- Sanity check: order header totals should match the sum of line items
-- =====================================================================
-- SELECT o.order_number, o.total_items, o.subtotal, o.tax_amount, o.total_amount,
--        SUM(d.quantity) AS calc_items, SUM(d.line_subtotal) AS calc_subtotal,
--        SUM(d.line_tax) AS calc_tax, SUM(d.line_total) AS calc_total
-- FROM   orders o JOIN order_details d USING (order_id)
-- GROUP  BY o.order_id ORDER BY o.order_id;
