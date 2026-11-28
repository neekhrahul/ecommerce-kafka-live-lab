"""Generate random eCommerce orders into PostgreSQL (psycopg2).

The tables and columns follow db/eCommerce.sql, so run that script first.
Each generated order is written in one transaction:
    orders -> order_details -> product stock update -> payments -> invoices

Run:  python order_generator.py
"""

import random
import secrets
from contextlib import closing
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from psycopg2.extras import Json

from db_connection import get_connection

MAX_ORDERS_PER_RUN = 10_000
MAX_LINES_PER_ORDER = 4
MAX_QUANTITY_PER_LINE = 3
DISCOUNT_THRESHOLD = Decimal("5000.00")  # orders at or above this subtotal may get a discount
DISCOUNT_RATE = Decimal("0.10")
DISCOUNT_CHANCE = 0.3
FAILED_PAYMENT_CHANCE = 0.1
COD_DUE_DAYS = 7
RESTOCK_QUANTITY = 200  # added when stock falls below the product's reorder level

TABLES = ("products", "orders", "order_details", "payments", "invoices")
CENT = Decimal("0.01")

# ---------------------------------------------------------------------
# Sample data used to build random orders
# ---------------------------------------------------------------------
FIRST_NAMES = ["Aarav", "Priya", "Rohan", "Ananya", "Vikram", "Sneha", "Arjun", "Kavya",
               "Ishaan", "Meera", "Aditya", "Diya", "Karan", "Neha", "Siddharth", "Pooja"]
LAST_NAMES = ["Sharma", "Nair", "Gupta", "Iyer", "Reddy", "Patel", "Mehta", "Singh",
              "Das", "Rao", "Kapoor", "Joshi", "Menon", "Verma", "Bose", "Kulkarni"]
ADDRESSES = [  # (street, city, state code, PIN)
    ("MG Road", "Bengaluru", "KA", "560001"),
    ("Marine Drive", "Mumbai", "MH", "400002"),
    ("Park Street", "Kolkata", "WB", "700016"),
    ("Anna Salai", "Chennai", "TN", "600002"),
    ("Connaught Place", "New Delhi", "DL", "110001"),
    ("Banjara Hills", "Hyderabad", "TS", "500034"),
    ("FC Road", "Pune", "MH", "411004"),
    ("CG Road", "Ahmedabad", "GJ", "380009"),
    ("MI Road", "Jaipur", "RJ", "302001"),
    ("Hazratganj", "Lucknow", "UP", "226001"),
]

# Used only when the products table is empty. The first five match db/eCommerce.sql.
PRODUCT_CATALOGUE = [
    ("ELEC-MSE-001", "Wireless Mouse", "Electronics", "2.4GHz ergonomic wireless mouse", "799.00", 150, 20),
    ("ELEC-KBD-002", "Mechanical Keyboard", "Electronics", "RGB backlit, blue switches", "3499.00", 80, 10),
    ("APP-TSH-003", "Cotton T-Shirt", "Apparel", "100% cotton, round neck", "499.00", 300, 50),
    ("FTW-RUN-004", "Running Shoes", "Footwear", "Lightweight mesh running shoes", "2999.00", 120, 15),
    ("HOM-BTL-005", "Stainless Water Bottle", "Home & Kitchen", "1L insulated steel bottle", "649.00", 200, 25),
    ("ELEC-HPH-006", "Bluetooth Headphones", "Electronics", "Over-ear, 30h battery", "2499.00", 100, 15),
    ("APP-JNS-007", "Slim Fit Jeans", "Apparel", "Stretch denim, mid rise", "1299.00", 180, 30),
    ("FTW-SND-008", "Casual Sandals", "Footwear", "Cushioned everyday sandals", "899.00", 150, 20),
    ("HOM-MUG-009", "Ceramic Coffee Mug", "Home & Kitchen", "350ml, microwave safe", "299.00", 250, 40),
    ("BKS-NTB-010", "A5 Ruled Notebook", "Stationery", "200 pages, hard cover", "199.00", 400, 60),
]

PAYMENT_MODES = ["UPI", "CREDIT_CARD", "DEBIT_CARD", "NET_BANKING", "WALLET", "COD"]
GATEWAYS = {"Razorpay": "pay_", "Stripe": "pi_", "PayU": "payu_", "Cashfree": "cf_"}  # name -> txn prefix
UPI_HANDLES = ["okhdfc", "oksbi", "okicici", "ybl", "paytm"]
CARD_NETWORKS = ["VISA", "MASTERCARD", "RUPAY"]
FAILURE_REASONS = ["INSUFFICIENT_FUNDS", "BANK_DECLINED", "TIMEOUT", "AUTHENTICATION_FAILED"]


def money(value) -> Decimal:
    """Round to 2 decimals the way PostgreSQL ROUND(numeric, 2) does."""
    return Decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


# =====================================================================
# Insert methods: one per table. Each takes a psycopg2 cursor and a dict
# of column values, and returns the new row's id. They do not commit;
# the caller decides the transaction boundary.
# =====================================================================
def insert_product(cur, product: dict) -> int:
    """Insert one row into products and return its product_id."""
    cur.execute(
        """
        INSERT INTO products (sku, product_name, category, description,
                              unit_price, tax_rate, stock_quantity, reorder_level)
        VALUES (%(sku)s, %(product_name)s, %(category)s, %(description)s,
                %(unit_price)s, %(tax_rate)s, %(stock_quantity)s, %(reorder_level)s)
        RETURNING product_id
        """,
        product,
    )
    return cur.fetchone()[0]


def insert_order(cur, order: dict) -> int:
    """Insert one row into orders and return its order_id."""
    cur.execute(
        """
        INSERT INTO orders (order_number, customer_name, customer_email, shipping_address,
                            order_date, total_items, subtotal, discount_amount, tax_amount,
                            total_amount, order_status)
        VALUES (%(order_number)s, %(customer_name)s, %(customer_email)s, %(shipping_address)s,
                %(order_date)s, %(total_items)s, %(subtotal)s, %(discount_amount)s, %(tax_amount)s,
                %(total_amount)s, %(order_status)s)
        RETURNING order_id
        """,
        order,
    )
    return cur.fetchone()[0]


def insert_order_detail(cur, detail: dict) -> int:
    """Insert one line item into order_details and return its order_detail_id.

    line_subtotal, line_tax and line_total are generated by the database.
    """
    cur.execute(
        """
        INSERT INTO order_details (order_id, product_id, quantity, unit_price, tax_rate)
        VALUES (%(order_id)s, %(product_id)s, %(quantity)s, %(unit_price)s, %(tax_rate)s)
        RETURNING order_detail_id
        """,
        detail,
    )
    return cur.fetchone()[0]


def insert_payment(cur, payment: dict) -> int:
    """Insert one row into payments and return its payment_id."""
    cur.execute(
        """
        INSERT INTO payments (order_id, payment_mode, payment_gateway, transaction_id, amount,
                              payment_status, card_last4, upi_vpa, gateway_response, paid_at)
        VALUES (%(order_id)s, %(payment_mode)s, %(payment_gateway)s, %(transaction_id)s, %(amount)s,
                %(payment_status)s, %(card_last4)s, %(upi_vpa)s, %(gateway_response)s, %(paid_at)s)
        RETURNING payment_id
        """,
        payment,
    )
    return cur.fetchone()[0]


def insert_invoice(cur, invoice: dict) -> int:
    """Insert one row into invoices and return its invoice_id."""
    cur.execute(
        """
        INSERT INTO invoices (invoice_number, order_id, payment_id, invoice_date, due_date,
                              billing_name, billing_address, subtotal, discount_amount,
                              tax_amount, total_amount, invoice_status)
        VALUES (%(invoice_number)s, %(order_id)s, %(payment_id)s, %(invoice_date)s, %(due_date)s,
                %(billing_name)s, %(billing_address)s, %(subtotal)s, %(discount_amount)s,
                %(tax_amount)s, %(total_amount)s, %(invoice_status)s)
        RETURNING invoice_id
        """,
        invoice,
    )
    return cur.fetchone()[0]


# =====================================================================
# Helpers
# =====================================================================
def check_schema(cur) -> None:
    """Stop with a clear message if the schema or any table from db/eCommerce.sql is missing."""
    cur.execute("SELECT current_setting('search_path'), current_schema()")
    search_path, schema = cur.fetchone()
    if schema is None:
        raise SystemExit(f"Schema {search_path!r} does not exist in this database. "
                         "Check DB_SCHEMA in .env, or ask the database owner to create it.")
    missing = []
    for table in TABLES:
        cur.execute("SELECT to_regclass(%s)", (table,))
        if cur.fetchone()[0] is None:
            missing.append(table)
    if missing:
        raise SystemExit(f"Missing tables: {', '.join(missing)}. "
                         "Run db/eCommerce.sql against this database first.")


def seed_products_if_empty(cur) -> bool:
    """Fill the products table from PRODUCT_CATALOGUE when it has no rows. Returns True if seeded."""
    cur.execute("SELECT EXISTS (SELECT 1 FROM products)")
    if cur.fetchone()[0]:
        return False
    for sku, name, category, description, price, stock, reorder in PRODUCT_CATALOGUE:
        insert_product(cur, {
            "sku": sku, "product_name": name, "category": category,
            "description": description, "unit_price": Decimal(price),
            "tax_rate": Decimal("18.00"), "stock_quantity": stock, "reorder_level": reorder,
        })
    return True


def fetch_products_in_stock(cur) -> list[dict]:
    cur.execute(
        """
        SELECT product_id, unit_price, tax_rate, stock_quantity
        FROM   products
        WHERE  is_active AND stock_quantity > 0
        """
    )
    return [{"product_id": r[0], "unit_price": r[1], "tax_rate": r[2], "stock_quantity": r[3]}
            for r in cur.fetchall()]


def update_product_stock(cur, product_id: int, quantity: int) -> None:
    """Deduct ordered quantity; top the stock up when it falls below the reorder level."""
    cur.execute(
        """
        UPDATE products
        SET    stock_quantity = stock_quantity - %(qty)s
                                + CASE WHEN stock_quantity - %(qty)s < reorder_level
                                       THEN %(restock)s ELSE 0 END,
               updated_at     = now()
        WHERE  product_id = %(product_id)s
        """,
        {"qty": quantity, "restock": RESTOCK_QUANTITY, "product_id": product_id},
    )


def random_customer() -> dict:
    first, last = random.choice(FIRST_NAMES), random.choice(LAST_NAMES)
    street, city, state, pin = random.choice(ADDRESSES)
    return {
        "name": f"{first} {last}",
        "email": f"{first}.{last}{random.randint(1, 999)}@example.com".lower(),
        "address": f"{random.randint(1, 250)} {street}, {city}, {state} {pin}",
    }


def build_lines(products: list[dict]) -> list[dict]:
    """Pick 1..MAX_LINES_PER_ORDER distinct products with quantities and amounts."""
    count = min(len(products), random.randint(1, MAX_LINES_PER_ORDER))
    lines = []
    for p in random.sample(products, count):
        quantity = random.randint(1, min(MAX_QUANTITY_PER_LINE, p["stock_quantity"]))
        line_subtotal = quantity * p["unit_price"]
        lines.append({
            "product_id": p["product_id"],
            "quantity": quantity,
            "unit_price": p["unit_price"],
            "tax_rate": p["tax_rate"],
            "line_subtotal": line_subtotal,
            # Same formula as the generated column order_details.line_tax.
            "line_tax": money(line_subtotal * p["tax_rate"] / 100),
        })
    return lines


def build_payment(total: Decimal, order_date: datetime) -> tuple[dict, str, str]:
    """Return (payment fields, order_status, invoice_status) for a random payment outcome."""
    mode = random.choice(PAYMENT_MODES)
    payment = {"payment_mode": mode, "amount": total, "payment_gateway": None,
               "transaction_id": None, "card_last4": None, "upi_vpa": None,
               "gateway_response": None, "paid_at": None}

    if mode == "COD":
        payment["payment_status"] = "PENDING"
        return payment, random.choice(["CONFIRMED", "SHIPPED"]), "ISSUED"

    gateway, prefix = random.choice(list(GATEWAYS.items()))
    payment["payment_gateway"] = gateway
    payment["transaction_id"] = prefix + secrets.token_hex(8)
    if mode == "UPI":
        payment["upi_vpa"] = f"user{random.randint(100, 9999)}@{random.choice(UPI_HANDLES)}"
    elif mode in ("CREDIT_CARD", "DEBIT_CARD"):
        payment["card_last4"] = f"{random.randint(0, 9999):04d}"

    if random.random() < FAILED_PAYMENT_CHANCE:
        payment["payment_status"] = "FAILED"
        payment["gateway_response"] = Json({"method": mode.lower(),
                                            "error_code": random.choice(FAILURE_REASONS)})
        return payment, "PENDING", "DRAFT"

    payment["payment_status"] = "SUCCESS"
    payment["paid_at"] = order_date + timedelta(seconds=random.randint(5, 120))
    response = {"method": mode.lower(), "bank_ref": f"UTR{random.randint(10**11, 10**12 - 1)}"}
    if payment["card_last4"]:
        response["network"] = random.choice(CARD_NETWORKS)
    payment["gateway_response"] = Json(response)
    return payment, random.choice(["CONFIRMED", "SHIPPED", "DELIVERED"]), "PAID"


# =====================================================================
# Main order generator: calls every insert method for one order
# =====================================================================
def generate_order(cur) -> str:
    """Write one complete random order using `cur` and return a one-line summary.

    Does not commit: the caller wraps it in a transaction.
    """
    products = fetch_products_in_stock(cur)
    if not products:
        raise RuntimeError("No active products in stock.")

    customer = random_customer()
    lines = build_lines(products)
    order_date = datetime.now().astimezone()
    suffix = f"{order_date:%Y%m%d}-{secrets.token_hex(4).upper()}"

    subtotal = sum(line["line_subtotal"] for line in lines)
    tax_amount = sum(line["line_tax"] for line in lines)
    discount = Decimal("0.00")
    if subtotal >= DISCOUNT_THRESHOLD and random.random() < DISCOUNT_CHANCE:
        discount = money(subtotal * DISCOUNT_RATE)
    total = subtotal - discount + tax_amount  # must satisfy orders.chk_order_total

    payment, order_status, invoice_status = build_payment(total, order_date)

    order_id = insert_order(cur, {
        "order_number": f"ORD-{suffix}",
        "customer_name": customer["name"],
        "customer_email": customer["email"],
        "shipping_address": customer["address"],
        "order_date": order_date,
        "total_items": sum(line["quantity"] for line in lines),
        "subtotal": subtotal,
        "discount_amount": discount,
        "tax_amount": tax_amount,
        "total_amount": total,
        "order_status": order_status,
    })

    for line in lines:
        insert_order_detail(cur, {
            "order_id": order_id,
            "product_id": line["product_id"],
            "quantity": line["quantity"],
            "unit_price": line["unit_price"],
            "tax_rate": line["tax_rate"],
        })
        update_product_stock(cur, line["product_id"], line["quantity"])

    payment_id = insert_payment(cur, {"order_id": order_id, **payment})

    insert_invoice(cur, {
        "invoice_number": f"INV-{suffix}",
        "order_id": order_id,
        "payment_id": payment_id,
        "invoice_date": order_date.date(),
        "due_date": order_date.date() + timedelta(
            days=COD_DUE_DAYS if payment["payment_mode"] == "COD" else 0),
        "billing_name": customer["name"],
        "billing_address": customer["address"],
        "subtotal": subtotal,
        "discount_amount": discount,
        "tax_amount": tax_amount,
        "total_amount": total,
        "invoice_status": invoice_status,
    })

    return (f"ORD-{suffix} | {len(lines)} line(s) | total INR {total} | "
            f"{payment['payment_mode']} {payment['payment_status']} | {order_status}")


def generate_orders(count: int) -> None:
    """Generate `count` orders, each committed in its own transaction."""
    with closing(get_connection()) as conn:
        # `with conn:` commits on success and rolls back on an exception.
        with conn, conn.cursor() as cur:
            check_schema(cur)
            if seed_products_if_empty(cur):
                print(f"Products table was empty: added {len(PRODUCT_CATALOGUE)} products.")

        for i in range(1, count + 1):
            with conn, conn.cursor() as cur:
                summary = generate_order(cur)
            print(f"[{i}/{count}] {summary}")
    print(f"Done: generated {count} order(s).")


def ask_order_count() -> int:
    """Ask the user how many orders to generate, until the answer is valid."""
    while True:
        raw = input(f"How many orders do you want to generate (1-{MAX_ORDERS_PER_RUN})? ").strip()
        if raw.isdigit() and 1 <= int(raw) <= MAX_ORDERS_PER_RUN:
            return int(raw)
        print(f"Please enter a whole number between 1 and {MAX_ORDERS_PER_RUN}.")


def main() -> None:
    try:
        count = ask_order_count()
    except (KeyboardInterrupt, EOFError):
        print("\nCancelled.")
        return
    generate_orders(count)


if __name__ == "__main__":
    main()
