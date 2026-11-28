# eCommerce Orders: random order generator

This project creates the **source database** for the pipeline and fills it with realistic random orders. The [eCommerce Streaming](../eCommerce%20Streaming/README.md) producer then picks those orders up and publishes them to Kafka.

All tables live in the **`app` schema**, not `public`. The connection sets the session `search_path` to the schema named by `DB_SCHEMA` in `.env` (default `app`), so the code never touches `public`.

---

## Files

| File | Purpose |
|---|---|
| `db/eCommerce.sql` | Creates the five tables in `app` (`products`, `orders`, `order_details`, `payments`, `invoices`) and loads 5 products and 3 sample orders. **Drops and recreates the tables.** |
| `codebase/.env.example` | Template for the connection settings. Copy it to `codebase/.env`. |
| `codebase/db_connection.py` | Reads `.env` and opens the PostgreSQL connection with `search_path` set to `DB_SCHEMA`. Run it on its own to test the connection. |
| `codebase/order_generator.py` | One insert function per table, plus the order generator. Asks how many orders to create. |
| `codebase/requirements.txt` | Python packages: `psycopg2-binary` (PostgreSQL driver) and `python-dotenv`. |

---

## Data model

```mermaid
erDiagram
    products ||--o{ order_details : "ordered as"
    orders   ||--|{ order_details : contains
    orders   ||--o{ payments      : "paid by"
    orders   ||--o| invoices      : "billed by"
    payments |o--o| invoices      : settles
```

- **products:** catalogue with price, tax rate (default 18%), stock and reorder level.
- **orders:** one row per order with item count, subtotal, discount, tax and total. A check constraint enforces `total = subtotal − discount + tax`.
- **order_details:** one row per product in an order. `line_subtotal`, `line_tax` and `line_total` are **generated columns** calculated by the database.
- **payments:** payment attempts with mode (UPI, card, net banking, wallet, COD), gateway, transaction ID and a JSONB gateway response. Only the last 4 card digits are stored.
- **invoices:** one per order.

---

## Setup

### 1. Prepare the database

The `app` schema must exist, created by a user with `CREATE` rights on the database:

```sql
-- connected to the mystore database
CREATE SCHEMA app;
```

Then create the tables. Run this from the `eCommerce Orders` folder. **The script drops and recreates the five tables, so existing data in them is lost.**

```bash
psql -h <host> -U <user> -d mystore -f db/eCommerce.sql
```

On Windows, if `psql` is not on your PATH, call it by its full path, for example `& "C:\Program Files\PostgreSQL\18\bin\psql.exe" ...`.

### 2. Configure the connection

```bash
cd codebase
cp .env.example .env          # PowerShell: Copy-Item .env.example .env
```

Edit `.env`:

| Variable | Example | Meaning |
|---|---|---|
| `DB_HOST` | `localhost` | PostgreSQL server host name or IP |
| `DB_PORT` | `5432` | Server port |
| `DB_NAME` | `mystore` | Database that holds the `app` schema |
| `DB_USER` | `lab_user` | Database user |
| `DB_PASSWORD` | — | That user's password |
| `DB_SCHEMA` | `app` | Schema used as `search_path`. Lowercase letters, digits and `_` only. |
| `DB_CONNECT_TIMEOUT` | `10` | Seconds to wait for the server before giving up |

The user needs `USAGE` on the schema and `SELECT, INSERT, UPDATE` on its tables (see the root README for a ready-made `GRANT` script).

### 3. Install the packages

Use a virtual environment so the packages go to the right interpreter.

**Windows (PowerShell)**

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

**macOS / Linux**

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

---

## Usage

All commands run from the `codebase` folder with the virtual environment active.

### Test the connection

```bash
python db_connection.py
```

Expected output:

```text
Connected successfully.
PostgreSQL 18.x ...
search_path: app
```

If it warns that the schema does not exist yet, create it (setup step 1).

### Generate orders

```bash
python order_generator.py
```

The script asks how many orders to create (1–10,000) and prints one line per order:

```text
How many orders do you want to generate (1-10000)? 3
[1/3] ORD-20261128-9F2C41AB | 2 line(s) | total INR 2120.46 | UPI SUCCESS | SHIPPED
[2/3] ORD-20261128-0D7E3B56 | 1 line(s) | total INR 588.82 | COD PENDING | CONFIRMED
[3/3] ORD-20261128-C41A9E20 | 4 line(s) | total INR 8786.28 | CREDIT_CARD FAILED | PENDING
Done: generated 3 order(s).
```

Press `Ctrl+C` at the prompt to cancel. Each order is committed on its own, so stopping halfway keeps the orders already written.

---

## What one generated order contains

All of these are written in **one transaction**, so an order is saved completely or not at all:

- **orders:** a random customer and address, with 1–4 distinct products of 1–3 units each. Subtotals of INR 5,000 or more have a 30% chance of a 10% discount.
- **order_details:** one row per product. The database calculates the line amounts.
- **products:** stock is reduced by the quantity ordered. When it falls below `reorder_level`, 200 units are added.
- **payments:** a random payment mode. COD stays `PENDING`. Online payments succeed 90% of the time (`SUCCESS`, with gateway, transaction ID and `paid_at`); the rest are `FAILED`.
- **invoices:** one per order, with the same amounts.

| Payment outcome | Order status | Invoice status | Due date |
|---|---|---|---|
| Online, SUCCESS | CONFIRMED, SHIPPED or DELIVERED | PAID | invoice date |
| Online, FAILED | PENDING | DRAFT | invoice date |
| COD, PENDING | CONFIRMED or SHIPPED | ISSUED | invoice date + 7 days |

Order and invoice numbers share a suffix, for example `ORD-20261122-1A2B3C4D` and `INV-20261122-1A2B3C4D`.

If the `products` table is empty, the generator first adds 10 sample products. The first five match `eCommerce.sql`.

---

## Tuning

Constants at the top of `codebase/order_generator.py`:

| Constant | Default | Meaning |
|---|---|---|
| `MAX_ORDERS_PER_RUN` | `10_000` | Largest count accepted at the prompt |
| `MAX_LINES_PER_ORDER` | `4` | Most distinct products in one order |
| `MAX_QUANTITY_PER_LINE` | `3` | Most units of one product in an order |
| `DISCOUNT_THRESHOLD` | `5000.00` | Subtotal at which a discount becomes possible |
| `DISCOUNT_RATE` / `DISCOUNT_CHANCE` | `0.10` / `0.3` | Discount size and probability |
| `FAILED_PAYMENT_CHANCE` | `0.1` | Share of online payments that fail |
| `COD_DUE_DAYS` | `7` | Invoice due date offset for COD orders |
| `RESTOCK_QUANTITY` | `200` | Units added when stock falls below the reorder level |

To change the names, cities, products, gateways or UPI handles, edit the sample-data lists in the same file.

---

## Starting over

Run `db/eCommerce.sql` again to drop all generated data and reload the sample rows. If the streaming producer is in use, also reset its watermark so it sends the orders again (see the [eCommerce Streaming README](../eCommerce%20Streaming/README.md#replaying-and-resetting)).
