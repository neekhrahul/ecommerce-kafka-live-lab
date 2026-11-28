# eCommerce Kafka Live Lab

A small, end-to-end **streaming data pipeline** built with **Python, PostgreSQL and Apache Kafka**.

Random eCommerce orders are written to an operational PostgreSQL database. A Kafka **producer** picks up new orders incrementally and publishes one JSON event per order. One or more Kafka **consumers** read those events and load them into a reporting table, one row per order line.

The repository holds two projects that run as one pipeline:

| Project | What it does |
|---|---|
| [eCommerce Orders](eCommerce%20Orders/README.md) | Creates the source schema (`products`, `orders`, `order_details`, `payments`, `invoices`) and generates realistic random orders into it. |
| [eCommerce Streaming](eCommerce%20Streaming/README.md) | **Producer:** polls new orders and publishes them to a Kafka topic. **Consumer:** reads the topic and writes `reporting.daily_orders`. |

---

## Architecture

```mermaid
flowchart LR
    G["order_generator.py<br/>(eCommerce Orders)"] -->|INSERT orders| S[("PostgreSQL: mystore<br/>schema app")]
    S -->|"poll every 60 s<br/>watermark on created_at"| P["producer.py"]
    P -->|"1 JSON event per order<br/>key = order_number<br/>header trace_id"| K{{"Kafka topic<br/>3 partitions"}}
    K --> C1["consumer.py --name c1"]
    K --> C2["consumer.py --name c2"]
    K --> C3["consumer.py --name c3"]
    C1 & C2 & C3 -->|"1 row per order line"| R[("PostgreSQL: mystore_reporting<br/>reporting.daily_orders")]
```

1. **Generate:** `order_generator.py` writes complete orders (order, line items, stock update, payment, invoice), one transaction each.
2. **Produce:** `producer.py` reads orders newer than the watermark in `app.etl_watermark`, groups the line rows into one nested event per order, and sends them to Kafka. It moves the watermark forward only after Kafka has acknowledged every message.
3. **Consume:** up to three `consumer.py` processes share the topic's partitions as one consumer group. Each poll batch is written in one database transaction. Kafka offsets are committed only after the database commit.

The result is **at-least-once delivery** with **no duplicate rows**: anything that fails is read again, and the `UNIQUE (order_id, order_detail_id)` key skips lines that are already stored.

---

## Repository layout

```text
.
├── README.md                      ← you are here
├── LICENSE
├── .gitignore
├── eCommerce Orders/
│   ├── README.md                  ← generator setup and usage
│   ├── codebase/
│   │   ├── .env.example           ← copy to .env and fill in
│   │   ├── db_connection.py       ← reads .env, opens the PostgreSQL connection
│   │   ├── order_generator.py     ← generates random orders
│   │   └── requirements.txt
│   └── db/
│       └── eCommerce.sql          ← source schema + sample data (schema app)
└── eCommerce Streaming/
    ├── README.md                  ← producer/consumer setup and usage
    └── codebase/
        ├── producer/
        │   ├── .env.example
        │   ├── producer.py        ← main loop: poll → send → move watermark
        │   ├── db_connection.py   ← watermark + incremental batch query
        │   ├── event_builder.py   ← rows → nested JSON event, key, headers
        │   ├── kafka_connection.py← producer, topic creation, batch send
        │   ├── requirements.txt
        │   └── db/
        │       ├── source.sql     ← incremental source query
        │       └── etl_watermark.sql ← watermark table + initial row
        └── consumer/
            ├── .env.example
            ├── consumer.py        ← main loop: poll → write → commit offsets
            ├── row_builder.py     ← event → one row per line item
            ├── db_connection.py   ← batch insert with ON CONFLICT DO NOTHING
            ├── kafka_connection.py← consumer creation, rewind after failure
            ├── requirements.txt
            └── db/
                └── daily_orders.sql ← reporting table
```

---

## Tech stack

| Component | Version used | Notes |
|---|---|---|
| Python | 3.10+ (developed on 3.14) | Uses `X \| None` type hints, so 3.10 is the minimum. |
| PostgreSQL | 12+ (developed on 18) | Generated columns and identity columns are required. |
| Apache Kafka | Any recent broker | Developed against a remote cluster using `SASL_SSL` + `SCRAM-SHA-512`. |
| `psycopg2-binary` | 2.9.x | PostgreSQL driver |
| `kafka-python-ng` | 2.2.3 | Pure-Python Kafka client (no librdkafka needed) |
| `python-dotenv` | 1.2.x | Loads `.env` files |
| `simplejson` | 4.3.0 | JSON with exact `Decimal` money values |

---

## Prerequisites

- **Python 3.10 or newer**, with `pip` and `venv`.
- **PostgreSQL 12 or newer**, plus the `psql` client (or any SQL client such as DBeaver or pgAdmin).
- **A Kafka cluster.** Either:
  - a shared or secured cluster: you need its bootstrap address, security protocol, SASL mechanism, username and password, **or**
  - a local broker for experimenting, for example with Docker:
    ```bash
    docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.1
    ```
    Then use `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` and `KAFKA_SECURITY_PROTOCOL=PLAINTEXT` in the `.env` files. With PLAINTEXT the SASL username and password are not used, but they must not be empty.
- **Git**, to clone the repository.

---

## Quick start (end to end)

The steps below run the full pipeline. Each project README has more detail and options.

> Folder names contain spaces, so keep the quotes in `cd` commands.

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd <repo-folder>
```

### 2. Create the databases and schemas

Connect as a PostgreSQL user that can create databases (for example `postgres`) and run:

```sql
CREATE DATABASE mystore;            -- source (operational) database
CREATE DATABASE mystore_reporting;  -- target (reporting) database

\c mystore
CREATE SCHEMA app;

\c mystore_reporting
CREATE SCHEMA reporting;
```

### 3. Create the tables

Run from the repository root (replace host and user with your own):

```bash
# Source tables + sample data. WARNING: drops and recreates the five app tables.
psql -h localhost -U postgres -d mystore -f "eCommerce Orders/db/eCommerce.sql"

# Watermark table used by the producer
psql -h localhost -U postgres -d mystore -f "eCommerce Streaming/codebase/producer/db/etl_watermark.sql"

# Reporting table written by the consumer
psql -h localhost -U postgres -d mystore_reporting -f "eCommerce Streaming/codebase/consumer/db/daily_orders.sql"
```

<details>
<summary><b>Optional: use a dedicated, least-privilege database user</b></summary>

```sql
-- As a superuser:
CREATE ROLE lab_user LOGIN PASSWORD 'choose-a-strong-password';

-- In mystore
\c mystore
GRANT USAGE ON SCHEMA app TO lab_user;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA app TO lab_user;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA app TO lab_user;

-- In mystore_reporting
\c mystore_reporting
GRANT USAGE ON SCHEMA reporting TO lab_user;
GRANT SELECT, INSERT ON reporting.daily_orders TO lab_user;
```

Put `lab_user` and its password in your `.env` files.
</details>

### 4. Set up each Python program

Repeat this for each of the three folders:

- `eCommerce Orders/codebase`
- `eCommerce Streaming/codebase/producer`
- `eCommerce Streaming/codebase/consumer`

**Windows (PowerShell)**

```powershell
cd "eCommerce Orders/codebase"           # or the producer / consumer folder
python -m venv .venv
.venv\Scripts\Activate.ps1               # if blocked: Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
python -m pip install -r requirements.txt
Copy-Item .env.example .env              # then edit .env with your values
```

**macOS / Linux**

```bash
cd "eCommerce Orders/codebase"           # or the producer / consumer folder
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env                     # then edit .env with your values
```

Edit each `.env` file. See the project READMEs for every setting.

### 5. Generate some orders

```bash
cd "eCommerce Orders/codebase"
python db_connection.py      # optional: tests the connection
python order_generator.py    # asks how many orders to create
```

### 6. Start the producer (terminal 1)

```bash
cd "eCommerce Streaming/codebase/producer"
python producer.py           # press Enter at the prompt to run until Ctrl+C
```

### 7. Start the consumers (terminals 2–4)

The topic has 3 partitions, so you can run up to 3 consumers in parallel:

```bash
cd "eCommerce Streaming/codebase/consumer"
python consumer.py --name c1     # repeat in other terminals with --name c2, --name c3
```

### 8. Check the result

```sql
-- In mystore: how far has the producer read?
SELECT source_table, last_watermark, last_run_at, rows_pulled FROM app.etl_watermark;

-- In mystore_reporting: what has the consumer loaded?
SELECT count(*) AS line_rows, count(DISTINCT order_id) AS orders, max(insert_datetime) AS last_insert
FROM reporting.daily_orders;
```

Keep `order_generator.py` running in another terminal to watch new orders flow through the pipeline.

---

## Configuration overview

Every program reads its settings from a `.env` file **in its own folder**. Values already set as environment variables take priority over the file.

| File | Used by | Database | Kafka |
|---|---|---|---|
| `eCommerce Orders/codebase/.env` | `order_generator.py` | `mystore` / `app` | — |
| `eCommerce Streaming/codebase/producer/.env` | `producer.py` | `mystore` / `app` | topic (write) |
| `eCommerce Streaming/codebase/consumer/.env` | `consumer.py` | `mystore_reporting` / `reporting` | topic + group (read) |

Tuning values such as poll interval, batch size and partition count are constants at the top of `producer.py`, `consumer.py` and `order_generator.py`.

---

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `ModuleNotFoundError: No module named 'kafka'` (or `psycopg2`, `dotenv`) | The packages are installed in a different Python. Activate the folder's `.venv` and run `python -m pip install -r requirements.txt`. On Windows, `python3` may be the Microsoft Store alias, so use `python` inside the venv or `.venv\Scripts\python.exe`. |
| `Missing database settings in ...\.env` / `Missing Kafka settings` | No `.env` in that folder, or a value is empty. Copy `.env.example` to `.env` and fill it in. |
| `Schema 'app' does not exist` | Run `CREATE SCHEMA app;` in `mystore` (step 2), or fix `DB_SCHEMA`. |
| `Missing tables: ...` | Run `eCommerce Orders/db/eCommerce.sql` (step 3). |
| `No row for source_table 'orders' in app.etl_watermark` | Run `producer/db/etl_watermark.sql` (step 3). |
| `permission denied for table ...` | The database user lacks privileges. See the optional least-privilege section in step 3. |
| `TopicAuthorizationFailedError` / `GroupAuthorizationFailedError` | The Kafka cluster's ACLs don't allow that topic or group name. Shared clusters usually require a prefix such as your username. Ask your Kafka admin for the exact rule. |
| `InvalidReplicationFactorError` when creating the topic | `TOPIC_REPLICATION_FACTOR` in `producer.py` is larger than the number of brokers. |
| Producer sends only 5 orders per minute | This is by design: `BATCH_SIZE_ORDERS = 5` and `POLL_INTERVAL_SECONDS = 60` in `producer.py`. Raise them to catch up faster. |
| Consumer reads nothing | Check that `KAFKA_TOPIC` matches the producer's. A group that has already committed offsets only reads new messages; use a new `KAFKA_GROUP_ID` to read from the beginning. |

---

## Security notes

- **Never commit `.env` files.** They are listed in `.gitignore`; only the `.env.example` templates belong in Git.
- If a credential was ever committed or shared by mistake, **change it** (rotate the password). Deleting the file later does not remove it from Git history.
- Use a dedicated database user with only the privileges listed above, not a superuser.
- All customer data in the sample SQL and the generator is fictitious (`@example.com` addresses).

---

## License

Released under the [MIT License](LICENSE).
