# eCommerce Streaming: Kafka producer and consumer

This project streams orders from the operational database to a reporting database through Apache Kafka.

- **Producer** (`codebase/producer`): every 60 seconds it pulls new orders from `mystore.app` and publishes **one JSON event per order** to a Kafka topic.
- **Consumer** (`codebase/consumer`): reads the topic as part of a consumer group and writes **one row per order line** to `mystore_reporting.reporting.daily_orders`.

Orders come from the [eCommerce Orders](../eCommerce%20Orders/README.md) generator. Set that project up first.

```mermaid
sequenceDiagram
    participant DB as mystore (app)
    participant P as producer.py
    participant K as Kafka topic
    participant C as consumer.py
    participant R as mystore_reporting (reporting)

    loop every 60 s
        P->>DB: read last_watermark (app.etl_watermark)
        P->>DB: run source.sql (orders after watermark, up to 5)
        P->>K: send 1 event per order (key = order_number, header trace_id)
        K-->>P: ack for every message
        P->>DB: move watermark to max(created_at)
    end
    loop continuously
        C->>K: poll (up to CONSUMER_BATCH_SIZE messages)
        C->>R: INSERT rows in one transaction (ON CONFLICT DO NOTHING)
        R-->>C: commit
        C->>K: commit offsets
    end
```

---

## Files

### Producer: `codebase/producer/`

| File | Purpose |
|---|---|
| `producer.py` | Entry point. Asks for a run duration, then loops: poll → send → move watermark. |
| `db_connection.py` | Loads DB settings, opens the connection, reads and updates the watermark, runs the batch query. |
| `event_builder.py` | Groups line-level rows into one nested event per order; builds the message key, value and headers. |
| `kafka_connection.py` | Loads Kafka settings, creates the producer, creates the topic if missing, sends a batch and waits for acks. |
| `db/source.sql` | Incremental source query joining orders, line items, products, payments and invoices. |
| `db/etl_watermark.sql` | Creates `app.etl_watermark` and its initial `orders` row. |
| `.env.example` | Template for `.env`. |
| `requirements.txt` | `kafka-python-ng`, `psycopg2-binary`, `python-dotenv`, `simplejson` |

### Consumer: `codebase/consumer/`

| File | Purpose |
|---|---|
| `consumer.py` | Entry point. Loops: poll → build rows → write batch → commit offsets. Handles retries and skips. |
| `row_builder.py` | Validates one message and turns it into rows (one per line item) in table column order. |
| `db_connection.py` | Loads DB settings, opens the connection, inserts a batch with `ON CONFLICT DO NOTHING`. |
| `kafka_connection.py` | Loads Kafka settings, creates the consumer, rewinds to committed offsets after a failure. |
| `db/daily_orders.sql` | Creates `reporting.daily_orders`. |
| `.env.example` | Template for `.env`. |
| `requirements.txt` | Same packages as the producer. |

---

## Setup

### 1. Database objects

The source tables must already exist (run `eCommerce Orders/db/eCommerce.sql` first). Then:

```bash
# In mystore: the producer's watermark table
psql -h <host> -U <user> -d mystore -f codebase/producer/db/etl_watermark.sql

# In mystore_reporting: create the schema once, then the target table
psql -h <host> -U <user> -d mystore_reporting -c "CREATE SCHEMA IF NOT EXISTS reporting;"
psql -h <host> -U <user> -d mystore_reporting -f codebase/consumer/db/daily_orders.sql
```

Privileges needed:

| Program | Database / schema | Privileges |
|---|---|---|
| Producer | `mystore` / `app` | `USAGE` on schema; `SELECT` on `orders`, `order_details`, `products`, `payments`, `invoices`; `SELECT, UPDATE` on `etl_watermark` |
| Consumer | `mystore_reporting` / `reporting` | `USAGE` on schema; `SELECT, INSERT` on `daily_orders` |

### 2. Kafka access

You need a broker address, and for a secured cluster a username, password and SASL mechanism. The account must be allowed to:

- **Producer:** describe and (on the first run) create the topic, and write to it.
- **Consumer:** read the topic and use the consumer group.

The producer creates the topic with **3 partitions** and **replication factor 1** if it does not exist (see [Tuning](#tuning)). On shared clusters, topic and group names often must start with your username.

### 3. Python environments

Create one virtual environment **in each** of `codebase/producer` and `codebase/consumer`:

**Windows (PowerShell)**

```powershell
cd codebase/producer                     # then repeat in codebase/consumer
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```

**macOS / Linux**

```bash
cd codebase/producer                     # then repeat in codebase/consumer
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

### 4. Configure `.env`

**Database settings (both programs)**

| Variable | Producer | Consumer | Meaning |
|---|---|---|---|
| `DB_HOST` | your host | your host | PostgreSQL server |
| `DB_PORT` | `5432` | `5432` | Server port |
| `DB_NAME` | `mystore` | `mystore_reporting` | Database |
| `DB_USER` / `DB_PASSWORD` | your user | your user | Credentials |
| `DB_SCHEMA` | `app` | `reporting` | Session `search_path`. The producer's SQL names `app` directly, so keep `app` there. |
| `DB_CONNECT_TIMEOUT` | `10` | `10` | Seconds to wait for the server |

**Kafka settings**

| Variable | Used by | Example | Meaning |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | both | `broker1:9094,broker2:9094` | Comma-separated broker list |
| `KAFKA_SECURITY_PROTOCOL` | both | `SASL_SSL` | `SASL_SSL` for a secured cluster, `PLAINTEXT` for a local one |
| `KAFKA_SASL_MECHANISM` | both | `SCRAM-SHA-512` | `SCRAM-SHA-512`, `SCRAM-SHA-256` or `PLAIN` |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | both | — | SASL credentials. Not used with PLAINTEXT, but must not be empty. |
| `KAFKA_TOPIC` | both | `jdoe.mystore_orders` | Topic name. Must be the same in both files. |
| `KAFKA_GROUP_ID` | consumer | `jdoe-daily_orders_consumer` | Consumer group. All consumers with this id share the partitions. |
| `CONSUMER_BATCH_SIZE` | consumer | `500` | Most messages per poll; each poll is one DB transaction. |

---

## Running the producer

```bash
cd codebase/producer
python producer.py
```

It asks for a run time:

```text
Run duration in milliseconds (press Enter to run until Ctrl+C):
```

Press **Enter** to run until `Ctrl+C`, or type a number such as `300000` to stop after 5 minutes.

On each poll (immediately at start, then every 60 seconds) it:

1. reads `last_watermark` for `orders` from `app.etl_watermark`;
2. runs `db/source.sql` for orders with `last_watermark < created_at <= now`, taking the **oldest 5 orders**, plus any other orders that share the 5th order's `created_at`, so none is skipped;
3. builds one event per order and sends them all, waiting for Kafka to acknowledge each one;
4. only then moves the watermark to the newest `created_at` in the batch.

Sample log:

```text
[kafka] Topic 'jdoe.mystore_orders' already exists (3 partitions)
2026-11-28T10:00:00 [main] Polling every 60s until Ctrl+C
2026-11-28T10:00:01 [poll] Pulled 5 orders (14 line rows); sending to 'jdoe.mystore_orders'
2026-11-28T10:00:01 [kafka] ORD-20261128-9F2C41AB trace_id=3f1c...e9 -> partition 1, offset 42
...
2026-11-28T10:00:01 [poll] Watermark moved to 2026-11-28T09:58:12.104233+05:30 (5 orders)
2026-11-28T10:01:01 [poll] No new orders after 2026-11-28T09:58:12.104233+05:30
```

**Failure handling.** If a send fails, the watermark is not moved and the same orders are sent again on the next poll. If the database fails, the producer reconnects on the next poll. On the first run (watermark `1900-01-01`) every existing order is sent, 5 per poll.

### Message format

| Part | Content |
|---|---|
| **Key** | `order_number` (UTF-8). All events for an order go to the same partition. |
| **Header** | `trace_id`: a new random UUID4 for every message sent. The consumer stores it in `daily_orders.trace_id`. |
| **Value** | UTF-8 JSON: order fields, `payment` object or `null`, `invoice` object or `null`, and a `line_items` array. Money values are exact decimals; dates are ISO 8601. |

Example value (one of the two line items shown):

```json
{
  "order_id": 1,
  "order_number": "ORD-2026-0001",
  "order_date": "2026-11-20T10:15:00+05:30",
  "customer_name": "Aarav Sharma",
  "customer_email": "aarav.sharma@example.com",
  "shipping_address": "12 MG Road, Bengaluru, KA 560001",
  "order_status": "DELIVERED",
  "total_items": 3,
  "order_subtotal": 5097.00,
  "order_discount": 0.00,
  "order_tax": 917.46,
  "order_total": 6014.46,
  "currency": "INR",
  "created_at": "2026-11-28T09:58:12.104233+05:30",
  "payment": {
    "payment_id": 1, "payment_mode": "UPI", "payment_gateway": "Razorpay",
    "transaction_id": "pay_RZP8f3K2LmQ91x", "payment_amount": 6014.46,
    "payment_status": "SUCCESS", "card_last4": null, "upi_vpa": "aarav@okhdfc",
    "gateway_response": {"bank_ref": "UTR602611201015", "method": "upi"},
    "paid_at": "2026-11-20T10:16:12+05:30"
  },
  "invoice": {
    "invoice_id": 1, "invoice_number": "INV-2026-0001", "invoice_date": "2026-11-20",
    "due_date": "2026-11-20", "billing_name": "Aarav Sharma",
    "billing_address": "12 MG Road, Bengaluru, KA 560001", "gstin": null,
    "invoice_total": 6014.46, "invoice_status": "PAID"
  },
  "line_items": [
    {
      "order_detail_id": 1, "quantity": 2, "sold_unit_price": 799.00,
      "line_tax_rate": 18.00, "line_subtotal": 1598.00, "line_tax": 287.64, "line_total": 1885.64,
      "product_id": 1, "sku": "ELEC-MSE-001", "product_name": "Wireless Mouse",
      "category": "Electronics", "current_unit_price": 799.00,
      "stock_quantity": 148, "reorder_level": 20
    }
  ]
}
```

---

## Running the consumer

```bash
cd codebase/consumer
python consumer.py [--duration-ms 60000] [--name c1]
```

| Argument | Default | Meaning |
|---|---|---|
| `--duration-ms` | run until `Ctrl+C` | Stop after this many milliseconds |
| `--name` | none | Label for log lines; also sent to Kafka as the `client_id` |

**Scaling out.** The topic has 3 partitions, so run up to 3 consumers in separate terminals with the same `.env`: `--name c1`, `--name c2`, `--name c3`. Kafka spreads the partitions across them and rebalances when one starts or stops. A 4th consumer would sit idle.

A **new** consumer group starts from the **earliest** offset, so it reads every message already in the topic.

Sample log:

```text
2026-11-28T10:00:05 [c1] [main] Group 'jdoe-daily_orders_consumer' reading 'jdoe.mystore_orders' (up to 500 messages per poll) into reporting.daily_orders, until Ctrl+C
2026-11-28T10:00:06 [c1] [batch] 5 messages (p1:40-44) -> 14 rows: 14 inserted, 0 already present, 0 messages skipped
2026-11-28T10:05:00 [c1] [main] Ctrl+C received, stopping
2026-11-28T10:05:00 [c1] [main] Stopped. Messages read: 5, rows inserted: 14, rows already present: 0, messages skipped: 0
```

### How the consumer handles problems

| Situation | Behaviour |
|---|---|
| Normal batch | All rows inserted in one transaction, then offsets committed. |
| Line already in the table (re-read) | Skipped by `ON CONFLICT (order_id, order_detail_id) DO NOTHING`, counted as "already present". |
| Message is not valid JSON, misses fields or has no line items | Logged as `[skip] topic-partition-offset: reason` and skipped. There is no dead-letter queue yet. |
| Database rejects a value (too long, bad type) | Batch rolled back and retried one message per transaction, so only the bad message is skipped. |
| Database connection lost | Nothing committed; consumer rewinds to the last committed offsets and retries after 5 seconds. |
| Offset commit fails (e.g. during a rebalance) | Rows are already written; the messages are read again and their rows skipped as duplicates. |
| Any other database error | Consumer stops with exit code 1; the batch is read again on the next run. |

Together with the producer's watermark this gives **at-least-once delivery with idempotent writes**: nothing is lost, and no line is stored twice.

---

## Checking the pipeline

```sql
-- mystore: producer progress
SELECT source_table, last_watermark, last_run_at, rows_pulled
FROM app.etl_watermark;

-- mystore_reporting: loaded rows
SELECT count(*) AS line_rows,
       count(DISTINCT order_id) AS orders,
       max(insert_datetime) AS last_insert
FROM reporting.daily_orders;

-- mystore vs mystore_reporting: compare with the source
SELECT count(*) FROM app.order_details;   -- run in mystore
```

To look at raw messages on a local broker, use Kafka's console consumer:

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic <topic> \
  --from-beginning --property print.key=true --property print.headers=true
```

---

## Replaying and resetting

| Goal | How |
|---|---|
| Producer: send every order again | `UPDATE app.etl_watermark SET last_watermark = '1900-01-01 00:00:00+00' WHERE source_table = 'orders';` |
| Consumer: read the whole topic again | Use a new `KAFKA_GROUP_ID` (a new group starts at the earliest offset). Existing lines are skipped as duplicates. |
| Empty the reporting table | `TRUNCATE reporting.daily_orders;` (needs `TRUNCATE` privilege), then replay with a new group id. |

---

## Tuning

Constants at the top of the scripts:

| File | Constant | Default | Meaning |
|---|---|---|---|
| `producer.py` | `POLL_INTERVAL_SECONDS` | `60` | Time between polls |
| `producer.py` | `BATCH_SIZE_ORDERS` | `5` | Most orders per poll (plus ties on `created_at`). Raise it to catch up faster. |
| `producer.py` | `TOPIC_PARTITIONS` | `3` | Partitions when the producer creates the topic |
| `producer.py` | `TOPIC_REPLICATION_FACTOR` | `1` | Replicas when the producer creates the topic. Must not exceed the broker count; use 3 on a production cluster. |
| `consumer.py` | `POLL_TIMEOUT_MS` | `1000` | How long one poll waits for messages |
| `consumer.py` | `RETRY_PAUSE_SECONDS` | `5` | Pause before retrying after a lost DB connection |

The producer uses `kafka-python-ng`'s delivery defaults (`acks=1`, no client retries): a failed send fails the whole batch, which is retried on the next poll because the watermark has not moved.

---

## Ideas for next steps

- Replace `print()` logging with Python's `logging` module.
- Add a dead-letter topic for messages the consumer cannot process.
- Use Avro or JSON Schema with a Schema Registry instead of plain JSON.
- Enable `acks=all` and idempotence on the producer for stronger delivery guarantees.
