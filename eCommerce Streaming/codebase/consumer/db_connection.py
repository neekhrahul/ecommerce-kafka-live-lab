"""Database access for the consumer: settings, connection, and batch insert.

Reads its settings from the consumer's .env file:
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, DB_SCHEMA, DB_CONNECT_TIMEOUT

Writes to <DB_SCHEMA>.daily_orders (reporting.daily_orders in mystore_reporting).
The connection is NOT autocommit: consumer.py commits or rolls back each batch.
"""

import os
import re
from functools import partial
from pathlib import Path

import psycopg2
import simplejson
from dotenv import load_dotenv
from psycopg2 import sql
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json, execute_values

ENV_FILE = Path(__file__).resolve().parent / ".env"
TABLE_NAME = "daily_orders"

REQUIRED_DB_VARS = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD", "DB_SCHEMA")
SCHEMA_NAME_PATTERN = re.compile(r"[a-z_][a-z0-9_]*")

# JSON for jsonb columns (gateway_response); keeps Decimal values exact.
_json_dumps = partial(simplejson.dumps, use_decimal=True)


def load_db_config() -> dict:
    """Load the database settings from .env and check that none are missing."""
    load_dotenv(ENV_FILE)
    missing = [name for name in REQUIRED_DB_VARS if not os.getenv(name)]
    if missing:
        raise ValueError(f"Missing database settings in {ENV_FILE}: {', '.join(missing)}")

    schema = os.environ["DB_SCHEMA"]
    if not SCHEMA_NAME_PATTERN.fullmatch(schema):
        raise ValueError(f"DB_SCHEMA '{schema}' is not a valid schema name")

    return {
        "host": os.environ["DB_HOST"],
        "port": int(os.environ["DB_PORT"]),
        "dbname": os.environ["DB_NAME"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "schema": schema,
        "connect_timeout": int(os.getenv("DB_CONNECT_TIMEOUT", "10")),
    }


def get_connection(config: dict) -> PgConnection:
    """Open a connection (autocommit off) whose search_path is the configured schema."""
    conn = psycopg2.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["dbname"],
        user=config["user"],
        password=config["password"],
        connect_timeout=config["connect_timeout"],
        options=f"-c search_path={config['schema']}",
    )
    conn.autocommit = False
    return conn


def _adapt(value):
    """dict/list values (gateway_response) go to jsonb as JSON; everything else as is."""
    if isinstance(value, (dict, list)):
        return Json(value, dumps=_json_dumps)
    return value


def insert_rows(conn: PgConnection, schema: str, columns: tuple, rows: list[tuple], insert_datetime) -> int:
    """Insert rows into <schema>.daily_orders, skipping lines that are already there.

    Adds insert_datetime to every row. A row whose (order_id, order_detail_id)
    already exists is skipped (ON CONFLICT DO NOTHING). Does not commit.
    Returns the number of rows actually inserted.
    """
    if not rows:
        return 0

    all_columns = tuple(columns) + ("insert_datetime",)
    query = sql.SQL(
        "INSERT INTO {table} ({columns}) VALUES %s "
        "ON CONFLICT (order_id, order_detail_id) DO NOTHING "
        "RETURNING 1"
    ).format(
        table=sql.Identifier(schema, TABLE_NAME),
        columns=sql.SQL(", ").join(sql.Identifier(column) for column in all_columns),
    )
    values = [tuple(_adapt(value) for value in row) + (insert_datetime,) for row in rows]

    with conn.cursor() as cur:
        inserted = execute_values(cur, query.as_string(cur), values, page_size=len(values), fetch=True)
    return len(inserted)
