"""Database access for the producer: connection, watermark, and batch pull.

Reads its settings from the producer's .env file:
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, DB_SCHEMA, DB_CONNECT_TIMEOUT
"""

import os
import re
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import RealDictCursor

BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = BASE_DIR / ".env"
SOURCE_SQL_FILE = BASE_DIR / "db" / "source.sql"

REQUIRED_DB_VARS = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD", "DB_SCHEMA")
SCHEMA_NAME_PATTERN = re.compile(r"[a-z_][a-z0-9_]*")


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
    """Open an autocommit connection whose search_path is the configured schema.

    Cursors return rows as dicts (RealDictCursor).
    """
    conn = psycopg2.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["dbname"],
        user=config["user"],
        password=config["password"],
        connect_timeout=config["connect_timeout"],
        options=f"-c search_path={config['schema']}",
        cursor_factory=RealDictCursor,
    )
    conn.autocommit = True
    return conn


def load_source_sql() -> str:
    """Read the source query (db/source.sql)."""
    return SOURCE_SQL_FILE.read_text(encoding="utf-8")


def get_watermark(conn: PgConnection, source_table: str):
    """Return last_watermark for source_table from app.etl_watermark."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT watermark_column, last_watermark
            FROM app.etl_watermark
            WHERE source_table = %(source_table)s
            """,
            {"source_table": source_table},
        )
        row = cur.fetchone()

    if row is None:
        raise LookupError(f"No row for source_table '{source_table}' in app.etl_watermark")
    if row["watermark_column"] != "created_at":
        raise ValueError(
            f"app.etl_watermark says watermark_column = '{row['watermark_column']}', "
            "but source.sql filters on created_at"
        )
    return row["last_watermark"]


def fetch_batch(conn: PgConnection, source_sql: str, last_watermark, window_end, batch_size: int) -> list[dict]:
    """Run source.sql for one poll window. Returns order-line-level rows as dicts."""
    with conn.cursor() as cur:
        cur.execute(
            source_sql,
            {
                "last_watermark": last_watermark,
                "window_end": window_end,
                "batch_size": batch_size,
            },
        )
        return cur.fetchall()


def update_watermark(conn: PgConnection, source_table: str, new_watermark, orders_pulled: int) -> None:
    """Move the watermark forward after a batch has been delivered to Kafka."""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE app.etl_watermark
            SET last_watermark = %(new_watermark)s,
                last_run_at    = now(),
                rows_pulled    = %(orders_pulled)s,
                updated_at     = now()
            WHERE source_table = %(source_table)s
            """,
            {
                "new_watermark": new_watermark,
                "orders_pulled": orders_pulled,
                "source_table": source_table,
            },
        )
        if cur.rowcount != 1:
            raise LookupError(f"Watermark update for '{source_table}' changed {cur.rowcount} rows, expected 1")
