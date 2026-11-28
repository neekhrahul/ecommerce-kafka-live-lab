"""PostgreSQL connection helper (psycopg2).

Reads the connection settings from the .env file next to this module.
Run this file directly to test the connection:  python db_connection.py
"""

import os
import re
from contextlib import closing
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

ENV_FILE = Path(__file__).resolve().parent / ".env"
REQUIRED_VARS = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD")
DEFAULT_SCHEMA = "app"
SCHEMA_NAME_PATTERN = re.compile(r"[a-z_][a-z0-9_]*")  # plain lowercase identifier


def load_db_config() -> dict:
    """Return psycopg2 connection arguments built from the .env file."""
    # Values already set in the environment win over the .env file.
    load_dotenv(ENV_FILE)
    missing = [name for name in REQUIRED_VARS if not os.getenv(name)]
    if missing:
        raise RuntimeError(f"Missing database settings in {ENV_FILE}: {', '.join(missing)}")

    schema = os.getenv("DB_SCHEMA", DEFAULT_SCHEMA)
    if not SCHEMA_NAME_PATTERN.fullmatch(schema):
        raise RuntimeError(f"DB_SCHEMA must be a plain lowercase name (letters, digits, _): {schema!r}")

    return {
        "host": os.environ["DB_HOST"],
        "port": int(os.environ["DB_PORT"]),
        "dbname": os.environ["DB_NAME"],
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "connect_timeout": int(os.getenv("DB_CONNECT_TIMEOUT", "10")),
        # Every query in the session resolves table names in this schema only, not public.
        "options": f"-c search_path={schema}",
    }


def get_connection():
    """Open a new psycopg2 connection to the eCommerce database, scoped to DB_SCHEMA.

    Note: in psycopg2, `with conn:` commits or rolls back but does NOT close the
    connection. Wrap it in contextlib.closing() (or call conn.close()) to close it.
    """
    return psycopg2.connect(**load_db_config())


if __name__ == "__main__":
    with closing(get_connection()) as conn, conn.cursor() as cur:
        cur.execute("SELECT version(), current_setting('search_path'), current_schema()")
        version, search_path, schema = cur.fetchone()
    print(f"Connected successfully.\n{version}\nsearch_path: {search_path}")
    if schema is None:
        print(f"Warning: schema {search_path!r} does not exist in this database yet.")
