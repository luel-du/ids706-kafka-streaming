"""PostgreSQL helpers shared by the two consumers."""

import logging
import time
from pathlib import Path

import psycopg

from wikistream import config

log = logging.getLogger("db")

SCHEMA_FILE = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"


def connect(attempts=30, wait_seconds=2):
    """Connect to PostgreSQL, retrying while it starts."""
    for attempt in range(1, attempts + 1):
        try:
            # prepare_threshold=None keeps it compatible with connection poolers.
            return psycopg.connect(config.DATABASE_URL, prepare_threshold=None)
        except psycopg.OperationalError as error:
            if attempt == attempts:
                raise
            log.info("database not ready (%s); trying again", str(error).strip().splitlines()[0])
            time.sleep(wait_seconds)


def ensure_schema(conn):
    """Create the schema and tables if they are missing.

    Both consumers call this at startup; the advisory lock serialises them.
    """
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(706001)")
        conn.execute(SCHEMA_FILE.read_text())


def delete_old_rows(conn, hours):
    """Delete rows older than `hours` from every table. 0 keeps everything."""
    if hours <= 0:
        return 0
    with conn.transaction():
        cutoff = f"now() - interval '{int(hours)} hours'"
        deleted = conn.execute(f"DELETE FROM wiki.edits WHERE event_time < {cutoff}").rowcount
        conn.execute(f"DELETE FROM wiki.edits_per_minute WHERE minute < {cutoff}")
        conn.execute(f"DELETE FROM wiki.activity_scores WHERE minute < {cutoff}")
    return deleted
