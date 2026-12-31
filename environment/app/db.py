"""Baseline v1 database helpers (non-reentrant tx, unnormalized UTC)."""
from contextlib import contextmanager
import sqlite3

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS hubs (
    hub_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    region TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS raw_scan_events (
    raw_seq INTEGER PRIMARY KEY,
    payload_json TEXT NOT NULL,
    ingested_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    raw_seq INTEGER NOT NULL,
    parcel_id TEXT NOT NULL,
    hub_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    delay_minutes INTEGER NOT NULL,
    weight_grams INTEGER NOT NULL,
    scanned_at_utc TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    FOREIGN KEY (hub_id) REFERENCES hubs(hub_id)
);

CREATE TABLE IF NOT EXISTS dlq_events (
    dlq_id TEXT PRIMARY KEY,
    raw_seq INTEGER UNIQUE NOT NULL,
    event_id TEXT,
    raw_payload_json TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    reason_detail TEXT NOT NULL,
    status TEXT NOT NULL,
    quarantined_at_utc TEXT NOT NULL,
    replayed_at_utc TEXT
);

CREATE TABLE IF NOT EXISTS hub_reports (
    hub_id TEXT PRIMARY KEY,
    parcel_count INTEGER NOT NULL DEFAULT 0,
    total_delay_minutes INTEGER NOT NULL DEFAULT 0,
    delayed_count INTEGER NOT NULL DEFAULT 0,
    sla_breach_count INTEGER NOT NULL DEFAULT 0,
    last_updated_utc TEXT NOT NULL,
    FOREIGN KEY (hub_id) REFERENCES hubs(hub_id)
);

CREATE TABLE IF NOT EXISTS pipeline_checkpoints (
    pipeline_name TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL DEFAULT 0,
    watermark_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_lineage (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    actor TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);
"""


def get_connection(db_path):
    conn = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_schema(conn):
    conn.executescript(SCHEMA_SQL)


def is_strict_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


@contextmanager
def transaction(conn):
    conn.execute("BEGIN")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def normalize_utc(ts_str):
    """Baseline v1 leaves timestamps unnormalized (buggy)."""
    return str(ts_str).strip()


def subtract_minutes_utc(ts_str, minutes):
    raise NotImplementedError("subtract_minutes_utc not implemented in baseline")
