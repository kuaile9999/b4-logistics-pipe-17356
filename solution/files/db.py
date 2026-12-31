"""Reference database helpers (WAL, savepoint-reentrant BEGIN IMMEDIATE, strict UTC)."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import sqlite3
import threading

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

_TX_LOCK = threading.Lock()
_TX_DEPTH = {}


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


def normalize_utc(ts_str):
    if not isinstance(ts_str, str) or not ts_str.strip():
        raise ValueError("timestamp must be a non-empty ISO-8601 string")
    raw = ts_str.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"invalid ISO-8601 timestamp: {ts_str}") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"naive timestamp without timezone offset is forbidden: {ts_str}")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def subtract_minutes_utc(ts_str, minutes):
    if not is_strict_int(minutes) or minutes < 0:
        raise ValueError("minutes must be a non-negative strict integer")
    norm = normalize_utc(ts_str)
    dt = datetime.fromisoformat(norm[:-1] + "+00:00") - timedelta(minutes=minutes)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


@contextmanager
def transaction(conn):
    cid = id(conn)
    with _TX_LOCK:
        depth = _TX_DEPTH.get(cid, 0)
        _TX_DEPTH[cid] = depth + 1
    sp_name = f"sp_{depth}"
    started = False
    try:
        if depth == 0 and not conn.in_transaction:
            conn.execute("BEGIN IMMEDIATE")
            started = True
        else:
            conn.execute(f"SAVEPOINT {sp_name}")
        yield conn
        if started:
            conn.execute("COMMIT")
        else:
            conn.execute(f"RELEASE SAVEPOINT {sp_name}")
    except Exception:
        try:
            if started:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            else:
                conn.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                conn.execute(f"RELEASE SAVEPOINT {sp_name}")
        except sqlite3.Error:
            pass
        raise
    finally:
        with _TX_LOCK:
            nd = _TX_DEPTH.get(cid, 1) - 1
            if nd <= 0:
                _TX_DEPTH.pop(cid, None)
            else:
                _TX_DEPTH[cid] = nd
