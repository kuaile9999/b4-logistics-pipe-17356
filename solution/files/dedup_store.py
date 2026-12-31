"""Reference atomic deduplication store backed by BEGIN IMMEDIATE."""
from .db import transaction


def is_duplicate(conn, event_id):
    return conn.execute(
        "SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)
    ).fetchone() is not None


def list_processed_events(conn, hub_id=None):
    if hub_id is not None:
        rows = conn.execute(
            "SELECT * FROM processed_events WHERE hub_id = ? ORDER BY raw_seq ASC", (hub_id,)
        ).fetchall()
    else:
        rows = conn.execute("SELECT * FROM processed_events ORDER BY raw_seq ASC").fetchall()
    return [dict(r) for r in rows]


def record_processed_event(conn, clean_event, batch_id):
    with transaction(conn):
        cur = conn.execute(
            """INSERT OR IGNORE INTO processed_events (
                event_id, raw_seq, parcel_id, hub_id, event_type,
                delay_minutes, weight_grams, scanned_at_utc, batch_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                clean_event["event_id"],
                int(clean_event["raw_seq"]),
                clean_event["parcel_id"],
                clean_event["hub_id"],
                clean_event["event_type"],
                int(clean_event["delay_minutes"]),
                int(clean_event["weight_grams"]),
                clean_event["scanned_at_utc"],
                batch_id,
            ),
        )
        return cur.rowcount == 1
