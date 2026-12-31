"""Baseline v1 dedup store reads."""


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
    raise NotImplementedError("record_processed_event not implemented in baseline")
