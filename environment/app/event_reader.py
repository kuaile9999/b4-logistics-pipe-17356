"""Baseline v1 raw event reader & checkpoint query."""


def list_hubs(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM hubs ORDER BY hub_id").fetchall()]


def read_raw_events(conn, after_seq=0, limit=100):
    rows = conn.execute(
        "SELECT * FROM raw_scan_events WHERE raw_seq > ? ORDER BY raw_seq ASC LIMIT ?",
        (after_seq, limit),
    ).fetchall()
    return [dict(r) for r in rows]


def get_checkpoint(conn, pipeline_name="parcel_scan_etl"):
    row = conn.execute(
        "SELECT * FROM pipeline_checkpoints WHERE pipeline_name = ?", (pipeline_name,)
    ).fetchone()
    return dict(row) if row else None


def advance_checkpoint(conn, pipeline_name, new_seq, new_watermark_utc, actor="system"):
    raise NotImplementedError("advance_checkpoint not implemented in baseline")
