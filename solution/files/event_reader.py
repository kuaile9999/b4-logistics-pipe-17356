"""Reference raw event reader & strictly monotonic checkpoint controller."""
from .db import is_strict_int, normalize_utc, transaction


def list_hubs(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM hubs ORDER BY hub_id").fetchall()]


def read_raw_events(conn, after_seq=0, limit=100):
    if not is_strict_int(after_seq) or after_seq < 0:
        raise ValueError("after_seq must be a non-negative strict integer")
    if not is_strict_int(limit) or limit <= 0:
        raise ValueError("limit must be a positive strict integer")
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
    if not is_strict_int(new_seq) or new_seq < 0:
        raise ValueError("new_seq must be a non-negative strict integer")
    wm_norm = normalize_utc(new_watermark_utc)
    with transaction(conn):
        cur = get_checkpoint(conn, pipeline_name)
        if cur is None:
            raise ValueError(f"checkpoint not found: {pipeline_name}")
        if new_seq < int(cur["last_seq"]):
            raise ValueError(f"checkpoint seq regression: {new_seq} < {cur['last_seq']}")
        cur_wm = normalize_utc(cur["watermark_utc"])
        if wm_norm < cur_wm:
            raise ValueError(f"checkpoint watermark regression: {wm_norm} < {cur_wm}")
        conn.execute(
            """UPDATE pipeline_checkpoints
               SET last_seq = ?, watermark_utc = ?, updated_at_utc = ?
               WHERE pipeline_name = ?""",
            (new_seq, wm_norm, wm_norm, pipeline_name),
        )
        return get_checkpoint(conn, pipeline_name)
