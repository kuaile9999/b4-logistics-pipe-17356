"""Reference dead-letter quarantine & repair replay."""
from .db import normalize_utc, transaction
from .dedup_store import record_processed_event
from .event_reader import list_hubs
from .validator import validate_scan_event


def list_dlq(conn, reason_code=None, status=None):
    clauses, params = [], []
    if reason_code is not None:
        clauses.append("reason_code = ?")
        params.append(reason_code)
    if status is not None:
        clauses.append("status = ?")
        params.append(status)
    sql = "SELECT * FROM dlq_events"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY raw_seq ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def quarantine_event(conn, raw_seq, event_id, raw_payload_json, reason_code, reason_detail, quarantined_at_utc):
    q_norm = normalize_utc(quarantined_at_utc)
    with transaction(conn):
        existing = conn.execute(
            "SELECT * FROM dlq_events WHERE raw_seq = ?", (int(raw_seq),)
        ).fetchone()
        if existing is not None:
            return dict(existing)
        dlq_id = f"DLQ-{int(raw_seq):05d}"
        conn.execute(
            """INSERT INTO dlq_events (
                dlq_id, raw_seq, event_id, raw_payload_json,
                reason_code, reason_detail, status, quarantined_at_utc, replayed_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, 'quarantined', ?, NULL)""",
            (dlq_id, int(raw_seq), event_id, str(raw_payload_json), reason_code, str(reason_detail), q_norm),
        )
        row = conn.execute("SELECT * FROM dlq_events WHERE dlq_id = ?", (dlq_id,)).fetchone()
        return dict(row)


def replay_dlq_event(conn, dlq_id, patched_event, as_of_utc, sla_threshold_minutes=30):
    from .hub_agg import recompute_hub_rollups

    as_of_norm = normalize_utc(as_of_utc)
    with transaction(conn):
        rec = conn.execute("SELECT * FROM dlq_events WHERE dlq_id = ?", (dlq_id,)).fetchone()
        if rec is None:
            raise ValueError(f"dlq entry not found: {dlq_id}")
        if rec["status"] == "replayed":
            raise ValueError(f"dlq entry already replayed: {dlq_id}")
        known_hubs = {h["hub_id"] for h in list_hubs(conn)}
        clean = validate_scan_event(patched_event, known_hubs=known_hubs)
        clean["raw_seq"] = int(rec["raw_seq"])
        accepted = record_processed_event(conn, clean, f"REPLAY-{dlq_id}")
        conn.execute(
            "UPDATE dlq_events SET status = 'replayed', replayed_at_utc = ? WHERE dlq_id = ?",
            (as_of_norm, dlq_id),
        )
        recompute_hub_rollups(conn, as_of_norm, sla_threshold_minutes=sla_threshold_minutes)
    return {
        "dlq_id": dlq_id,
        "event_id": clean["event_id"],
        "accepted": accepted,
        "status": "replayed",
    }
