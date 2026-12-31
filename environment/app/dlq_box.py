"""Baseline v1 DLQ reads."""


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
    raise NotImplementedError("quarantine_event not implemented in baseline")


def replay_dlq_event(conn, dlq_id, patched_event, as_of_utc, sla_threshold_minutes=30):
    raise NotImplementedError("replay_dlq_event not implemented in baseline")
