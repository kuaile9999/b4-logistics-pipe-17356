"""Reference hub aggregation, atomic ETL batch runner, and SHA-256 lineage chain."""
import hashlib
import json
import uuid

from .db import is_strict_int, normalize_utc, subtract_minutes_utc, transaction
from .dedup_store import record_processed_event
from .dlq_box import quarantine_event
from .event_reader import advance_checkpoint, get_checkpoint, list_hubs, read_raw_events
from .validator import SchemaValidationError, validate_scan_event

V1_REPORT_KEYS = (
    "hub_id",
    "parcel_count",
    "total_delay_minutes",
    "delayed_count",
    "sla_breach_count",
    "last_updated_utc",
)
GENESIS_HASH = "GENESIS"


def _compute_hash(prev_hash, batch_id, event_type, actor, payload_json, created_at_utc):
    raw = f"{prev_hash}|{batch_id}|{event_type}|{actor}|{payload_json}|{created_at_utc}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def get_hub_report(conn, hub_id):
    row = conn.execute("SELECT * FROM hub_reports WHERE hub_id = ?", (hub_id,)).fetchone()
    return dict(row) if row else None


def list_hub_reports(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM hub_reports ORDER BY hub_id").fetchall()]


def list_lineage(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM etl_lineage ORDER BY seq ASC").fetchall()]


def append_lineage_event(conn, batch_id, event_type, actor, payload, at_utc):
    at_norm = normalize_utc(at_utc)
    payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    with transaction(conn):
        prev = conn.execute("SELECT entry_hash FROM etl_lineage ORDER BY seq DESC LIMIT 1").fetchone()
        prev_hash = prev["entry_hash"] if prev else GENESIS_HASH
        entry_hash = _compute_hash(prev_hash, batch_id, event_type, actor, payload_json, at_norm)
        cur = conn.execute(
            """INSERT INTO etl_lineage (
                batch_id, event_type, actor, payload_json, prev_hash, entry_hash, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (batch_id, event_type, actor, payload_json, prev_hash, entry_hash, at_norm),
        )
        row = conn.execute("SELECT * FROM etl_lineage WHERE seq = ?", (cur.lastrowid,)).fetchone()
    return dict(row)


def verify_lineage_chain(conn):
    rows = conn.execute("SELECT * FROM etl_lineage ORDER BY seq ASC").fetchall()
    expected_prev = GENESIS_HASH
    errors = []
    for row in rows:
        if row["prev_hash"] != expected_prev:
            errors.append({
                "seq": row["seq"],
                "reason": "prev_hash_mismatch",
                "expected_prev_hash": expected_prev,
                "actual_prev_hash": row["prev_hash"],
            })
        recomputed = _compute_hash(
            row["prev_hash"], row["batch_id"], row["event_type"],
            row["actor"], row["payload_json"], row["created_at_utc"],
        )
        if row["entry_hash"] != recomputed:
            errors.append({
                "seq": row["seq"],
                "reason": "entry_hash_mismatch",
                "expected_entry_hash": recomputed,
                "actual_entry_hash": row["entry_hash"],
            })
        expected_prev = row["entry_hash"]
    return {"valid": len(errors) == 0, "checked": len(rows), "errors": errors}


def recompute_hub_rollups(conn, as_of_utc, sla_threshold_minutes=30):
    as_of_norm = normalize_utc(as_of_utc)
    if not is_strict_int(sla_threshold_minutes) or sla_threshold_minutes < 0:
        raise ValueError("sla_threshold_minutes must be a non-negative strict integer")
    with transaction(conn):
        for hub in list_hubs(conn):
            hid = hub["hub_id"]
            agg = conn.execute(
                """SELECT
                       COUNT(*) AS parcel_count,
                       COALESCE(SUM(delay_minutes), 0) AS total_delay_minutes,
                       COUNT(CASE WHEN delay_minutes > 0 THEN 1 END) AS delayed_count,
                       COUNT(CASE WHEN delay_minutes > ? THEN 1 END) AS sla_breach_count
                   FROM processed_events WHERE hub_id = ?""",
                (sla_threshold_minutes, hid),
            ).fetchone()
            conn.execute(
                """INSERT INTO hub_reports (
                       hub_id, parcel_count, total_delay_minutes, delayed_count, sla_breach_count, last_updated_utc
                   ) VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(hub_id) DO UPDATE SET
                       parcel_count = excluded.parcel_count,
                       total_delay_minutes = excluded.total_delay_minutes,
                       delayed_count = excluded.delayed_count,
                       sla_breach_count = excluded.sla_breach_count,
                       last_updated_utc = excluded.last_updated_utc""",
                (
                    hid,
                    int(agg["parcel_count"]),
                    int(agg["total_delay_minutes"]),
                    int(agg["delayed_count"]),
                    int(agg["sla_breach_count"]),
                    as_of_norm,
                ),
            )
    return list_hub_reports(conn)


def run_etl_batch(
    conn,
    pipeline_name="parcel_scan_etl",
    after_seq=None,
    limit=100,
    lateness_tolerance_minutes=60,
    as_of_utc="2026-06-05T00:00:00Z",
    sla_threshold_minutes=30,
    inject_fail_after=None,
    actor="system",
):
    as_of_norm = normalize_utc(as_of_utc)
    if not is_strict_int(lateness_tolerance_minutes) or lateness_tolerance_minutes < 0:
        raise ValueError("lateness_tolerance_minutes must be a non-negative strict integer")
    batch_id = f"BATCH-{uuid.uuid4().hex[:10].upper()}"
    accepted = 0
    duplicates_skipped = 0
    quarantined_invalid = 0
    quarantined_late = 0

    with transaction(conn):
        cp = get_checkpoint(conn, pipeline_name)
        if cp is None:
            raise ValueError(f"checkpoint not found: {pipeline_name}")
        cur_seq = int(cp["last_seq"])
        cur_wm = normalize_utc(cp["watermark_utc"])
        start_seq = after_seq if after_seq is not None else cur_seq
        raw_rows = read_raw_events(conn, after_seq=start_seq, limit=limit)
        known_hubs = {h["hub_id"] for h in list_hubs(conn)}
        allowed_cutoff = subtract_minutes_utc(cur_wm, lateness_tolerance_minutes)
        max_seen_wm = cur_wm
        max_seq_read = cur_seq

        for idx, raw_row in enumerate(raw_rows, 1):
            rseq = int(raw_row["raw_seq"])
            if rseq > max_seq_read:
                max_seq_read = rseq
            payload_str = raw_row["payload_json"]
            try:
                parsed = json.loads(payload_str)
            except (ValueError, TypeError) as exc:
                quarantine_event(conn, rseq, None, payload_str, "MALFORMED_JSON", str(exc), as_of_norm)
                quarantined_invalid += 1
            else:
                try:
                    clean = validate_scan_event(parsed, known_hubs=known_hubs)
                except SchemaValidationError as exc:
                    ev_id = parsed.get("event_id") if isinstance(parsed, dict) and isinstance(parsed.get("event_id"), str) else None
                    quarantine_event(conn, rseq, ev_id, payload_str, exc.reason_code, str(exc), as_of_norm)
                    quarantined_invalid += 1
                else:
                    if clean["scanned_at_utc"] < allowed_cutoff:
                        quarantine_event(
                            conn, rseq, clean["event_id"], payload_str,
                            "LATE_OUTSIDE_WATERMARK",
                            f"{clean['scanned_at_utc']} < {allowed_cutoff}",
                            as_of_norm,
                        )
                        quarantined_late += 1
                    else:
                        clean["raw_seq"] = rseq
                        if record_processed_event(conn, clean, batch_id):
                            accepted += 1
                            if clean["scanned_at_utc"] > max_seen_wm:
                                max_seen_wm = clean["scanned_at_utc"]
                        else:
                            duplicates_skipped += 1
            if inject_fail_after is not None and idx == inject_fail_after:
                raise RuntimeError("injected mid-batch failure")

        recompute_hub_rollups(conn, as_of_norm, sla_threshold_minutes=sla_threshold_minutes)
        if raw_rows:
            advance_checkpoint(conn, pipeline_name, max_seq_read, max_seen_wm, actor=actor)
            append_lineage_event(
                conn,
                batch_id,
                "etl_batch_completed",
                actor,
                {
                    "read_count": len(raw_rows),
                    "accepted": accepted,
                    "duplicates_skipped": duplicates_skipped,
                    "quarantined_invalid": quarantined_invalid,
                    "quarantined_late": quarantined_late,
                    "new_seq": max_seq_read,
                    "new_watermark_utc": max_seen_wm,
                },
                as_of_norm,
            )

    return {
        "batch_id": batch_id,
        "read_count": len(raw_rows),
        "accepted": accepted,
        "duplicates_skipped": duplicates_skipped,
        "quarantined_invalid": quarantined_invalid,
        "quarantined_late": quarantined_late,
        "new_seq": max_seq_read,
        "new_watermark_utc": max_seen_wm,
    }
