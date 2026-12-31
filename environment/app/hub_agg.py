"""Baseline v1 hub report & lineage reads."""
V1_REPORT_KEYS = (
    "hub_id",
    "parcel_count",
    "total_delay_minutes",
    "delayed_count",
    "sla_breach_count",
    "last_updated_utc",
)
GENESIS_HASH = "GENESIS"


def get_hub_report(conn, hub_id):
    row = conn.execute("SELECT * FROM hub_reports WHERE hub_id = ?", (hub_id,)).fetchone()
    return dict(row) if row else None


def list_hub_reports(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM hub_reports ORDER BY hub_id").fetchall()]


def list_lineage(conn):
    return [dict(r) for r in conn.execute("SELECT * FROM etl_lineage ORDER BY seq ASC").fetchall()]


def append_lineage_event(conn, batch_id, event_type, actor, payload, at_utc):
    raise NotImplementedError("append_lineage_event not implemented in baseline")


def verify_lineage_chain(conn):
    raise NotImplementedError("verify_lineage_chain not implemented in baseline")


def recompute_hub_rollups(conn, as_of_utc, sla_threshold_minutes=30):
    raise NotImplementedError("recompute_hub_rollups not implemented in baseline")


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
    raise NotImplementedError("run_etl_batch not implemented in baseline")
