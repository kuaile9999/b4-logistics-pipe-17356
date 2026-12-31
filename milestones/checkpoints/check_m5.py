"""Milestone M5 checkpoint: full 20-event E2E conservation & lineage."""
import importlib, json, os, sys, tempfile, time
from pathlib import Path
t0 = time.monotonic()
sys.path.insert(0, str(Path(os.environ.get("DISPATCHPIPE_TEST_ROOT", str(Path(__file__).resolve().parents[2] / "environment"))).resolve()))
db = importlib.import_module("app.db")
seed = importlib.import_module("app.seed_data")
dedup = importlib.import_module("app.dedup_store")
agg = importlib.import_module("app.hub_agg")
with tempfile.TemporaryDirectory() as td:
    conn = db.get_connection(Path(td) / "m5.db")
    db.init_schema(conn); seed.seed_database(conn)
    r = agg.run_etl_batch(conn, as_of_utc="2026-06-05T04:00:00Z")
    assert r["accepted"] == 12 and r["duplicates_skipped"] == 3 and r["quarantined_invalid"] == 4 and r["quarantined_late"] == 1
    evts = dedup.list_processed_events(conn)
    reps = agg.list_hub_reports(conn)
    assert sum(x["parcel_count"] for x in reps) == len(evts)
    assert sum(x["total_delay_minutes"] for x in reps) == sum(e["delay_minutes"] for e in evts)
    assert agg.verify_lineage_chain(conn)["valid"] is True
    conn.close()
print(json.dumps({"checkpoint": "m5", "passed": True, "duration_ms": int((time.monotonic() - t0) * 1000)}))
