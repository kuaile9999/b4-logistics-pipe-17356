"""Milestone M2 checkpoint: schema validation & DLQ quarantine/replay."""
import importlib, json, os, sys, tempfile, time
from pathlib import Path
t0 = time.monotonic()
sys.path.insert(0, str(Path(os.environ.get("DISPATCHPIPE_TEST_ROOT", str(Path(__file__).resolve().parents[2] / "environment"))).resolve()))
db = importlib.import_module("app.db")
seed = importlib.import_module("app.seed_data")
agg = importlib.import_module("app.hub_agg")
dlq = importlib.import_module("app.dlq_box")
with tempfile.TemporaryDirectory() as td:
    conn = db.get_connection(Path(td) / "m2.db")
    db.init_schema(conn); seed.seed_database(conn)
    res = agg.run_etl_batch(conn, as_of_utc="2026-06-05T04:00:00Z")
    assert res["quarantined_invalid"] == 4
    dlq.replay_dlq_event(conn, "DLQ-00015", {"event_id":"EVT-013","parcel_id":"PCL-113","hub_id":"HUB-NORTH","event_type":"DELAYED","delay_minutes":40,"weight_grams":900,"scanned_at_utc":"2026-06-05T01:40:00Z"}, "2026-06-05T05:00:00Z")
    assert agg.get_hub_report(conn, "HUB-NORTH")["parcel_count"] == 4
    conn.close()
print(json.dumps({"checkpoint": "m2", "passed": True, "duration_ms": int((time.monotonic() - t0) * 1000)}))
