"""Milestone M3 checkpoint: UTC watermarks, late arrivals, monotonic checkpoint."""
import importlib, json, os, sys, tempfile, time
from pathlib import Path
t0 = time.monotonic()
sys.path.insert(0, str(Path(os.environ.get("DISPATCHPIPE_TEST_ROOT", str(Path(__file__).resolve().parents[2] / "environment"))).resolve()))
db = importlib.import_module("app.db")
seed = importlib.import_module("app.seed_data")
agg = importlib.import_module("app.hub_agg")
reader = importlib.import_module("app.event_reader")
with tempfile.TemporaryDirectory() as td:
    conn = db.get_connection(Path(td) / "m3.db")
    db.init_schema(conn); seed.seed_database(conn)
    res = agg.run_etl_batch(conn, lateness_tolerance_minutes=60, as_of_utc="2026-06-05T04:00:00Z")
    assert res["quarantined_late"] == 1
    assert reader.get_checkpoint(conn)["last_seq"] == 20
    try:
        reader.advance_checkpoint(conn, "parcel_scan_etl", 5, "2026-06-05T03:00:00Z")
        raise AssertionError("regression should raise")
    except ValueError:
        pass
    conn.close()
print(json.dumps({"checkpoint": "m3", "passed": True, "duration_ms": int((time.monotonic() - t0) * 1000)}))
