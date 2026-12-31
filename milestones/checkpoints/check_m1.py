"""Milestone M1 checkpoint: schema, v1 parity, UTC helpers."""
import importlib, json, os, sys, tempfile, time
from pathlib import Path
t0 = time.monotonic()
sys.path.insert(0, str(Path(os.environ.get("DISPATCHPIPE_TEST_ROOT", str(Path(__file__).resolve().parents[2] / "environment"))).resolve()))
db = importlib.import_module("app.db")
seed = importlib.import_module("app.seed_data")
reader = importlib.import_module("app.event_reader")
with tempfile.TemporaryDirectory() as td:
    conn = db.get_connection(Path(td) / "m1.db")
    db.init_schema(conn); seed.seed_database(conn)
    assert len(reader.list_hubs(conn)) == 4
    assert len(reader.read_raw_events(conn)) == 20
    assert db.normalize_utc("2026-06-05T08:00:00+08:00") == "2026-06-05T00:00:00Z"
    assert db.subtract_minutes_utc("2026-06-05T00:00:00Z", 60) == "2026-06-04T23:00:00Z"
    conn.close()
print(json.dumps({"checkpoint": "m1", "passed": True, "duration_ms": int((time.monotonic() - t0) * 1000)}))
