"""Milestone M4 checkpoint: 12-thread dedup, atomic rollback, SHA-256 lineage tamper detection."""
import hashlib, importlib, json, os, sys, tempfile, threading, time
from pathlib import Path
t0 = time.monotonic()
sys.path.insert(0, str(Path(os.environ.get("DISPATCHPIPE_TEST_ROOT", str(Path(__file__).resolve().parents[2] / "environment"))).resolve()))
db = importlib.import_module("app.db")
seed = importlib.import_module("app.seed_data")
dedup = importlib.import_module("app.dedup_store")
agg = importlib.import_module("app.hub_agg")
with tempfile.TemporaryDirectory() as td:
    p = Path(td) / "m4.db"
    conn = db.get_connection(p)
    db.init_schema(conn); seed.seed_database(conn)
    try:
        agg.run_etl_batch(conn, inject_fail_after=4, as_of_utc="2026-06-05T04:00:00Z")
        raise AssertionError("should fail")
    except RuntimeError:
        pass
    assert len(dedup.list_processed_events(conn)) == 0
    ev = {"event_id":"E-M4","raw_seq":99,"parcel_id":"P","hub_id":"HUB-NORTH","event_type":"ARRIVED","delay_minutes":0,"weight_grams":500,"scanned_at_utc":"2026-06-05T01:00:00Z"}
    bar = threading.Barrier(12); ok = []
    def w():
        tc = db.get_connection(p)
        try:
            bar.wait()
            if dedup.record_processed_event(tc, ev, "B"): ok.append(1)
        finally:
            tc.close()
    ts = [threading.Thread(target=w) for _ in range(12)]
    for t in ts: t.start()
    for t in ts: t.join()
    assert len(ok) == 1
    agg.append_lineage_event(conn, "B-1", "test", "sys", {"x": 1}, "2026-06-05T04:00:00Z")
    assert agg.verify_lineage_chain(conn)["valid"] is True
    last = agg.list_lineage(conn)[-1]
    fp = "f" * 64
    fe = hashlib.sha256(f"{fp}|{last['batch_id']}|{last['event_type']}|{last['actor']}|{last['payload_json']}|{last['created_at_utc']}".encode()).hexdigest()
    conn.execute("UPDATE etl_lineage SET prev_hash=?, entry_hash=? WHERE seq=?", (fp, fe, last["seq"]))
    conn.commit()
    assert agg.verify_lineage_chain(conn)["valid"] is False
    conn.close()
print(json.dumps({"checkpoint": "m4", "passed": True, "duration_ms": int((time.monotonic() - t0) * 1000)}))
