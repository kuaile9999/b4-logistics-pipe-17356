"""40-test unittest/pytest-compatible grading suite for DispatchPipe (b4_logistics_pipe_17356)."""
import hashlib
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest

V1_REPORT_KEYS = (
    "hub_id",
    "parcel_count",
    "total_delay_minutes",
    "delayed_count",
    "sla_breach_count",
    "last_updated_utc",
)


def _load_app():
    root = Path(
        os.environ.get(
            "DISPATCHPIPE_TEST_ROOT",
            str(Path(__file__).resolve().parent.parent / "environment"),
        )
    ).resolve()
    root_str = str(root)
    if sys.path[0] != root_str:
        sys.path.insert(0, root_str)
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    importlib.invalidate_caches()
    return (
        importlib.import_module("app.db"),
        importlib.import_module("app.seed_data"),
        importlib.import_module("app.event_reader"),
        importlib.import_module("app.validator"),
        importlib.import_module("app.dedup_store"),
        importlib.import_module("app.dlq_box"),
        importlib.import_module("app.hub_agg"),
    )


class DispatchPipeTests(unittest.TestCase):
    def setUp(self):
        (
            self.db,
            self.seed,
            self.reader,
            self.validator,
            self.dedup,
            self.dlq,
            self.agg,
        ) = _load_app()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "dispatchpipe.db"
        self.conn = self.db.get_connection(self.db_path)
        self.db.init_schema(self.conn)
        self.seed.seed_database(self.conn)

    def tearDown(self):
        self.conn.close()
        self.tmpdir.cleanup()

    def _valid_event(self, **overrides):
        base = {
            "event_id": "EVT-NEW-1",
            "parcel_id": "PCL-NEW-1",
            "hub_id": "HUB-NORTH",
            "event_type": "ARRIVED",
            "delay_minutes": 10,
            "weight_grams": 1000,
            "scanned_at_utc": "2026-06-05T03:00:00Z",
        }
        base.update(overrides)
        return base

    # ── Baseline v1 parity reads (01–08) ────────────────────────────────────
    def test_01_list_hubs_v1(self):
        hubs = self.reader.list_hubs(self.conn)
        self.assertEqual(len(hubs), 4)

    def test_02_read_raw_events_v1(self):
        rows = self.reader.read_raw_events(self.conn, after_seq=0, limit=50)
        self.assertEqual(len(rows), 20)

    def test_03_get_checkpoint_v1(self):
        cp = self.reader.get_checkpoint(self.conn)
        self.assertEqual(cp["last_seq"], 0)
        self.assertEqual(cp["watermark_utc"], "2026-06-05T00:00:00Z")

    def test_04_get_hub_report_preserves_v1_keys(self):
        rep = self.agg.get_hub_report(self.conn, "HUB-NORTH")
        for key in V1_REPORT_KEYS:
            self.assertIn(key, rep)

    def test_05_list_hub_reports_v1(self):
        reps = self.agg.list_hub_reports(self.conn)
        self.assertEqual(len(reps), 4)

    def test_06_list_dlq_initially_empty_v1(self):
        self.assertEqual(self.dlq.list_dlq(self.conn), [])

    def test_07_list_processed_events_initially_empty_v1(self):
        self.assertEqual(self.dedup.list_processed_events(self.conn), [])

    def test_08_list_lineage_has_genesis_v1(self):
        rows = self.agg.list_lineage(self.conn)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["prev_hash"], "GENESIS")

    # ── Schema Validation & DLQ Quarantine (09–16) ──────────────────────────
    def test_09_validator_rejects_negative_delay(self):
        with self.assertRaises(self.validator.SchemaValidationError) as ctx:
            self.validator.validate_scan_event(self._valid_event(delay_minutes=-5))
        self.assertEqual(ctx.exception.reason_code, "INVALID_DELAY")

    def test_10_validator_rejects_bool_delay_and_zero_weight(self):
        with self.assertRaises(self.validator.SchemaValidationError):
            self.validator.validate_scan_event(self._valid_event(delay_minutes=True))
        with self.assertRaises(self.validator.SchemaValidationError) as ctx:
            self.validator.validate_scan_event(self._valid_event(weight_grams=0))
        self.assertEqual(ctx.exception.reason_code, "INVALID_WEIGHT")

    def test_11_validator_rejects_unknown_hub_and_invalid_type(self):
        with self.assertRaises(self.validator.SchemaValidationError) as ctx:
            self.validator.validate_scan_event(
                self._valid_event(hub_id="HUB-BAD"), known_hubs={"HUB-NORTH"}
            )
        self.assertEqual(ctx.exception.reason_code, "UNKNOWN_HUB")
        with self.assertRaises(self.validator.SchemaValidationError):
            self.validator.validate_scan_event(self._valid_event(event_type="TELEPORT"))

    def test_12_validator_rejects_naive_timestamp_and_non_dict(self):
        with self.assertRaises(self.validator.SchemaValidationError) as ctx:
            self.validator.validate_scan_event(self._valid_event(scanned_at_utc="2026-06-05T03:00:00"))
        self.assertEqual(ctx.exception.reason_code, "INVALID_TIMESTAMP")
        with self.assertRaises(self.validator.SchemaValidationError):
            self.validator.validate_scan_event("not-a-dict")

    def test_13_validator_normalizes_utc_offset(self):
        clean = self.validator.validate_scan_event(
            self._valid_event(scanned_at_utc="2026-06-05T11:00:00+08:00")
        )
        self.assertEqual(clean["scanned_at_utc"], "2026-06-05T03:00:00Z")

    def test_14_invalid_rows_quarantined_without_aborting_valid_rows(self):
        res = self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(res["quarantined_invalid"], 4)  # seq 15, 16, 17, 18
        self.assertEqual(res["accepted"], 12)
        dlq_codes = {r["raw_seq"]: r["reason_code"] for r in self.dlq.list_dlq(self.conn)}
        self.assertEqual(dlq_codes[15], "INVALID_DELAY")
        self.assertEqual(dlq_codes[16], "UNKNOWN_HUB")
        self.assertEqual(dlq_codes[17], "INVALID_TIMESTAMP")
        self.assertEqual(dlq_codes[18], "MALFORMED_JSON")

    def test_15_quarantine_event_is_idempotent_on_raw_seq(self):
        q1 = self.dlq.quarantine_event(self.conn, 99, "E-99", "{}", "INVALID_DELAY", "neg", "2026-06-05T00:00:00Z")
        q2 = self.dlq.quarantine_event(self.conn, 99, "E-99", "{}", "INVALID_DELAY", "neg", "2026-06-05T01:00:00Z")
        self.assertEqual(q1["dlq_id"], q2["dlq_id"])
        self.assertEqual(len(self.dlq.list_dlq(self.conn)), 1)

    def test_16_replay_dlq_event_repairs_and_updates_rollup(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        before = self.agg.get_hub_report(self.conn, "HUB-NORTH")["parcel_count"]
        patched = self._valid_event(
            event_id="EVT-013", parcel_id="PCL-113", hub_id="HUB-NORTH",
            event_type="DELAYED", delay_minutes=40, weight_grams=900, scanned_at_utc="2026-06-05T01:40:00Z"
        )
        out = self.dlq.replay_dlq_event(self.conn, "DLQ-00015", patched, "2026-06-05T05:00:00Z")
        self.assertTrue(out["accepted"])
        self.assertEqual(out["status"], "replayed")
        after = self.agg.get_hub_report(self.conn, "HUB-NORTH")["parcel_count"]
        self.assertEqual(after, before + 1)
        with self.assertRaises(ValueError):
            self.dlq.replay_dlq_event(self.conn, "DLQ-00015", patched, "2026-06-05T05:05:00Z")

    # ── UTC Watermarks, Late Arrivals & Monotonic Checkpoints (17–24) ───────
    def test_17_normalize_utc_and_subtract_minutes_reject_naive(self):
        self.assertEqual(self.db.normalize_utc("2026-06-05T08:00:00+08:00"), "2026-06-05T00:00:00Z")
        self.assertEqual(self.db.normalize_utc("2026-06-04T19:00:00-05:00"), "2026-06-05T00:00:00Z")
        self.assertEqual(self.db.subtract_minutes_utc("2026-06-05T08:00:00+08:00", 60), "2026-06-04T23:00:00Z")
        with self.assertRaises(ValueError):
            self.db.normalize_utc("2026-06-05T00:00:00")

    def test_18_late_scan_within_tolerance_is_accepted(self):
        self.agg.run_etl_batch(self.conn, lateness_tolerance_minutes=60, as_of_utc="2026-06-05T04:00:00Z")
        ids = {r["event_id"] for r in self.dedup.list_processed_events(self.conn)}
        self.assertIn("EVT-010", ids)  # 23:30Z within 60m of 00:00Z
        self.assertIn("EVT-011", ids)  # 18:15-05:00 == 23:15Z within 60m of 00:00Z

    def test_19_late_scan_outside_tolerance_is_quarantined(self):
        res = self.agg.run_etl_batch(self.conn, lateness_tolerance_minutes=60, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(res["quarantined_late"], 1)
        late = self.dlq.list_dlq(self.conn, reason_code="LATE_OUTSIDE_WATERMARK")
        self.assertEqual(len(late), 1)
        self.assertEqual(late[0]["event_id"], "EVT-012")

    def test_20_exact_watermark_cutoff_boundary_accepted(self):
        # Insert event at exact cutoff 2026-06-04T23:00:00Z (60m before 00:00Z)
        self.conn.execute(
            "INSERT INTO raw_scan_events VALUES (21, ?, '2026-06-05T02:10:00Z')",
            (json.dumps(self._valid_event(event_id="EVT-EXACT", scanned_at_utc="2026-06-04T23:00:00Z")),),
        )
        self.conn.commit()
        self.agg.run_etl_batch(self.conn, lateness_tolerance_minutes=60, as_of_utc="2026-06-05T04:00:00Z")
        self.assertTrue(self.dedup.is_duplicate(self.conn, "EVT-EXACT"))

    def test_21_checkpoint_advances_monotonically(self):
        res = self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        cp = self.reader.get_checkpoint(self.conn)
        self.assertEqual(cp["last_seq"], 20)
        self.assertEqual(cp["watermark_utc"], "2026-06-05T02:00:00Z")
        self.assertEqual(res["new_seq"], 20)

    def test_22_checkpoint_seq_regression_rejected(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        with self.assertRaises(ValueError):
            self.reader.advance_checkpoint(self.conn, "parcel_scan_etl", 5, "2026-06-05T03:00:00Z")

    def test_23_checkpoint_watermark_regression_rejected(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        with self.assertRaises(ValueError):
            self.reader.advance_checkpoint(self.conn, "parcel_scan_etl", 25, "2026-06-05T01:00:00Z")

    def test_24_chunked_paginated_etl_matches_single_pass(self):
        # Run 4 chunks of limit=5 with 180m lateness tolerance (covers 23:15Z even as watermark advances to 01:30Z; seq 14 at 10:00Z stays late)
        for _ in range(4):
            self.agg.run_etl_batch(self.conn, limit=5, lateness_tolerance_minutes=180, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(len(self.dedup.list_processed_events(self.conn)), 12)
        self.assertEqual(len(self.dlq.list_dlq(self.conn)), 5)
        self.assertEqual(self.reader.get_checkpoint(self.conn)["last_seq"], 20)

    # ── Deduplication, Rollups, Concurrency & Rollback (25–32) ──────────────
    def test_25_duplicate_event_ids_skipped_not_double_counted(self):
        res = self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(res["duplicates_skipped"], 3)
        self.assertEqual(res["accepted"], 12)

    def test_26_idempotent_rerun_from_seq_zero_produces_identical_reports(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        first_reps = self.agg.list_hub_reports(self.conn)
        r2 = self.agg.run_etl_batch(self.conn, after_seq=0, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(r2["accepted"], 0)
        self.assertEqual(self.agg.list_hub_reports(self.conn), first_reps)

    def test_27_exact_parcel_and_delay_minute_conservation(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        evts = self.dedup.list_processed_events(self.conn)
        reps = self.agg.list_hub_reports(self.conn)
        self.assertEqual(sum(r["parcel_count"] for r in reps), len(evts))
        self.assertEqual(sum(r["total_delay_minutes"] for r in reps), sum(e["delay_minutes"] for e in evts))

    def test_28_sla_breach_boundary_strictly_greater_than_threshold(self):
        self.agg.run_etl_batch(self.conn, sla_threshold_minutes=30, as_of_utc="2026-06-05T04:00:00Z")
        # HUB-SOUTH has EVT-003(0), EVT-004(30 == threshold -> NOT breach), EVT-010(20)
        south = self.agg.get_hub_report(self.conn, "HUB-SOUTH")
        self.assertEqual(south["sla_breach_count"], 0)
        north = self.agg.get_hub_report(self.conn, "HUB-NORTH")
        self.assertEqual(north["sla_breach_count"], 1)  # EVT-002(45)

    def test_29_v1_report_keys_preserved_after_etl(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        for rep in self.agg.list_hub_reports(self.conn):
            for key in V1_REPORT_KEYS:
                self.assertIn(key, rep)

    def test_30_concurrent_12_thread_dedup_inserts_exactly_once(self):
        evt = self._valid_event(event_id="EVT-RACE-1")
        evt["raw_seq"] = 999
        barrier = threading.Barrier(12)
        lock = threading.Lock()
        inserted = []

        def worker():
            tc = self.db.get_connection(self.db_path)
            try:
                barrier.wait()
                ok = self.dedup.record_processed_event(tc, evt, "RACE-BATCH")
                with lock:
                    inserted.append(ok)
            finally:
                tc.close()

        threads = [threading.Thread(target=worker) for _ in range(12)]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(sum(1 for x in inserted if x), 1)
        self.assertEqual(len(self.dedup.list_processed_events(self.conn)), 1)

    def test_31_mid_batch_failure_rolls_back_all_tables_atomically(self):
        with self.assertRaises(RuntimeError):
            self.agg.run_etl_batch(self.conn, inject_fail_after=8, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(len(self.dedup.list_processed_events(self.conn)), 0)
        self.assertEqual(len(self.dlq.list_dlq(self.conn)), 0)
        self.assertEqual(self.reader.get_checkpoint(self.conn)["last_seq"], 0)
        self.assertEqual(len(self.agg.list_lineage(self.conn)), 1)
        self.assertEqual(sum(r["parcel_count"] for r in self.agg.list_hub_reports(self.conn)), 0)

    def test_32_empty_batch_is_safe_noop(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        lineage_before = len(self.agg.list_lineage(self.conn))
        res = self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T05:00:00Z")
        self.assertEqual(res["read_count"], 0)
        self.assertEqual(res["accepted"], 0)
        self.assertEqual(len(self.agg.list_lineage(self.conn)), lineage_before)

    # ── SHA-256 Lineage Chain & Coupled E2E (33–40) ─────────────────────────
    def test_33_lineage_chain_valid_after_batches(self):
        self.agg.run_etl_batch(self.conn, limit=10, as_of_utc="2026-06-05T04:00:00Z")
        self.agg.run_etl_batch(self.conn, limit=10, as_of_utc="2026-06-05T04:05:00Z")
        res = self.agg.verify_lineage_chain(self.conn)
        self.assertTrue(res["valid"])
        self.assertEqual(res["checked"], 3)
        self.assertEqual(res["errors"], [])

    def test_34_lineage_chain_detects_forged_prev_hash_with_recomputed_entry_hash(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        last = self.agg.list_lineage(self.conn)[-1]
        forged_prev = "a" * 64
        raw = f"{forged_prev}|{last['batch_id']}|{last['event_type']}|{last['actor']}|{last['payload_json']}|{last['created_at_utc']}"
        forged_entry = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        self.conn.execute(
            "UPDATE etl_lineage SET prev_hash = ?, entry_hash = ? WHERE seq = ?",
            (forged_prev, forged_entry, last["seq"]),
        )
        self.conn.commit()
        res = self.agg.verify_lineage_chain(self.conn)
        self.assertFalse(res["valid"])
        self.assertTrue(any("prev_hash_mismatch" in str(e) for e in res["errors"]))

    def test_35_lineage_chain_detects_tampered_payload_hash(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        last = self.agg.list_lineage(self.conn)[-1]
        self.conn.execute(
            "UPDATE etl_lineage SET payload_json = ? WHERE seq = ?",
            ('{"tampered":true}', last["seq"]),
        )
        self.conn.commit()
        res = self.agg.verify_lineage_chain(self.conn)
        self.assertFalse(res["valid"])
        self.assertTrue(any("entry_hash_mismatch" in str(e) for e in res["errors"]))

    def test_36_all_four_hub_rollups_exact_values(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z", sla_threshold_minutes=30)
        by_hub = {r["hub_id"]: r for r in self.agg.list_hub_reports(self.conn)}
        self.assertEqual(by_hub["HUB-NORTH"]["parcel_count"], 3)
        self.assertEqual(by_hub["HUB-NORTH"]["total_delay_minutes"], 60)
        self.assertEqual(by_hub["HUB-SOUTH"]["parcel_count"], 3)
        self.assertEqual(by_hub["HUB-SOUTH"]["total_delay_minutes"], 50)
        self.assertEqual(by_hub["HUB-EAST"]["parcel_count"], 3)
        self.assertEqual(by_hub["HUB-EAST"]["total_delay_minutes"], 75)
        self.assertEqual(by_hub["HUB-WEST"]["parcel_count"], 3)
        self.assertEqual(by_hub["HUB-WEST"]["total_delay_minutes"], 60)

    def test_37_validator_rejects_missing_parcel_id(self):
        with self.assertRaises(self.validator.SchemaValidationError) as ctx:
            self.validator.validate_scan_event(self._valid_event(parcel_id="  "))
        self.assertEqual(ctx.exception.reason_code, "MISSING_FIELD")

    def test_38_negative_lateness_tolerance_rejected(self):
        with self.assertRaises(ValueError):
            self.agg.run_etl_batch(self.conn, lateness_tolerance_minutes=-10)

    def test_39_replay_invalid_patch_leaves_dlq_quarantined(self):
        self.agg.run_etl_batch(self.conn, as_of_utc="2026-06-05T04:00:00Z")
        with self.assertRaises(self.validator.SchemaValidationError):
            self.dlq.replay_dlq_event(self.conn, "DLQ-00015", self._valid_event(delay_minutes=-1), "2026-06-05T05:00:00Z")
        rec = [r for r in self.dlq.list_dlq(self.conn) if r["dlq_id"] == "DLQ-00015"][0]
        self.assertEqual(rec["status"], "quarantined")

    def test_40_full_end_to_end_pipeline_lifecycle(self):
        # 1. Fail mid-batch -> zero side effects
        with self.assertRaises(RuntimeError):
            self.agg.run_etl_batch(self.conn, inject_fail_after=5, as_of_utc="2026-06-05T04:00:00Z")
        self.assertEqual(self.reader.get_checkpoint(self.conn)["last_seq"], 0)
        # 2. Paginated full ETL (2 batches; 180m tolerance covers 23:15Z after batch 1 advances watermark to 01:20Z, still quarantines 10:00Z)
        r1 = self.agg.run_etl_batch(self.conn, limit=10, lateness_tolerance_minutes=180, as_of_utc="2026-06-05T04:00:00Z")
        r2 = self.agg.run_etl_batch(self.conn, limit=10, lateness_tolerance_minutes=180, as_of_utc="2026-06-05T04:01:00Z")
        self.assertEqual(r1["accepted"] + r2["accepted"], 12)
        self.assertEqual(r1["duplicates_skipped"] + r2["duplicates_skipped"], 3)
        self.assertEqual(r1["quarantined_invalid"] + r2["quarantined_invalid"], 4)
        self.assertEqual(r1["quarantined_late"] + r2["quarantined_late"], 1)
        # 3. Repair & replay DLQ-00015
        self.dlq.replay_dlq_event(
            self.conn, "DLQ-00015",
            self._valid_event(event_id="EVT-013", parcel_id="PCL-113", hub_id="HUB-NORTH", delay_minutes=40, scanned_at_utc="2026-06-05T01:40:00Z"),
            "2026-06-05T04:05:00Z",
        )
        # 4. Idempotent rerun from seq 0
        self.agg.run_etl_batch(self.conn, after_seq=0, as_of_utc="2026-06-05T04:10:00Z")
        # 5. Conservation & intact lineage chain
        evts = self.dedup.list_processed_events(self.conn)
        reps = self.agg.list_hub_reports(self.conn)
        self.assertEqual(len(evts), 13)
        self.assertEqual(sum(r["parcel_count"] for r in reps), 13)
        self.assertEqual(sum(r["total_delay_minutes"] for r in reps), sum(e["delay_minutes"] for e in evts))
        self.assertTrue(self.agg.verify_lineage_chain(self.conn)["valid"])


if __name__ == "__main__":
    unittest.main()
