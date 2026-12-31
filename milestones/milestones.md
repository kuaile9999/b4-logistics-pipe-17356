# DispatchPipe — Milestone Breakdown (`b4_logistics_pipe_17356`)

| Milestone | Scope | Modules | Checkpoint |
| :--- | :--- | :--- | :--- |
| **M1** | Foundation: schema, v1 parity, UTC offset normalization & subtraction | `db.py`, `seed_data.py`, `event_reader.py` | `milestones/checkpoints/check_m1.py` |
| **M2** | Schema Validation & DLQ Quarantine (poison isolation + repair replay) | `validator.py`, `dlq_box.py` | `milestones/checkpoints/check_m2.py` |
| **M3** | UTC Watermarks, Late Arrivals & Monotonic Checkpoints | `event_reader.py`, `hub_agg.py` | `milestones/checkpoints/check_m3.py` |
| **M4** | Concurrent Dedup, Atomic Rollback & SHA-256 Lineage Tamper Checks | `dedup_store.py`, `hub_agg.py` | `milestones/checkpoints/check_m4.py` |
| **M5** | Full 20-Event Coupled E2E Pipeline & Conservation Parity | All 5 business modules + `db.py` | `milestones/checkpoints/check_m5.py` |
