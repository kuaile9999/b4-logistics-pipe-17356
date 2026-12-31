# DispatchPipe — Subtask Dependency Graph

```mermaid
flowchart TD
    M1["M1: Foundation (db.py WAL + savepoint tx + UTC + v1 reads)"]
    M2["M2: Schema Validator & Idempotent DLQ Quarantine/Replay"]
    M3["M3: UTC Watermark Cutoff & Monotonic Checkpoint Controller"]
    M4["M4: 12-Thread Dedup + Atomic Batch Rollback + SHA-256 Lineage"]
    M5["M5: Coupled 20-Event E2E Pipeline & Per-Hub Conservation"]

    M1 --> M2
    M1 --> M3
    M2 --> M4
    M3 --> M4
    M4 --> M5
```
