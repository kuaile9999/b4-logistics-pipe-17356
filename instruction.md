# DispatchPipe — Logistics Parcel Scan ETL Refactoring

You are refactoring **DispatchPipe**, a pure-Python 3.11+ / SQLite WAL parcel-scan data pipeline in `app/`. The legacy v1 codebase supports read queries (`list_hubs`, `read_raw_events`, `get_checkpoint`, `get_hub_report`, `list_hub_reports`, `list_dlq`, `list_processed_events`, `list_lineage`), but lacks strict schema validation, dead-letter quarantine, UTC watermark handling, monotonic checkpoints, concurrent deduplication, atomic batch rollback, and hash-chained ETL lineage.

Do **not** modify `app/seed_data.py`. Use Python standard library only. Preserve all legacy v1 report dict keys returned by `get_hub_report` and `list_hub_reports`:
`hub_id`, `parcel_count`, `total_delay_minutes`, `delayed_count`, `sla_breach_count`, `last_updated_utc`.

## Database Schema (defined in `app/db.py: init_schema(conn)`)

- `hubs(hub_id PK, name, region, active)`
- `raw_scan_events(raw_seq PK, payload_json, ingested_at_utc)`
- `processed_events(event_id PK, raw_seq, parcel_id, hub_id FK, event_type, delay_minutes, weight_grams, scanned_at_utc, batch_id)`
- `dlq_events(dlq_id PK, raw_seq UNIQUE, event_id nullable, raw_payload_json, reason_code, reason_detail, status, quarantined_at_utc, replayed_at_utc)`
- `hub_reports(hub_id PK FK, parcel_count, total_delay_minutes, delayed_count, sla_breach_count, last_updated_utc)`
- `pipeline_checkpoints(pipeline_name PK, last_seq, watermark_utc, updated_at_utc)`
- `etl_lineage(seq PK AUTOINCREMENT, batch_id, event_type, actor, payload_json, prev_hash, entry_hash, created_at_utc)`

---

## Module Specifications

### 1. `app/db.py`
- `get_connection(db_path) -> sqlite3.Connection`: WAL mode, `busy_timeout = 5000`, `PRAGMA foreign_keys = ON`, `row_factory = sqlite3.Row`, `isolation_level = None`.
- `transaction(conn)`: thread-safe savepoint-reentrant `BEGIN IMMEDIATE` context manager (handles nested calls via `SAVEPOINT sp_<n>` and respects an already-open `conn.in_transaction`).
- `is_strict_int(v) -> bool`: `isinstance(v, int) and not isinstance(v, bool)`.
- `normalize_utc(ts_str: str) -> str`: parse ISO-8601 timestamp string (`Z` or explicit numeric offset such as `+08:00`, `-05:00`, `+05:30`), convert to UTC, return canonical `YYYY-MM-DDTHH:MM:SSZ`. **Raise `ValueError`** on empty/non-string input, naive timestamps without timezone offset, or invalid strings.
- `subtract_minutes_utc(ts_str: str, minutes: int) -> str`: normalize `ts_str` via `normalize_utc`, validate `is_strict_int(minutes) and minutes >= 0`, subtract `timedelta(minutes=minutes)`, return canonical `YYYY-MM-DDTHH:MM:SSZ`.

### 2. `app/event_reader.py`
- `list_hubs(conn) -> list[dict]`
- `read_raw_events(conn, after_seq=0, limit=100) -> list[dict]`: rows where `raw_seq > after_seq`, ordered `raw_seq ASC LIMIT limit`.
- `get_checkpoint(conn, pipeline_name="parcel_scan_etl") -> dict | None`
- `advance_checkpoint(conn, pipeline_name, new_seq, new_watermark_utc, actor="system") -> dict`:
  - Enforce `is_strict_int(new_seq) and new_seq >= 0`, normalize `new_watermark_utc` via `normalize_utc`.
  - Inside `transaction(conn)`: fetch current checkpoint (`ValueError` if missing).
  - **Monotonic invariant**: raise `ValueError` if `new_seq < cur_seq` OR `normalize_utc(new_watermark_utc) < normalize_utc(cur_watermark)`.
  - Update `last_seq`, `watermark_utc`, `updated_at_utc = wm_norm`, return updated checkpoint dict.

### 3. `app/validator.py`
- `class SchemaValidationError(ValueError):` carrying attribute `reason_code: str` (`super().__init__(message)` and `self.reason_code = reason_code`).
- `VALID_EVENT_TYPES = {"ARRIVED", "SORTED", "DEPARTED", "DELIVERED", "DELAYED"}`.
- `validate_scan_event(raw_event, known_hubs=None) -> dict`:
  - Require `isinstance(raw_event, dict)` (else `reason_code="NOT_AN_OBJECT"`).
  - Require non-empty string `event_id`, `parcel_id`, `hub_id` (else `"MISSING_FIELD"`).
  - If `known_hubs is not None` and `hub_id not in known_hubs`: raise `SchemaValidationError(..., reason_code="UNKNOWN_HUB")`.
  - Require `event_type in VALID_EVENT_TYPES` (else `"INVALID_EVENT_TYPE"`).
  - Require `is_strict_int(delay_minutes) and delay_minutes >= 0` (else `"INVALID_DELAY"`).
  - Require `is_strict_int(weight_grams) and weight_grams > 0` (else `"INVALID_WEIGHT"`).
  - Normalize `scanned_at_utc` via `normalize_utc` (on `ValueError`, raise `SchemaValidationError(..., reason_code="INVALID_TIMESTAMP")`).
  - Return clean normalized dict: `{"event_id", "parcel_id", "hub_id", "event_type", "delay_minutes", "weight_grams", "scanned_at_utc"}`.

### 4. `app/dedup_store.py`
- `is_duplicate(conn, event_id) -> bool`
- `list_processed_events(conn, hub_id=None) -> list[dict]`
- `record_processed_event(conn, clean_event, batch_id) -> bool`:
  - Inside `transaction(conn)` (`BEGIN IMMEDIATE` so concurrent threads never race!): execute `INSERT OR IGNORE INTO processed_events (...) VALUES (...)`. Return `True` if `cur.rowcount == 1` (newly inserted), `False` if duplicate `event_id`.

### 5. `app/dlq_box.py`
- `list_dlq(conn, reason_code=None, status=None) -> list[dict]`
- `quarantine_event(conn, raw_seq, event_id, raw_payload_json, reason_code, reason_detail, quarantined_at_utc) -> dict`:
  - Normalize `quarantined_at_utc`. Inside `transaction(conn)`: **idempotent on `raw_seq`** — if a row already exists for `raw_seq`, return it unchanged without inserting a duplicate! Otherwise insert with `dlq_id = f"DLQ-{raw_seq:05d}"`, `status = "quarantined"`, `replayed_at_utc = None`, return inserted dict.
- `replay_dlq_event(conn, dlq_id, patched_event, as_of_utc, sla_threshold_minutes=30) -> dict`:
  - Normalize `as_of_utc`. Inside `transaction(conn)`: fetch DLQ row (`ValueError` if missing or `status == "replayed"`). Validate `patched_event` using `validate_scan_event(patched_event, known_hubs=...)`. Record via `dedup_store.record_processed_event(conn, clean, f"REPLAY-{dlq_id}")` (store `raw_seq = dlq_row["raw_seq"]` on `clean`!). Update `dlq_events SET status = 'replayed', replayed_at_utc = as_of_norm`. Recompute `hub_reports` via `hub_agg.recompute_hub_rollups(conn, as_of_norm, sla_threshold_minutes)`. Return `{"dlq_id": dlq_id, "event_id": clean["event_id"], "accepted": inserted, "status": "replayed"}`.

### 6. `app/hub_agg.py`
- `V1_REPORT_KEYS = ("hub_id", "parcel_count", "total_delay_minutes", "delayed_count", "sla_breach_count", "last_updated_utc")`
- `GENESIS_HASH = "GENESIS"`
- `get_hub_report(conn, hub_id) -> dict | None`
- `list_hub_reports(conn) -> list[dict]`
- `list_lineage(conn) -> list[dict]`
- Canonical lineage hash formula:
  - `payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))`
  - `entry_hash = sha256(f"{prev_hash}|{batch_id}|{event_type}|{actor}|{payload_json}|{created_at_utc}")`
- `append_lineage_event(conn, batch_id, event_type, actor, payload, at_utc) -> dict`
- `verify_lineage_chain(conn) -> dict`:
  - Walk rows ordered by `seq ASC`, starting `expected_prev = "GENESIS"`.
  - Check **both** `row["prev_hash"] == expected_prev` (append `{"seq": row["seq"], "reason": "prev_hash_mismatch"}`) and `row["entry_hash"] == recomputed_hash` (append `{"seq": row["seq"], "reason": "entry_hash_mismatch"}`), advancing `expected_prev = row["entry_hash"]`.
  - Return `{"valid": len(errors) == 0, "checked": len(rows), "errors": errors}`.
- `recompute_hub_rollups(conn, as_of_utc, sla_threshold_minutes=30) -> list[dict]`:
  - Normalize `as_of_utc`. For every hub in `hubs`: compute `parcel_count = COUNT(*)`, `total_delay_minutes = COALESCE(SUM(delay_minutes), 0)`, `delayed_count = COUNT(CASE WHEN delay_minutes > 0 THEN 1 END)`, `sla_breach_count = COUNT(CASE WHEN delay_minutes > sla_threshold_minutes THEN 1 END)` directly from `processed_events`. Upsert into `hub_reports` (`last_updated_utc = as_of_norm`). Return `list_hub_reports(conn)`.
- `run_etl_batch(conn, pipeline_name="parcel_scan_etl", after_seq=None, limit=100, lateness_tolerance_minutes=60, as_of_utc="2026-06-05T00:00:00Z", sla_threshold_minutes=30, inject_fail_after=None, actor="system") -> dict`:
  - Normalize `as_of_utc`. Execute ALL stages inside **one outer `transaction(conn)`** (`BEGIN IMMEDIATE`) so any exception (including `inject_fail_after`) rolls back `processed_events`, `dlq_events`, `hub_reports`, `pipeline_checkpoints`, and `etl_lineage` atomically!
  - Load checkpoint `(cur_seq, cur_watermark)`. `start_seq = after_seq if after_seq is not None else cur_seq`.
  - Read raw rows (`raw_seq > start_seq`, ordered `raw_seq ASC LIMIT limit`).
  - `allowed_cutoff = subtract_minutes_utc(cur_watermark, lateness_tolerance_minutes)`.
  - `max_seen_watermark = cur_watermark`; `max_seq_read = cur_seq`.
  - Generate `batch_id = f"BATCH-{uuid4().hex[:10].upper()}"`.
  - For `idx, raw_row` in `enumerate(raw_rows, 1)`:
    - Update `max_seq_read = max(max_seq_read, int(raw_row["raw_seq"]))`.
    - Try `json.loads(raw_row["payload_json"])`; on failure quarantine with `reason_code="MALFORMED_JSON"`, increment `quarantined_invalid`, continue.
    - Try `clean = validate_scan_event(parsed, known_hubs=known_hubs)`; on `SchemaValidationError` quarantine with `reason_code=exc.reason_code`, increment `quarantined_invalid`, continue.
    - If `clean["scanned_at_utc"] < allowed_cutoff`: quarantine with `reason_code="LATE_OUTSIDE_WATERMARK"`, increment `quarantined_late`, continue.
    - Attach `clean["raw_seq"] = int(raw_row["raw_seq"])`. Call `record_processed_event(conn, clean, batch_id)`: if `True`, increment `accepted` and set `max_seen_watermark = max(max_seen_watermark, clean["scanned_at_utc"])`; else increment `duplicates_skipped`.
    - If `inject_fail_after is not None and idx == inject_fail_after`: raise `RuntimeError("injected mid-batch failure")`.
  - Recompute rollups via `recompute_hub_rollups(conn, as_of_norm, sla_threshold_minutes)`.
  - If `raw_rows` is non-empty: advance checkpoint via `advance_checkpoint(conn, pipeline_name, max_seq_read, max_seen_watermark, actor=actor)` and append lineage event (`event_type="etl_batch_completed"`).
  - Return `{"batch_id": batch_id, "read_count": len(raw_rows), "accepted": accepted, "duplicates_skipped": duplicates_skipped, "quarantined_invalid": quarantined_invalid, "quarantined_late": quarantined_late, "new_seq": max_seq_read, "new_watermark_utc": max_seen_watermark}`.
