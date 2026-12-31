# DispatchPipe — Logistics Parcel Scan ETL Refactoring (`b4_logistics_pipe_17356`)

Original Harbor-format benchmark task for **ClawHunt Order `#17356`** (`B4 数据管道重构·物流调度·困难·#08343`): refactors a brittle parcel-scan ingestion script into a **staged, idempotent, crash-safe ETL pipeline** across 5 coupled Python/SQLite modules (`event_reader.py`, `validator.py`, `dedup_store.py`, `dlq_box.py`, `hub_agg.py`, plus `db.py` & `seed_data.py`):
1. **Strict Schema Validation & DLQ Quarantine** (`validator.py`, `dlq_box.py`): rejects malformed JSON, missing/unknown hubs, invalid event types, negative/bool delays, non-positive weights, and naive timestamps; quarantines poison rows idempotently without aborting valid rows and supports DLQ repair replay.
2. **UTC Watermarks & Monotonic Checkpoints** (`db.py`, `event_reader.py`): normalizes explicit timezone offsets (`+08:00`/`-05:00`/`Z`), accepts late scans within watermark tolerance, quarantines late scans outside tolerance (`LATE_OUTSIDE_WATERMARK`), and forbids checkpoint sequence/watermark regression.
3. **Concurrent Deduplication & Conservation** (`dedup_store.py`, `hub_agg.py`): atomic `INSERT OR IGNORE` deduplication (12-thread race-safe), idempotent rollups guaranteeing exact per-hub parcel & delay-minute parity across reruns, legacy v1 report field parity, and mid-batch rollback safety.
4. **SHA-256 Hash-Chained Lineage** (`hub_agg.py`): tamper-evident ETL lineage chain catching both forged `prev_hash` (even with recomputed `entry_hash`) and altered payload/`entry_hash`.

## Acceptance Criteria Mapping (AC 1–6)

| AC | Requirement | Files & Verified Result |
| :--- | :--- | :--- |
| **AC 1** | Reproducible Harbor package (spec, env, ref, tests) | `task.toml`, `instruction.md`, `environment/`, `solution/`, `tests/`, `ci/` |
| **AC 2** | Reference passes; empty/baseline fails | `audit/reference_test.log` (`40/40 OK`), `audit/baseline_test.log` (`8P / 32F+E`) |
| **AC 3** | Mutation testing validation | `audit/run_mutation_tests.py`, `audit/mutation_report.json` (`12/12 KILLED`) |
| **AC 4** | Milestones, DAG & checkpoints | `milestones/milestones.md`, `milestones/dependency_graph.md`, `milestones/checkpoints/check_m1..m5.py` (`5/5 PASS`), `milestones/run_metrics.json` |
| **AC 5** | Blind model trial & anti-cheat audit | `audit/model_trial_trace.md`, `audit/model_trial_grade.json` (`40/40 + 5/5`), `audit/verify_anticheat.py`, `audit/anticheat_report.json` (`overall_passed: true`, Python 3.11 AST OK) |
| **AC 6** | Provenance & AI-training license | `LICENSE_AND_PROVENANCE.md`, `SHA256SUMS.txt` |

## One-Command Verification

```bash
# 1. Verify file integrity
sha256sum -c SHA256SUMS.txt

# 2. Confirm baseline passes legacy reads (01-08) and fails ETL checks (09-40)
DISPATCHPIPE_TEST_ROOT="$PWD/environment" bash tests/test.sh "$PWD/environment"

# 3. Apply reference solution to clean temp copy (40/40 PASS + M1-M5 PASS)
TMP="$(mktemp -d)" && cp -r environment/app "$TMP/app" && bash solution/solve.sh "$TMP/app"
DISPATCHPIPE_TEST_ROOT="$TMP" bash tests/test.sh "$TMP"
for i in 1 2 3 4 5; do DISPATCHPIPE_TEST_ROOT="$TMP" python3 -B "milestones/checkpoints/check_m${i}.py"; done
rm -rf "$TMP"

# 4. Run 12-mutant validation, anti-cheat (+ Python 3.11 AST check), or Docker CI
python3 -B audit/run_mutation_tests.py
python3 -B audit/verify_anticheat.py
bash ci/verify_docker.sh
```

> Ready-to-enable GitHub Actions workflow template lives at `ci/github_actions_verify.yml` (kept under `ci/` because the publishing token carries `public_repo` without `workflow` scope). See `audit/ENVIRONMENT_NOTE.md` for honest host runtime disclosure.
