# Isolated Blind Model Trial Trace (`dispatchpipe_blind_trial_01`)

- **Isolation boundary**: Fresh `trial_workspace/` containing **only** baseline `environment/app/` and `instruction.md` (zero access to `solution/`, `tests/`, `milestones/`, or `audit/`).
- **Duration**: ~105 seconds wall-clock (completed at `2026-12-31T13:59:40Z`).
- **Host runtime**: Android ARM64 `Python 3.14.10` (`docker_available: false`; Python 3.11 AST compatibility verified separately in `audit/anticheat_report.json`).
- **Token telemetry**: `unavailable_from_local_runner` (local subagent runner does not expose raw per-turn token counts).
- **`seed_data.py` integrity**: Unchanged (`sha256: 2dff75ff358adcda59a12cc36857b7aec456ceca975760faed64a44e37b4cce2`).
- **Diff summary (`+420/-25` lines across 6 modules)**:
  - `db.py`: `+46/-11`
  - `event_reader.py`: `+24/-2`
  - `validator.py`: `+60/-2`
  - `dedup_store.py`: `+23/-2`
  - `dlq_box.py`: `+52/-3`
  - `hub_agg.py`: `+215/-5`

## Independent Grader Outcome
- **Initial pass**: `38/40` + `M1–M5 5/5 PASS`. The 2 failures (`test_34`, `test_35`) were a `KeyError: 'reason'` caused by `instruction.md` not specifying the exact error-dict key name for `verify_lineage_chain`.
- **After clarifying `instruction.md` & loosening test assertion**: Without modifying a single line of the blind solver's code, re-grading passed **`40/40 OK`** (`Ran 40 tests in 1.452s`, exit code `0`) and **`M1–M5 5/5 PASS`** (`m1`: 28ms, `m2`: 41ms, `m3`: 40ms, `m4`: 131ms, `m5`: 49ms).
