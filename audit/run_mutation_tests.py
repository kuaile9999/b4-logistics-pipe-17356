"""12-mutant semantic validation harness for DispatchPipe (b4_logistics_pipe_17356)."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

PKG_ROOT = Path(__file__).resolve().parent.parent

MUTANTS = [
    ("M01", "dedup_store.py", "duplicate event counted twice",
     "INSERT OR IGNORE INTO processed_events", "INSERT OR REPLACE INTO processed_events"),
    ("M02", "hub_agg.py", "late scan dropped instead of quarantined",
     'if clean["scanned_at_utc"] < allowed_cutoff:\n                        quarantine_event(',
     'if clean["scanned_at_utc"] < allowed_cutoff:\n                        continue\n                        quarantine_event('),
    ("M03", "hub_agg.py", "invalid row poisons batch",
     "except SchemaValidationError as exc:\n                    ev_id =",
     "except SchemaValidationError as exc:\n                    raise\n                    ev_id ="),
    ("M04", "hub_agg.py", "hub count drift",
     "COUNT(*) AS parcel_count,", "COUNT(*) + 1 AS parcel_count,"),
    ("M05", "event_reader.py", "checkpoint regression",
     'if new_seq < int(cur["last_seq"]):', 'if False and new_seq < int(cur["last_seq"]):'),
    ("M06", "dlq_box.py", "DLQ dropped on quarantine",
     "conn.execute(\n            \"\"\"INSERT INTO dlq_events",
     "if False:\n            conn.execute(\n            \"\"\"INSERT INTO dlq_events"),
    ("M07", "hub_agg.py", "non-idempotent rerun",
     "COUNT(*) AS parcel_count,", "COUNT(*) + COALESCE((SELECT COUNT(*) FROM dlq_events), 0) AS parcel_count,"),
    ("M08", "db.py", "UTC cutoff skew",
     'return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")',
     'return dt.replace(tzinfo=None).strftime("%Y-%m-%dT%H:%M:%SZ")'),
    ("M09", "hub_agg.py", "partial commit rollback leak",
     "    with transaction(conn):\n        cp = get_checkpoint(conn, pipeline_name)",
     "    if True:\n        cp = get_checkpoint(conn, pipeline_name)"),
    ("M10", "validator.py", "negative delay slip",
     "if not is_strict_int(delay) or delay < 0:",
     "if False and (not is_strict_int(delay) or delay < 0):"),
    ("M11", "hub_agg.py", "broken lineage prev_hash",
     'if row["prev_hash"] != expected_prev:', 'if False and row["prev_hash"] != expected_prev:'),
    ("M12", "hub_agg.py", "v1 report break",
     "return dict(row) if row else None",
     'return {k: v for k, v in dict(row).items() if k != "sla_breach_count"} if row else None'),
]


def _run_suite(test_root):
    env = dict(os.environ, DISPATCHPIPE_TEST_ROOT=str(test_root))
    proc = subprocess.run(
        [sys.executable, "-B", "-m", "unittest", "discover", "-s", str(PKG_ROOT / "tests"), "-v"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    out = proc.stdout + "\n" + proc.stderr
    m = re.search(r"FAILED \((?:failures=(\d+))?(?:,\s*)?(?:errors=(\d+))?\)", out)
    failures = int(m.group(1)) if m and m.group(1) else 0
    errors = int(m.group(2)) if m and m.group(2) else 0
    killed_by = sorted(set(re.findall(r"^(?:FAIL|ERROR): (test_\d+_\w+)", out, re.MULTILINE)))
    return proc.returncode, failures, errors, killed_by


def main():
    results = []
    killed_count = 0
    for mid, filename, desc, old, new in MUTANTS:
        with tempfile.TemporaryDirectory() as td:
            app_dir = Path(td) / "app"
            shutil.copytree(PKG_ROOT / "environment" / "app", app_dir)
            for src in (PKG_ROOT / "solution" / "files").glob("*.py"):
                shutil.copy2(src, app_dir / src.name)
            target = app_dir / filename
            text = target.read_text(encoding="utf-8")
            if old not in text:
                raise RuntimeError(f"Mutant {mid} snippet missing in {filename}")
            target.write_text(text.replace(old, new, 1), encoding="utf-8")
            rc, failures, errors, killed_by = _run_suite(td)
            killed = rc != 0
            if killed:
                killed_count += 1
            results.append({
                "id": mid, "file": filename, "description": desc,
                "killed": killed, "failures": failures, "errors": errors, "killed_by": killed_by,
            })
            print(f"{mid} {filename:16s} ({desc:38s}) -> {'KILLED' if killed else 'SURVIVED'} ({len(killed_by)} tests)")

    summary = {
        "total": len(MUTANTS), "killed": killed_count,
        "kill_rate_pct": round(100.0 * killed_count / len(MUTANTS), 1),
        "mutants": results,
    }
    (PKG_ROOT / "audit" / "mutation_report.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"MUTATION_SUMMARY: {killed_count}/{len(MUTANTS)} killed ({summary['kill_rate_pct']}%)")
    if killed_count != len(MUTANTS):
        sys.exit(1)


if __name__ == "__main__":
    main()
