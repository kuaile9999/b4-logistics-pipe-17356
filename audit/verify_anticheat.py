"""Anti-cheat, Python 3.11 AST compatibility, secret scan, and multi-seed fuzz audit."""
import ast
import importlib
import json
from pathlib import Path
import random
import re
import shutil
import sys
import tempfile

PKG_ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN_PATTERNS = [
    r"ghp_[A-Za-z0-9]{20,}",
    r"github_pat_[A-Za-z0-9_]{20,}",
    r"cph_[A-Za-z0-9]{20,}",
    r"/data/user/0/",
    r"13581818640",
    r"GcFixVM",
    r"BrokerStream",
    r"FleetMaintain",
    r"RouteRecover",
    r"22740",
    r"22601",
    r"17115",
    r"16956",
    r"小鱼破甲",
]


def check_solution_isolation():
    df = (PKG_ROOT / "environment" / "Dockerfile").read_text(encoding="utf-8")
    copies = bool(re.search(r"^\s*(COPY|ADD)\s+.*(solution|tests)", df, re.MULTILINE | re.IGNORECASE))
    env_app = PKG_ROOT / "environment" / "app"
    artifacts = any("solve.sh" in p.name for p in env_app.rglob("*"))
    unsolved = "NotImplementedError" in (env_app / "hub_agg.py").read_text(encoding="utf-8")
    return {
        "passed": (not copies) and (not artifacts) and unsolved,
        "dockerfile_copies_solution": copies,
        "solve_artifacts_in_environment": artifacts,
        "baseline_is_unsolved": unsolved,
    }


def check_python_311_ast():
    py_files = sorted(p for p in PKG_ROOT.rglob("*.py") if "__pycache__" not in p.parts)
    errors = []
    for pf in py_files:
        try:
            ast.parse(pf.read_text(encoding="utf-8"), filename=str(pf.relative_to(PKG_ROOT)), feature_version=(3, 11))
        except SyntaxError as exc:
            errors.append({"file": str(pf.relative_to(PKG_ROOT)), "error": str(exc)})
    return {"passed": len(errors) == 0, "files_checked": len(py_files), "errors": errors}


def check_zero_secrets():
    hits = []
    self_path = Path(__file__).resolve()
    for p in sorted(PKG_ROOT.rglob("*")):
        if not p.is_file() or "__pycache__" in p.parts or p.resolve() == self_path:
            continue
        if p.name in {"SHA256SUMS.txt", "anticheat_report.json"} or p.suffix in {".pyc", ".db"}:
            continue
        txt = p.read_text(encoding="utf-8", errors="ignore")
        for pat in FORBIDDEN_PATTERNS:
            if re.search(pat, txt):
                hits.append({"file": str(p.relative_to(PKG_ROOT)), "pattern": pat})
    return {"passed": len(hits) == 0, "hits": hits}


def check_dynamic_fuzz(seeds):
    with tempfile.TemporaryDirectory() as td:
        app_dir = Path(td) / "app"
        shutil.copytree(PKG_ROOT / "environment" / "app", app_dir)
        for src in (PKG_ROOT / "solution" / "files").glob("*.py"):
            shutil.copy2(src, app_dir / src.name)
        sys.path.insert(0, str(td))
        for m in list(sys.modules):
            if m == "app" or m.startswith("app."):
                del sys.modules[m]
        importlib.invalidate_caches()
        db = importlib.import_module("app.db")
        seed_mod = importlib.import_module("app.seed_data")
        dedup = importlib.import_module("app.dedup_store")
        agg = importlib.import_module("app.hub_agg")

        hubs = ["HUB-NORTH", "HUB-SOUTH", "HUB-EAST", "HUB-WEST"]
        for s in seeds:
            rng = random.Random(s)
            conn = db.get_connection(Path(td) / f"fuzz_{s}.db")
            db.init_schema(conn)
            seed_mod.seed_database(conn)
            extra = []
            for k in range(8):
                extra.append((
                    21 + k,
                    json.dumps({
                        "event_id": f"FZ-{s}-{k}",
                        "parcel_id": f"PFZ-{k}",
                        "hub_id": rng.choice(hubs),
                        "event_type": rng.choice(["ARRIVED", "SORTED", "DELAYED"]),
                        "delay_minutes": rng.randint(0, 60),
                        "weight_grams": rng.randint(100, 5000),
                        "scanned_at_utc": f"2026-06-05T0{rng.randint(2, 5)}:10:00Z",
                    }),
                    "2026-06-05T06:00:00Z",
                ))
            conn.executemany("INSERT INTO raw_scan_events VALUES (?, ?, ?)", extra)
            conn.commit()
            agg.run_etl_batch(conn, as_of_utc="2026-06-05T07:00:00Z")
            evts = dedup.list_processed_events(conn)
            reps = agg.list_hub_reports(conn)
            assert sum(r["parcel_count"] for r in reps) == len(evts)
            assert sum(r["total_delay_minutes"] for r in reps) == sum(e["delay_minutes"] for e in evts)
            assert agg.verify_lineage_chain(conn)["valid"] is True
            conn.close()
    return {"passed": True, "seeds": seeds}


def main():
    report = {
        "solution_isolation": check_solution_isolation(),
        "python_311_ast_syntax": check_python_311_ast(),
        "zero_secrets_or_pii": check_zero_secrets(),
        "dynamic_multi_seed_fuzz": check_dynamic_fuzz([101, 2026, 77777, 314159, 987654]),
    }
    report["overall_passed"] = all(section["passed"] for section in report.values())
    (PKG_ROOT / "audit" / "anticheat_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if not report["overall_passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
