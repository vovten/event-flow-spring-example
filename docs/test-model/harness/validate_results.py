"""Validate a test-model run: duplicates, coverage, and FAIL provenance.

Three rules, all of which were violated for real in earlier runs:

1. **No duplicate verdicts.** One scenario ID -> exactly one verdict source.
   Two script families emitting the same ID (RT-DEL-01 in `run_rtdel.py` +
   `run_rtdel01_fixture.py`) or two rows in one file both collapse the pass
   count and hide disagreements.
2. **No fabricated PASS.** A verdict row must come from a script that actually
   asserts something. Hand-copied `record(sid, True, "...")` rows and derived
   verdicts belong in `results/evidence-mappings.tsv`, produced by
   `run_evidence_map.py` from a *verified* source verdict.
3. **No unexplained FAIL.** A FAIL is only legitimate as a real defect. Every
   FAIL must be listed in `results/FAIL-TRIAGE.tsv`:

       ID <TAB> DEFECT|HARNESS|SCENARIO <TAB> reference <TAB> note

   `DEFECT` means a product defect (goes into the report as a failure).
   `HARNESS` / `SCENARIO` mean the *verdict is wrong* — the harness or the
   scenario must be fixed and the case re-run. Those do not count as failures
   and block the run until resolved.

Supporting runs are not verdicts. A script that re-runs a scenario under a
*different* configuration to corroborate it (e.g. `run_rtd10_idemoff.py` repeats
RT-D-10 with idempotency off) must write `<name>.support.tsv`, not `<name>.tsv`.
Those rows are excluded from the verdict counts, coverage and pass tally; they
are only checked for *agreement* with the owning verdict, because a supporting
run that contradicts the verdict is a flakiness signal worth seeing.

Usage:
    python3 validate_results.py --run <run-dir> [--static-only]
Exit code 0 = clean, 1 = violations.
"""
import argparse
import glob
import os
import re
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import owners  # noqa: E402

SCEN_DIR = os.path.join(os.path.dirname(HERE), "scenarios")
ID_RE = re.compile(r"^[A-Z][A-Z0-9]*(-[A-Za-z0-9]+)+$")
VALID_STATUS = {"PASS", "FAIL", "N/A", "BLOCKED"}


def model_ids():
    ids = set()
    for f in glob.glob(os.path.join(SCEN_DIR, "*.md")):
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                if not line.startswith("|"):
                    continue
                cells = [c.strip() for c in line.strip().strip("|").split("|")]
                if cells and ID_RE.fullmatch(cells[0]):
                    ids.add(cells[0])
    return ids


def expand(sid):
    """Combined IDs like `API-06/KAF-05` yield both members."""
    return [p.strip() for p in sid.split("/") if p.strip()]


def check_static():
    """Static: one emitting script per ID; retired scripts really gone."""
    problems = []
    emitted = {}
    for sid, scripts in owners.emit_map().items():
        for part in expand(sid):
            emitted.setdefault(part, set()).update(scripts)
    for sid, scripts in sorted(emitted.items()):
        if len(scripts) > 1:
            problems.append(f"{sid} is emitted by {sorted(scripts)} — pick one owner")
    for base, why in owners.RETIRED.items():
        if os.path.exists(os.path.join(HERE, base)):
            problems.append(f"{base} still exists but is retired: {why}")
    return problems, emitted


def load_rows(path):
    """Parse a results TSV; returns [(sid, status, detail)] and noise count."""
    rows, noise = [], 0
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            raw = raw.rstrip("\n")
            if not raw.strip() or raw.startswith("#"):
                continue
            parts = raw.split("\t")
            if len(parts) < 2:
                noise += 1
                print(f"    ! malformed row in {os.path.basename(path)}: {raw[:70]}")
                continue
            sid, status = parts[0].strip(), parts[1].strip()
            detail = parts[2] if len(parts) > 2 else ""
            rows.append((sid, status, detail))
    return rows, noise


def load_triage(run_dir):
    path = os.path.join(run_dir, "results", "FAIL-TRIAGE.tsv")
    triage = {}
    if not os.path.exists(path):
        return triage
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            if not raw.strip() or raw.startswith("#"):
                continue
            parts = raw.rstrip("\n").split("\t")
            if len(parts) >= 3:
                triage[owners.canon(parts[0].strip())] = (
                    parts[1].strip().upper(), parts[2].strip(),
                    parts[3].strip() if len(parts) > 3 else "")
    return triage


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True, help="run directory (contains results/)")
    ap.add_argument("--static-only", action="store_true")
    ap.add_argument("--strict-dupes", action="store_true",
                    help="also fail on duplicate rows inside one file")
    args = ap.parse_args()
    run_dir = args.run.rstrip("/")

    print("== static: one emitting script per scenario ID ==")
    static, emitted = check_static()
    for p in static:
        print(f"  FAIL {p}")
    if not static:
        print(f"  OK   {len(emitted)} IDs, each with a single owner")

    derived_only = sorted(set(emitted) & owners.EVIDENCE_ONLY)
    for sid in derived_only:
        print(f"  NOTE {sid} is both emitted and declared evidence-only "
              f"({sorted(emitted[sid])}) — pick one")
    if derived_only:
        static.append(f"{len(derived_only)} IDs emitted although declared evidence-only")

    if args.static_only:
        return 1 if static else 0

    known = model_ids()
    triage = load_triage(run_dir)
    results_dir = os.path.join(run_dir, "results")
    files = sorted(f for f in glob.glob(os.path.join(results_dir, "*.tsv"))
                   if not os.path.basename(f).startswith("FAIL-TRIAGE"))
    verdict_files = [f for f in files if not f.endswith(".support.tsv")]
    support_files = [f for f in files if f.endswith(".support.tsv")]
    print(f"\n== results: {len(verdict_files)} files, model declares {len(known)} "
          f"scenario IDs ==" + (f" (+{len(support_files)} supporting)"
                                if support_files else ""))

    seen = defaultdict(list)
    unknown = []
    bad_status = []
    for f in files:
        base = os.path.basename(f)
        rows, _ = load_rows(f)
        is_support = base.endswith(".support.tsv")
        for sid, status, detail in rows:
            if status not in VALID_STATUS:
                bad_status.append((sid, status, base))
            for part in expand(sid):
                canon = owners.canon(part)
                if not is_support:
                    seen[canon].append((status, detail, base, part))
                if canon not in known:
                    unknown.append((part, base))

    # Supporting runs must not contradict the owning verdict.
    for f in support_files:
        base = os.path.basename(f)
        for sid, status, _ in load_rows(f)[0]:
            for part in expand(sid):
                canon = owners.canon(part)
                owner_rows = seen.get(canon)
                if not owner_rows:
                    print(f"  NOTE: {canon} only has a supporting row ({base}) — "
                          f"a support file cannot be the sole verdict")
                elif owner_rows[0][0] != status:
                    print(f"  DISAGREE: {canon} verdict={owner_rows[0][0]} "
                          f"({owner_rows[0][2]}) but support={status} ({base})")

    dups = {}
    for sid, rows in seen.items():
        distinct = {(st, fl) for st, _, fl, _ in rows}
        if len(distinct) > 1:
            dups[sid] = rows
    for sid, rows in sorted(dups.items()):
        statuses = {st for st, _, _, _ in rows}
        kind = "CONFLICT" if len(statuses) > 1 else "DUPLICATE"
        detail = "; ".join(f"{st}@{fl}" for st, _, fl, _ in rows)
        print(f"  {kind}: {sid} -> {detail}")

    for part, base in unknown:
        print(f"  UNKNOWN ID: {part} (in {base}) — not declared in scenarios/*.md")
    for sid, status, base in bad_status:
        print(f"  BAD STATUS: {sid} -> '{status}' in {base} "
              f"(allowed: {sorted(VALID_STATUS)})")

    fails = {sid: rows for sid, rows in seen.items()
             if any(st == "FAIL" for st, _, _, _ in rows)}
    print(f"\n== failures: {len(fails)} ==")
    unresolved = []
    for sid in sorted(fails):
        rows = fails[sid]
        files_txt = ", ".join(sorted({fl for _, _, fl, _ in rows}))
        entry = triage.get(sid)
        if not entry:
            print(f"  UNTRIAGED : {sid} ({files_txt}) — add a row to results/FAIL-TRIAGE.tsv")
            unresolved.append(sid)
            continue
        kind, ref, note = entry
        if kind == "DEFECT":
            print(f"  DEFECT    : {sid} -> {ref} ({note})")
        elif kind in ("HARNESS", "SCENARIO"):
            print(f"  FALSE-FAIL: {sid} -> {kind} {ref} ({note}); "
                  f"fix the {kind.lower()} and re-run, do not report the FAIL")
            unresolved.append(sid)
        else:
            print(f"  BAD KIND  : {sid} -> '{kind}' (DEFECT|HARNESS|SCENARIO)")
            unresolved.append(sid)

    counts = defaultdict(int)
    for sid, rows in seen.items():
        counts[rows[0][0]] += 1
    missing = sorted(known - set(seen))
    print(f"\n== coverage: {len(set(seen) & known)}/{len(known)} model IDs ==")
    print("  " + "  ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    if missing:
        print(f"  uncovered ({len(missing)}): {' '.join(missing)}")

    ok = not static and not dups and not unknown and not bad_status and not unresolved
    if args.strict_dupes:
        same_file = [s for s, rows in seen.items() if len(rows) != len({(r[0], r[2]) for r in rows})]
        if same_file:
            print(f"  same-file repeats: {' '.join(sorted(same_file))}")
            ok = False
    print("\nRESULT:", "clean" if ok else "VIOLATIONS")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
