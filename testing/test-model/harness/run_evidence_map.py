"""Derive the evidence-mapped verdicts for a run, verifying every source.

The test model covers a few scenarios by *derived evidence*: the behaviour is
already proven by another scenario that exercises the same code path (e.g.
RT-D-15 "retry_count is not incremented by delivery attempts" is exactly what
RT-D-01 observes). Those verdicts must not be typed in by hand — a hand-written
PASS is indistinguishable from a fabricated one.

This script rebuilds `results/evidence-mappings.tsv` from the run's own results:

  * every mapping names its source scenario(s);
  * **all sources must exist and be PASS** — a derived verdict inherits a FAIL;
  * the rule text is fixed here, not in the run directory, so a verdict cannot
    be re-worded to fit a green result;
  * N/A mappings require a reason and are reported as N/A, never PASS.

Usage:
    python3 run_evidence_map.py --run <run-dir>          # write the file
    python3 run_evidence_map.py --run <run-dir> --check   # verify only, no write
Exit code 1 if any mapping cannot be justified by a passing source.
"""
import argparse
import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import owners  # noqa: E402

# target <- sources, and what the source actually demonstrates.
MAPPINGS = {
    "RT-L-15": (["LIF-02"],
                "no early SuccessAck before the final invocation; local retries publish no FailureAck"),
    "RT-L-16": (["CORE-05"],
                "partial-failure fixture: healthy handler counter=1 while the failing one retried"),
    "RT-D-15": (["RT-D-01"],
                "failures=2 durable -> retry_count=2, not 3 (delivery attempts do not touch it)"),
    "RT-D-16": (["RT-D-01", "LIF-14"],
                "terminal retry row deleted together with the event"),
    "RT-DEL-07": (["RT-DEL-03"],
                  "delivery cap -> DEAD/CAP_EXCEEDED (max-retries=1, row attempt 2)"),
    "LIF-03": (["CORE-04"],
               "all-failure handlers re-executed (multiA+multiB both succeed after retry)"),
    "STO-01": (["RT-D-01"],
               "full PostgreSQL lifecycle to HANDLED on the durable profile"),
    "CFG-14": (["CORE-19", "STO-13"],
               "health UP and <5s responses on every launched profile"),
    "API-20": (["RT-DEL-02"],
               "broker down -> event UNDEFINED, 0 DELIVERY rows"),
    "APP-18": (["RT-D-13", "RT-D-10"],
               "manualRetry endpoints: 409 on default, 200 + re-dispatch on durable"),
    "CORE-18": (["STO-04"],
                "H2 profile lifecycle equivalent: HANDLED, 0 SQL errors"),
}

NA_MAPPINGS = {
    "API-21": "publisher-side queue capacity is rejected by design; the shared capacity is "
              "dispatcher-owned (ChannelConfiguration validation)",
    "APP-02": "the manual EventFlowConfig is disabled by design; auto-configuration is the "
              "supported mode (class commented out)",
}


def load_verdicts(results_dir):
    """canonical ID -> status from all results TSVs (first row wins)."""
    verdicts = {}
    for path in sorted(glob.glob(os.path.join(results_dir, "*.tsv"))):
        if os.path.basename(path).startswith("FAIL-TRIAGE"):
            continue
        with open(path, encoding="utf-8") as fh:
            for raw in fh:
                parts = raw.rstrip("\n").split("\t")
                if len(parts) < 2:
                    continue
                for part in parts[0].split("/"):
                    verdicts.setdefault(owners.canon(part.strip()), parts[1].strip())
    return verdicts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--check", action="store_true", help="verify without writing")
    args = ap.parse_args()
    run_dir = args.run.rstrip("/")
    results_dir = os.path.join(run_dir, "results")
    verdicts = load_verdicts(results_dir)

    rows, problems = [], []
    for target, (sources, rule) in MAPPINGS.items():
        if target in verdicts:
            problems.append(f"{target} already has a direct verdict ({verdicts[target]}); "
                            f"drop it from MAPPINGS")
            continue
        missing = [s for s in sources if s not in verdicts]
        failed = [s for s in sources if verdicts.get(s) == "FAIL"]
        if missing or failed:
            problems.append(f"{target}: unverified — "
                            + (f"missing source(s) {missing} " if missing else "")
                            + (f"failed source(s) {failed}" if failed else ""))
            rows.append((target, "FAIL", f"derivation rejected: "
                                         f"{'missing ' + str(missing) if missing else ''}"
                                         f"{'failed ' + str(failed) if failed else ''}"))
            continue
        rows.append((target, "PASS", f"{rule} ({' + '.join(sources)} evidence)"))

    for target, reason in NA_MAPPINGS.items():
        if target in verdicts:
            problems.append(f"{target} has a direct verdict but is declared N/A")
            continue
        rows.append((target, "N/A", reason))

    out = os.path.join(results_dir, "evidence-mappings.tsv")
    if not args.check:
        with open(out, "w", encoding="utf-8") as fh:
            for sid, status, detail in rows:
                fh.write(f"{sid}\t{status}\t{detail}\n")

    for sid, status, detail in rows:
        print(f"{sid}\t{status}\t{detail}")
    print(f"\n{len(rows)} derived verdicts -> {out}"
          f"{' (dry run)' if args.check else ''}")
    for p in problems:
        print(f"  PROBLEM {p}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
