"""Single-owner manifest for the test-model harness.

Rule: **one scenario ID, one verdict source.** A scenario may be *evidenced* by
another scenario's run (that goes into the run's `evidence-mappings.tsv` as an
explicitly derived verdict), but exactly one script may emit a verdict row for
it, and an ID must not be both emitted and derived.

Why this file exists: duplicated coverage silently inflates the pass count, and
when two oracles disagree for the same ID the "green" row usually wins by
accident. Both bugs really happened:

  * 2026-11-29 run — RT-DEL-01A/01B: red in `run_rtdel.py` (oracle expected
    `DELIVERY|PENDING|PUBLISH_FAILED|1|2` but the script's own config advanced
    tries to 3), green in `run_rtdel01_fixture.py`. Two oracles, one ID.
  * 2026-12-12 run — CFG-01/03/19 + STO-13: `record(sid, True, ...)` hardcoded
    in `run_stage_f.py` while `run_stage_e.py` did the real check. A fabricated
    PASS cannot be distinguished from a real one by looking at the TSV.

Ownership is *derived* from the scripts (`record("ID", ...)` calls), not
hand-listed — a hand-maintained map rots the moment someone renames a script.
This module therefore only carries the two things a static scan cannot know:
retired scripts, and IDs that are legitimately covered by derived evidence
rather than by their own run.
"""
import glob
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))

# Scripts folded into another script. Must not exist anymore; listed here so a
# stale copy is reported instead of silently re-introducing duplicate rows.
RETIRED = {
    "run_obs_fixups.py": "folded into run_stage_f.py (OBS-04/11/13)",
    "run_cfg_fixups.py": "folded into run_stage_e.py (CFG-10/17)",
}

# Scenario IDs covered by a verified derived verdict (see run_evidence_map.py)
# instead of their own harness script. Emitting one of these directly would be a
# second verdict source for the same ID.
EVIDENCE_ONLY = {
    "RT-D-15", "RT-D-16", "RT-L-15", "RT-L-16",
    "LIF-03", "STO-01", "CFG-14", "RT-DEL-07",
    "API-20", "API-21", "APP-02", "APP-18", "CORE-18",
}

# IDs that are intentionally not applicable in this environment. They are still
# emitted (as status N/A) so the coverage report can account for them.
NA_BY_DESIGN = {
    "OBS-08": "no Micrometer event-flow metrics registered",
    "STO-11": "no Oracle instance in the environment",
    "STO-12": "reserved-word quoting is not part of any tested dialect",
    "SER-14": "payload column is NOT NULL by DDL; the guard is unreachable",
}

EMIT_RE = re.compile(r'record(?:_na)?\(\s*f?"([^"]+)"')
# IDs may also travel as arguments (`scenario("RT-L-01", ...)`,
# `dialect_case("STO-02", ...)`), so collect every model-shaped literal too.
ID_LITERAL_RE = re.compile(r'"([A-Z][A-Z0-9]*(?:-[A-Za-z0-9]+)+)"')

# Scripts that are not verdict emitters: they build reports / derive evidence
# and therefore mention IDs without owning them.
NON_EMITTERS = {
    "run_evidence_map.py",
    "build_report.py",
    "validate_results.py",
    "owners.py",
}


def emit_map():
    """scan harness/run_*.py -> {scenario_id: [scripts]}.

    Collects both direct `record("ID", ...)` calls and model-shaped string
    literals, because several scripts pass the ID into a helper
    (`scenario(sid, ...)`, `dialect_case(sid, ...)`, `case_mf01()`).
    Report/derivation tooling is skipped — see NON_EMITTERS.
    """
    found = {}
    for script in sorted(glob.glob(os.path.join(HERE, "*.py"))):
        base = os.path.basename(script)
        if base in NON_EMITTERS or base.startswith("_") or base.startswith("lib_"):
            continue
        with open(script, encoding="utf-8") as fh:
            text = fh.read()
        if "record(" not in text:
            continue
        ids = set(EMIT_RE.findall(text)) | set(ID_LITERAL_RE.findall(text))
        for sid in ids:
            found.setdefault(sid, []).append(base)
    return found


def canon(sid):
    """Fold harness-only ID variants onto the model scenario ID."""
    if sid in ("RT-DEL-01A", "RT-DEL-01B"):
        return "RT-DEL-01"
    if re.fullmatch(r"CFG-05[a-f]", sid):
        return "CFG-05"
    if sid == "APP-14-durable":
        return "APP-14"
    if sid == "LIF-15-default":
        return "LIF-15"
    return sid
