"""Check that each configuration routes as its mechanism predicts, from an
analysed check suite (suites/check.json). The expectations are coarse on
purpose: they catch a broken setup (hints ignored, sidecars missing, a wrong
Service), not performance differences. Exits 1 if any expectation fails.

    python3 experiments/analysis/analyze.py experiments/results/k3d/check
    python3 experiments/analysis/check.py experiments/results/k3d/check
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

# Cross-zone share of successful calls as (phase, source zones, minimum,
# maximum). "before" is balanced load; in "uneven" the busy zone is at 120 %.
LOCAL = ("before", "all", None, 0.05)
EXPECTED = {
    # Spreads over every zone: about two thirds cross zones.
    "default": [("before", "all", 0.40, None), ("uneven", "busy", 0.40, None)],
    # Stay local while a local endpoint exists, even when it is overloaded.
    "prefer-zone": [LOCAL, ("uneven", "busy", None, 0.05)],
    # Auto's hints follow allocatable CPU, which load does not change.
    "auto": [LOCAL, ("uneven", "busy", None, 0.05)],
    "strict-local": [LOCAL, ("uneven", "busy", None, 0.01)],
    # Local when balanced; send part of the busy zone's traffic away under overload.
    "adaptive": [LOCAL, ("uneven", "busy", 0.10, None)],
    "istio": [LOCAL, ("uneven", "busy", 0.10, None)],
    "istio-adaptive": [LOCAL, ("uneven", "busy", 0.10, None)],
}


def main():
    suite_dir = Path(sys.argv[1])
    runs = [json.loads(p.read_text()) for p in sorted(suite_dir.glob("*/metrics.json"))]
    if not runs:
        sys.exit(f"no analysed runs in {suite_dir}; run analyze.py first")
    failed = 0
    for run in runs:
        configuration, busy, phases = run["configuration"], run["roles"]["busy"], run["phases"]
        success = phases["before"]["all"]["success"]
        results = [("balanced success >= 99%", success, success is not None and success >= 0.99),
                   # A run on a host off its calibrated speed did not get its nominal load.
                   ("host speed within tolerance", None, run.get("speed_ok") is not False)]
        if configuration not in EXPECTED:
            results.append(("no expectation defined", None, False))
        for phase, scope, low, high in EXPECTED.get(configuration, []):
            summary = phases[phase]["all"] if scope == "all" else phases[phase]["zones"][busy]
            value = summary["cross_zone"]
            bound = f">= {low:.0%}" if low is not None else f"<= {high:.0%}"
            ok = value is not None and (low is None or value >= low) and (high is None or value <= high)
            results.append((f"{phase}: {scope}-zone cross-zone {bound}", value, ok))
        for label, value, ok in results:
            failed += not ok
            shown = "n/a" if value is None else f"{value:.1%}"
            print(f"{'PASS' if ok else 'FAIL'}  {configuration:<13} {label:<36} {shown}")
    print(f"{len(runs)} runs, {failed} failed expectations")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
