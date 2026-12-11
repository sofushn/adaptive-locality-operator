"""Check that the factor part's manipulations take effect, from the runs
of suites/manipulation-check.json: the Metrics Server period is the one set,
connections live as long as their mode says, and Envoy's ejections are
recorded and stay within the limit. Like check.py it catches a broken setup,
not performance differences. Exits 1 if any expectation fails.

    python3 experiments/analysis/manipulation_check.py experiments/results/ruc/campaign/check/manipulation
"""
from __future__ import annotations

import csv
import gzip
import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tb.profile import CONFIGURATIONS, METRIC_RESOLUTION_S  # noqa: E402


def connection_lifetimes(calls) -> list[float]:
    """Seconds from a connection's first call to the end of its last, from
    (start ms, end ms, local port, reused) per call: a call that did not
    reuse a connection opened the one its port identifies."""
    open_, lifetimes = {}, []
    for start, end, port, reused in sorted(calls):
        if not port:
            continue
        if not reused and port in open_:
            first, last = open_.pop(port)
            lifetimes.append((last - first) / 1000)
        first, last = open_.get(port, (start, end))
        open_[port] = (first, max(last, end))
    return lifetimes + [(last - first) / 1000 for first, last in open_.values()]


def jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def check(run_dir: Path) -> list[tuple[str, str, bool]]:
    meta = json.loads((run_dir / "run.json").read_text())
    configuration, results = CONFIGURATIONS[meta["configuration"]], []
    period = configuration.get("metric_resolution_s", METRIC_RESOLUTION_S)
    windows = [n["window_s"] for o in jsonl(run_dir / "observations.jsonl") for n in o.get("node_cpu", {}).values()]
    # The kubelet refreshes a node's CPU counter every 10 s, so at a 15 s period
    # the windows alternate between 10 and 20 s: the mean follows the period.
    mean = statistics.fmean(windows) if windows else None
    results.append((f"CPU sample window about {period} s (mean)", "n/a" if mean is None else f"{mean:.1f} s",
                    mean is not None and abs(mean - period) <= 0.35 * period and meta["metric_resolution_s"] == period))
    lifetimes, rows, unnamed = [], 0, 0
    for path in sorted(run_dir.glob("calls-*.csv.gz")):
        with gzip.open(path, "rt", newline="") as handle:
            calls = [r for r in csv.DictReader(handle) if r["phase"] == "before" and r["dropped"] != "true"]
        rows, unnamed = rows + len(calls), unnamed + sum(r["local_port"] == "0" for r in calls)
        lifetimes += connection_lifetimes((int(r["start_unix_ms"]), int(r["start_unix_ms"]) + int(r["latency_us"]) // 1000,
                                           int(r["local_port"]), r["reused"] == "true") for r in calls)
    lifetimes.sort()
    results.append(("calls name their connection", f"{rows - unnamed}/{rows} calls, {len(lifetimes)} connections",
                    rows > len(lifetimes) > 0 and unnamed <= 0.01 * rows))
    age = meta["connection"].get("max_connection_age_ms", 0) / 1000
    if age and not configuration.get("mesh"):
        # The backend closes a connection with its first response after the
        # age, so the median is the age, and a connection that waited idle in
        # the pool lives longer. A mesh caller's connection ends at its sidecar.
        median, p95 = (statistics.median(lifetimes), lifetimes[int(0.95 * (len(lifetimes) - 1))]) if lifetimes else (None, None)
        results.append((f"connections live about {age:g} s (median, p95)", "n/a" if median is None else f"{median:.2f} s, {p95:.2f} s",
                        median is not None and abs(median - age) <= 0.2 * age and p95 <= 2 * age))
    if configuration.get("mesh") and not configuration.get("xds"):
        limit = configuration.get("max_ejection_percent", 100)
        records = [s for o in jsonl(run_dir / "envoy.jsonl") for s in o["sidecars"].values()]
        seen = [s["hosts"] for s in records if len(s.get("hosts", {})) == len(meta["roles"]) and all("health_flags" in h for h in s["hosts"].values())]
        ejected = [sum("failed_outlier_check" in h["health_flags"] for h in hosts.values()) for hosts in seen]
        results.append(("Envoy's view of every endpoint recorded", f"{len(seen)}/{len(records)} polls", bool(records) and len(seen) >= 0.9 * len(records)))
        results.append((f"ejections seen and within {limit} %", f"at most {max(ejected, default=0)} at once",
                        any(ejected) and all(100 * n / len(meta["roles"]) <= limit for n in ejected)))
    return results


def main():
    suite_dir = Path(sys.argv[1])
    runs = sorted(p.parent for p in suite_dir.glob("*/done.json"))
    expected = 3
    failed = int(len(runs) != expected)
    for run_dir in runs:
        for label, value, ok in check(run_dir):
            failed += not ok
            print(f"{'PASS' if ok else 'FAIL'}  {run_dir.name:<34} {label:<42} {value}")
    print(f"{len(runs)} of {expected} runs, {failed} failed expectations")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
