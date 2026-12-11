"""Reading load generator output and basic statistics (standard library only)."""
from __future__ import annotations

import bisect
import csv
import gzip
import math
from dataclasses import dataclass
from pathlib import Path


@dataclass
class Call:
    source: str
    phase: str
    sched_us: int
    start_ms: int
    latency_ms: float
    status: int
    backend: str
    zone: str
    err: str
    reused: bool
    dropped: bool
    lag_ms: float = 0.0  # start lag; files recorded before it existed read as 0

    @property
    def response_ms(self) -> float:
        """Latency from the scheduled arrival: start lag plus service latency.
        Measuring from the send alone hides time the generator was late
        (coordinated omission)."""
        return self.lag_ms + self.latency_ms

    @property
    def ok(self) -> bool:
        return not self.dropped and not self.err and self.status == 200 and bool(self.zone)


def read_calls(path: Path, source: str) -> list[Call]:
    calls = []
    with gzip.open(path, "rt", newline="") as handle:
        for row in csv.DictReader(handle):
            calls.append(Call(source=source, phase=row["phase"], sched_us=int(row["sched_us"]), start_ms=int(row["start_unix_ms"]),
                              latency_ms=int(row["latency_us"]) / 1000, status=int(row["status"]), backend=row["backend"],
                              zone=row["zone"], err=row["err"], reused=row["reused"] == "true", dropped=row["dropped"] == "true",
                              lag_ms=int(row.get("lag_us") or 0) / 1000))
    return calls


def backend_samples(counters: list[dict], offset: float, pods: str, start: float, end: float) -> dict[str, list[tuple[float, float]]]:
    """Per backend Pod whose "<namespace>/<pod>" starts with pods: its distinct
    (cluster ms, cumulative CPU seconds) samples inside [start, end]. A sample
    is timed by cAdvisor's own timestamp (node clock, synchronised like the
    callers'), which can be 10-15 s older than the reading."""
    samples: dict[str, set] = {}
    for o in counters:
        for node in o.get("cadvisor", {}).values():
            for key, pod in node.items():
                backend = pod["containers"].get("backend", {})
                if key.startswith(pods) and "cpu_seconds" in backend:
                    t = backend.get("cpu_ms", o["local_ms"] + offset)
                    if start <= t <= end:
                        samples.setdefault(key, set()).add((t, backend["cpu_seconds"]))
    return {key: sorted(values) for key, values in samples.items()}


def backend_cost(counters: list[dict], offset: float, calls: list[Call], zone: str, pods: str, start: float, end: float) -> dict | None:
    """CPU time per call of a zone's backend over [start, end] (cluster ms):
    the backend containers' cAdvisor CPU seconds between each Pod's first and
    last sample, per successful call that Pod answered (calls name their
    backend Pod) in that span, and their mean cores. The work per call is fixed, so the cost follows the
    host's speed. A saturated backend also spends CPU on calls
    that then time out, so the cost is only meaningful below saturation.
    None without two samples or answered calls."""
    # Per Pod, so a Pod replaced during the interval adds only its own CPU
    # time and calls.
    spans = {key.split("/", 1)[1]: (v[0], v[-1]) for key, v in backend_samples(counters, offset, pods, start, end).items()
             if v[-1][0] > v[0][0] and v[-1][1] >= v[0][1]}
    if not spans:
        return None
    t0, t1 = min(a[0] for a, _ in spans.values()), max(b[0] for _, b in spans.values())
    cpu = sum(b[1] - a[1] for a, b in spans.values())
    answered = sum(c.ok and c.backend in spans and spans[c.backend][0][0] <= c.start_ms <= spans[c.backend][1][0] for c in calls)
    if not answered:
        return None
    return {"ms_per_call": cpu * 1000 / answered, "cores": cpu * 1000 / (t1 - t0)}


def backend_intervals(counters: list[dict], offset: float, calls: list[Call], zone: str, pods: str, start: float, end: float) -> list[dict]:
    """The zone's backend between consecutive cAdvisor samples of each Pod:
    start and end (cluster ms), mean cores, CPU ms per call that Pod answered,
    and the calls of any source that failed in the interval. A failed call has no destination, so
    a clean interval is one without failures anywhere: then no backend spent
    CPU on calls that timed out."""
    answered_by: dict[str, list[int]] = {}
    for c in calls:
        if c.ok and c.zone == zone:
            answered_by.setdefault(c.backend, []).append(c.start_ms)
    failed = sorted(c.start_ms for c in calls if not c.ok)
    intervals = []
    for key, samples in backend_samples(counters, offset, pods, start, end).items():
        ok = sorted(answered_by.get(key.split("/", 1)[1], []))
        for (t0, cpu0), (t1, cpu1) in zip(samples, samples[1:]):
            answered = bisect.bisect_right(ok, t1) - bisect.bisect_left(ok, t0)
            if t1 > t0 and cpu1 >= cpu0 and answered:
                intervals.append({"start_ms": t0, "end_ms": t1, "cores": (cpu1 - cpu0) * 1000 / (t1 - t0),
                                  "ms_per_call": (cpu1 - cpu0) * 1000 / answered,
                                  "failed": bisect.bisect_right(failed, t1) - bisect.bisect_left(failed, t0)})
    return sorted(intervals, key=lambda i: i["start_ms"])


def percentile(values: list[float], q: float) -> float | None:
    """Nearest-rank percentile of raw samples; None for no samples."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[rank - 1]


def mean(values) -> float | None:
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else None


def linear_fit(xs: list[float], ys: list[float]) -> tuple[float, float]:
    """Least-squares slope and intercept."""
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx if sxx else 0.0
    return slope, my - slope * mx
