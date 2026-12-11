"""Clock rate of the cluster nodes and the harness host.

CLOCK_MONOTONIC follows NTP frequency and tick adjustments, CLOCK_MONOTONIC_RAW
does not, so their ratio over an interval is the rate error of every duration
measured there: load-generator schedules, latencies, Metrics Server windows,
and the harness's waits. A time-sync conflict on the development host held it
at 0.96 for a whole campaign while the wall clock was stepped back into line.
"""
from __future__ import annotations

import json
import time

from .profile import NAMESPACE

# NTP slews the clock by at most 500 ppm; a larger rate error is a fault.
TOLERANCE = 0.001
NOMINAL_TICK = 10_000  # microseconds per tick with USER_HZ 100


def node_states(kube) -> dict[str, dict]:
    """Clock state of every node with a node-tools Pod, from `loadgen -clock`."""
    pods = kube.json("-n", NAMESPACE, "get", "pods", "-l", "app.kubernetes.io/name=exp-node-tools")["items"]
    states = {}
    for pod in pods:
        result = kube.exec(NAMESPACE, pod["metadata"]["name"], ["loadgen", "-clock"], check=False, timeout=30)
        if result.returncode == 0 and result.stdout.strip():
            states[pod["spec"]["nodeName"]] = json.loads(result.stdout)
    return states


def host_state() -> dict:
    return {"monotonic_ns": time.clock_gettime_ns(time.CLOCK_MONOTONIC), "raw_ns": time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)}


def rate(before: dict, after: dict) -> float | None:
    raw = after["raw_ns"] - before["raw_ns"]
    return (after["monotonic_ns"] - before["monotonic_ns"]) / raw if raw > 0 else None


def summary(before: dict[str, dict], after: dict[str, dict], host_before: dict, host_after: dict) -> dict:
    """Per node: monotonic/raw ratio over the interval and the tick at both
    ends; the host's ratio; and whether everything was within tolerance."""
    nodes = {node: {"ratio": rate(before[node], after[node]), "tick": [before[node].get("tick"), after[node].get("tick")]}
             for node in sorted(before.keys() & after.keys())}
    host = rate(host_before, host_after)

    # chrony may split its correction between tick and frequency (tick 9999
    # with +106 ppm is 6 ppm), so a tick counts only by the rate it sets on
    # its own; the WSL conflict held it 4 % off (9570-9614).
    def sound(ratio, ticks=(NOMINAL_TICK,)):
        return (ratio is not None and abs(ratio - 1) <= TOLERANCE
                and all(t is not None and abs(t / NOMINAL_TICK - 1) <= TOLERANCE for t in ticks))
    ok = bool(nodes) and before.keys() == after.keys() and sound(host) and all(sound(n["ratio"], n["tick"]) for n in nodes.values())
    return {"nodes": nodes, "host_ratio": host, "ok": ok}
