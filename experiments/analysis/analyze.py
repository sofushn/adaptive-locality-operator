#!/usr/bin/env python3
"""Analyse an experiment suite.

    python3 experiments/analysis/analyze.py experiments/results/<profile>/<suite>

Writes <run>/metrics.json for every completed run and, for the suite,
summary.json, summary.csv, and tables.md. Standard library only.
Definitions follow the suite objectives:

- success: calls that returned 200 from a known backend / all scheduled calls
  (dropped, timed-out, and failed calls stay in the denominator);
- latency: mean and nearest-rank percentiles over successful calls (ms),
  from each call's scheduled arrival (start lag + service latency), so a late
  generator cannot hide queueing; service_p95_ms is measured from the send;
- SLO: every active source zone has success >= target and p95 <= limit;
- cross-zone: successful calls answered in another zone / successful calls;
- cross-zone bytes: IPv4 bytes between caller and backend zones, counted in
  each backend Pod's network namespace (both directions), over the change
  between each Pod's first and last counter reading inside the phase; bytes
  from the node or outside the zones' pod CIDRs are reported as unclassified;
- zone matrix: per source role (busy, other1, ...), the share of scheduled
  calls answered by each destination role, plus the failed share (failed and
  dropped calls have no destination); roles, not zone names, because the busy
  zone rotates between repetitions;
- endpoint imbalance: coefficient of variation of successful calls per backend
  that answered at least one call;
- offered: scheduled calls per second, including dropped ones;
- workload CPU: mean cores of each zone's backend and caller (load generator)
  containers, sampled like node CPU; caller throttling: throttled / total CFS
  periods of the caller over the phase (cAdvisor);
- host speed: the calibration's backend CPU per call (times a capacity
  event's work factor) / the backend's CPU per answered call, per interval
  between cAdvisor samples in which no call failed and the zone was 25-85 %
  busy, as the median per phase; above 1 the host ran faster than when
  calibrated, so the zone was offered less than its nominal load. A run whose
  host speed left ±10 % in any phase, warmup included, is flagged; a run
  without a measurement is unmeasured, not steady;
- EndpointSlice updates: changes to the Service's slices (new resource
  version) per phase, split into hint-only changes and all others;
- overhead: mean CPU and memory per component; control traffic is the Pod
  network bytes per second of the operator, probes, and istiod over the run;
  reconciliation duration is the operator's mean over the run (all
  controllers, from controller-runtime's histogram sum and count);
- windows: fixed windows by scheduled start, relative to the run start.
"""
from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tb.profile import CONFIGURATIONS, MESH_NAMESPACE, NAMESPACE, SYSTEM_NAMESPACE  # noqa: E402
from tb.stats import backend_cost, backend_intervals, mean, percentile, read_calls  # noqa: E402
from tb.topology import slug  # noqa: E402


# Supplementary criteria (HYPOTHESES.md, "Verdict rule") also judge a
# phase without its first seconds, the earliest the native signal path can
# react to a load step: Metrics Server resolution (15 s in the k3s-bundled
# Metrics Server; the upstream default is 60 s, which needs 90 s) plus its
# longest sample window (20 s) plus two reconciliation periods (5 s each: one
# to decide, one for the hints to reach kube-proxy and new connections).
REACTION_ALLOWANCE_S = 15 + 20 + 2 * 5

# Host speed is estimated per interval between cAdvisor
# samples, only while no call failed (a saturated backend burns CPU on calls
# that then time out) and the zone's backend is busy enough for its CPU time
# to dominate; outside SPEED_TOLERANCE a run is flagged.
SPEED_UTILISATION = (0.25, 0.85)
SPEED_TOLERANCE = 0.10


def summarize(calls, seconds: float, limit_ms: float) -> dict:
    n = len(calls)
    ok = [c for c in calls if c.ok]
    latencies = [c.response_ms for c in ok]
    timely = sum(c.response_ms <= limit_ms for c in ok)
    issued = [c for c in calls if not c.dropped]
    errors = Counter(c.err or ("dropped" if c.dropped else "status") for c in calls if not c.ok)
    endpoints = Counter(c.backend for c in ok)
    return {
        "scheduled": n, "ok": len(ok), "errors": dict(errors),
        "success": len(ok) / n if n else None,
        "mean_ms": mean(latencies), "p50_ms": percentile(latencies, 50), "p95_ms": percentile(latencies, 95), "p99_ms": percentile(latencies, 99),
        "service_p95_ms": percentile([c.latency_ms for c in ok], 95),
        "timeout_rate": errors["timeout"] / n if n else None,
        "timely_success": timely / n if n else None,
        "goodput_rps": timely / seconds if seconds else None,
        "offered_rps": n / seconds if seconds else None,
        "throughput_rps": len(ok) / seconds if seconds else None,
        "cross_zone": sum(c.zone != c.source for c in ok) / len(ok) if ok else None,
        "reused": sum(c.reused for c in issued) / len(issued) if issued else None,
        "destinations": dict(Counter(c.zone for c in ok)),
        "endpoints": dict(endpoints),
        "endpoint_cv": statistics.pstdev(endpoints.values()) / statistics.mean(endpoints.values()) if len(endpoints) > 1 else None,
    }


def passes(summary: dict, objectives: dict) -> bool:
    return (summary["scheduled"] > 0 and summary["success"] is not None and summary["success"] >= objectives["success"]
            and summary["p95_ms"] is not None and summary["p95_ms"] <= objectives["latency_limit_ms"])


def decision_series(observations: list[dict], offset: float, zone: str) -> list[tuple[float, str]]:
    """(cluster ms, "State:destination") whenever the zone's decision changes."""
    series, last = [], None
    for o in observations:
        policy = o.get("policy")
        if not policy:
            continue
        for z in policy["zones"]:
            if z["name"] == zone:
                value = f"{z['state']}:{z.get('destinationZone') or z.get('fallbackRegion') or '-'}"
                if value != last:
                    series.append((o["local_ms"] + offset, value))
                    last = value
    return series


def eligible_series(observations: list[dict], offset: float, zone: str) -> list[tuple[float, str]]:
    """(cluster ms, eligible destination zones) from EndpointSlice hints; "*" = no hints (cluster-wide)."""
    series, last = [], None
    for o in observations:
        endpoints = o.get("endpoints")
        if endpoints is None:
            continue
        ready = [e for e in endpoints if e["ready"]]
        if ready and all(e["hints"] for e in ready):
            value = ",".join(sorted({e["zone"] for e in ready if zone in e["hints"]})) or "none"
        else:
            value = "*"
        if value != last:
            series.append((o["local_ms"] + offset, value))
            last = value
    return series


def ejection_series(records: list[dict], offset: float, zone: str) -> list[tuple[float, list[str]]]:
    """(cluster ms, zones whose endpoint is ejected) whenever the set changes,
    as the sidecar of the zone's caller sees it."""
    series, last = [], None
    for o in records:
        hosts = o["sidecars"].get(zone, {}).get("hosts")
        if hosts is None:
            continue  # a failed poll
        ejected = sorted(str(h.get("zone")) for h in hosts.values() if "failed_outlier_check" in str(h.get("health_flags", "")))
        if ejected != last:
            series.append((o["local_ms"] + offset, ejected))
            last = ejected
    return series


def value_at(series: list[tuple[float, str]], at: float) -> str | None:
    current = None
    for t, value in series:
        if t > at:
            break
        current = value
    return current


def seconds_until_not_ready(observations: list[dict], offset: float, zone: str, since_ms: float) -> float | None:
    """After a zone's nodes stop or its backend crashes: seconds until none of
    its endpoints is ready, i.e. how long native routing keeps sending traffic
    to the failed zone."""
    for o in observations:
        t = o["local_ms"] + offset
        if t >= since_ms and o.get("endpoints") is not None and not any(e["ready"] for e in o["endpoints"] if e["zone"] == zone):
            return (t - since_ms) / 1000
    return None


def read_jsonl(path: Path) -> list[dict]:
    """Records of a JSON-lines file; empty for runs recorded before it existed."""
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()] if path.exists() else []


def slice_updates(events: list[dict], offset: float) -> list[tuple[float, bool]]:
    """(cluster ms, hint_only) per EndpointSlice change. A slice's first event
    and a re-listed unchanged version after a watch restart are not changes;
    hint_only: only endpoint hints differ from the slice's previous version."""
    last, changes = {}, []
    for e in events:
        if e.get("restart") or not e.get("name"):
            continue
        previous, last[e["name"]] = last.get(e["name"]), e
        if previous is None or previous.get("resourceVersion") == e.get("resourceVersion"):
            continue
        def without_hints(endpoints):
            return [{k: v for k, v in x.items() if k != "hints"} for x in endpoints]
        hint_only = (e["type"] == "MODIFIED" and previous["endpoints"] != e["endpoints"]
                     and without_hints(previous["endpoints"]) == without_hints(e["endpoints"]))
        changes.append((e["local_ms"] + offset, hint_only))
    return changes


def throttled_share(counters: list[dict], offset: float, pod: str, container: str, start: float, end: float) -> float | None:
    """Throttled / total CFS periods of one container between its first and
    last cAdvisor reading inside [start, end] (cluster ms); None without a CPU
    limit or readings."""
    inside = [c for o in counters if start <= o["local_ms"] + offset <= end for node in o.get("cadvisor", {}).values()
              if (c := node.get(pod, {}).get("containers", {}).get(container))]
    if len(inside) < 2:
        return None
    periods = inside[-1]["periods"] - inside[0]["periods"]
    throttled = inside[-1]["throttled_periods"] - inside[0]["throttled_periods"]
    return throttled / periods if periods > 0 and throttled >= 0 else None


def byte_matrix(counters: list[dict], offset: float, start: float, end: float) -> dict | None:
    """{caller zone: {backend zone: {request, response}}} bytes from each
    backend Pod's counter change between its first and last reading inside
    [start, end] (cluster ms), the unclassified bytes, and the cross-zone
    byte ratio overall and per caller zone; None without readings."""
    first, last = {}, {}
    for o in counters:
        if start <= o["local_ms"] + offset <= end:
            for pod, entry in (o.get("bytes") or {}).items():
                if "counters" in entry:
                    first.setdefault((pod, entry["uid"]), entry)
                    last[(pod, entry["uid"])] = entry
    if not first:
        return None
    matrix, unclassified = defaultdict(lambda: defaultdict(lambda: {"request": 0, "response": 0})), 0
    for key, a in first.items():
        for name, (_, value) in last[key]["counters"].items():
            direction, _, peer = name.partition(":")
            delta = value - a["counters"].get(name, [0, 0])[1]
            if peer in ("node", "other"):
                unclassified += delta
            else:
                matrix[peer][last[key]["zone"]]["request" if direction == "in" else "response"] += delta

    def ratio(callers) -> float | None:
        total = sum(sum(v.values()) for c in callers for v in matrix[c].values())
        cross = sum(sum(v.values()) for c in callers for backend, v in matrix[c].items() if backend != c)
        return cross / total if total else None
    return {"matrix": {c: {b: dict(v) for b, v in sorted(matrix[c].items())} for c in sorted(matrix)}, "unclassified": unclassified,
            "cross_zone": ratio(list(matrix)), "cross_zone_by_caller": {c: ratio([c]) for c in sorted(matrix)}}


def network_rate(counters: list[dict], prefix: str) -> float | None:
    """Pod network bytes per second (received + sent) of the Pods whose
    "<namespace>/<pod>" starts with prefix, summed over Pods, over the run."""
    first, last = {}, {}
    for o in counters:
        for node in o.get("cadvisor", {}).values():
            for key, pod in node.items():
                if key.startswith(prefix) and "network" in pod:
                    sample = (o["local_ms"] / 1000, pod["network"]["rx_bytes"] + pod["network"]["tx_bytes"])
                    first.setdefault(key, sample)
                    last[key] = sample
    rates = [(last[k][1] - first[k][1]) / (last[k][0] - first[k][0]) for k in first if last[k][0] > first[k][0] and last[k][1] >= first[k][1]]
    return sum(rates) if rates else None


def analyze_run(directory: Path, workers: dict[str, str], cpus: dict[str, float] | None = None,
                reference: dict[str, float | None] | None = None) -> dict:
    """workers maps node names to zones; cpus and reference (the calibration's
    backend CPU ms per call) give each zone's host speed when known."""
    meta = json.loads((directory / "run.json").read_text())
    objectives = meta["objectives"]
    limit, window = objectives["latency_limit_ms"], objectives.get("window_seconds", 10)
    zones = sorted(meta["roles"].values())
    role_of = {zone: role for role, zone in meta["roles"].items()}
    busy = meta["roles"]["busy"]
    calls = []
    for zone in zones:
        # A zone without load has no caller (zone-failure) and no calls file.
        path = directory / f"calls-{slug(zone)}.csv.gz"
        if path.exists():
            calls += read_calls(path, zone)
    observations = [json.loads(line) for line in (directory / "observations.jsonl").read_text().splitlines() if line.strip()]
    counters, slice_events = read_jsonl(directory / "counters.jsonl"), read_jsonl(directory / "endpointslice-events.jsonl")
    offset, start = meta["clock_offset_ms"], meta["start_at_ms"]
    updates = slice_updates(slice_events, offset) if slice_events else None
    caller_namespace = MESH_NAMESPACE if CONFIGURATIONS[meta["configuration"]].get("mesh") else NAMESPACE

    # Phase summaries per source zone and overall.
    phases = {}
    for phase in meta["phases"]:
        in_phase = [c for c in calls if c.phase == phase["name"]]
        per_zone = {z: summarize([c for c in in_phase if c.source == z], phase["seconds"], limit) for z in zones}
        active = [z for z in zones if phase["rates"][z] > 0]
        allowed_from = (phase["start_ms"] - start) / 1000 + REACTION_ALLOWANCE_S
        late = [c for c in in_phase if c.sched_us / 1e6 >= allowed_from]
        late_seconds = max(phase["seconds"] - REACTION_ALLOWANCE_S, 0)
        late_zones = {z: summarize([c for c in late if c.source == z], late_seconds, limit) for z in zones}
        cpu, backend_cpu, caller_cpu = defaultdict(list), defaultdict(list), defaultdict(list)
        for o in observations:
            t = o["local_ms"] + offset
            if "node_cpu" in o and phase["start_ms"] + 15_000 <= t <= phase["end_ms"]:
                for node, sample in o["node_cpu"].items():
                    if node in workers:
                        cpu[workers[node]].append(sample["cores"])
                # Workload Pods are in system_pods only since pod_memory is recorded.
                if "pod_memory" in o:
                    pods = o["system_pods"]
                    for z in zones:
                        backend_cpu[z].append(sum(c.get("backend", 0.0) for k, c in pods.items() if k.startswith(f"{NAMESPACE}/backend-{slug(z)}-")))
                        if f"{caller_namespace}/caller-{slug(z)}" in pods:
                            caller_cpu[z].append(pods[f"{caller_namespace}/caller-{slug(z)}"].get("loadgen", 0.0))
        in_updates = [hint for t, hint in updates or [] if phase["start_ms"] <= t < phase["end_ms"]]
        costs = {z: backend_cost(counters, offset, in_phase, z, f"{NAMESPACE}/backend-{slug(z)}-", phase["start_ms"], phase["end_ms"])
                 for z in zones}
        speed = {z: host_speed(backend_intervals(counters, offset, in_phase, z, f"{NAMESPACE}/backend-{slug(z)}-", phase["start_ms"], phase["end_ms"]),
                               (reference or {}).get(z), (cpus or {}).get(z), meta["events"], z) for z in zones}
        phases[phase["name"]] = {
            "measure": phase["measure"], "start_s": (phase["start_ms"] - start) / 1000, "seconds": phase["seconds"], "rates": phase["rates"],
            "all": summarize(in_phase, phase["seconds"], limit), "zones": per_zone,
            "slo_pass": all(passes(per_zone[z], objectives) for z in active),
            "slo_pass_zones": {z: passes(per_zone[z], objectives) for z in active},
            "after_reaction": {"allowance_s": REACTION_ALLOWANCE_S, "all": summarize(late, late_seconds, limit), "zones": late_zones,
                               "slo_pass": bool(late) and all(passes(late_zones[z], objectives) for z in active)},
            "node_cpu_cores": {z: mean(v) for z, v in cpu.items()},
            "backend_cpu_cores": {z: mean(v) for z, v in backend_cpu.items()},
            "caller_cpu_cores": {z: mean(v) for z, v in caller_cpu.items()},
            "backend_ms_per_call": {z: c and c["ms_per_call"] for z, c in costs.items()},
            "backend_utilisation": {z: c and cpus and cpus.get(z) and c["cores"] / cpus[z] for z, c in costs.items()},
            "host_speed": speed,
            "caller_throttled": {z: throttled_share(counters, offset, f"{caller_namespace}/caller-{slug(z)}", "loadgen",
                                                    phase["start_ms"], phase["end_ms"]) for z in active},
            "bytes": byte_matrix(counters, offset, phase["start_ms"], phase["end_ms"]),
            "endpointslice_updates": None if updates is None else {
                "total": len(in_updates), "hint_only": sum(in_updates), "per_minute": len(in_updates) / phase["seconds"] * 60},
            "busy": role_of[busy],
        }

    # Fixed windows for time series and dynamics.
    windows = defaultdict(lambda: defaultdict(list))
    for c in calls:
        windows[int(c.sched_us / 1e6 // window)][c.source].append(c)
    series = []
    for index in sorted(windows):
        row = {"t": index * window, "zones": {}}
        for z in zones:
            s = summarize(windows[index][z], window, limit)
            row["zones"][z] = {k: s[k] for k in ("scheduled", "success", "mean_ms", "p95_ms", "cross_zone", "throughput_rps")}
            row["zones"][z]["pass"] = passes(s, objectives) if s["scheduled"] else None
        row["pass"] = all(v["pass"] for v in row["zones"].values() if v["pass"] is not None)
        series.append(row)

    # The operator keeps deciding for the adaptive Services during every run;
    # those decisions only describe routing in adaptive runs.
    adaptive = CONFIGURATIONS[meta["configuration"]].get("adaptive")
    busy_decisions = decision_series(observations, offset, busy) if adaptive else []
    busy_eligible = eligible_series(observations, offset, busy)
    ejections = ejection_series(read_jsonl(directory / "envoy.jsonl"), offset, busy)
    k = objectives.get("recovery_windows", 3)
    dynamics = {}
    for phase in meta["phases"][1:]:
        if not phase["measure"]:
            continue
        # Dynamics follow the most loaded zone of the phase (the busy zone when
        # loads tie), so a moving hot zone is followed as it moves. Load is the
        # fraction of each zone's capacity: request rates differ between zones
        # with equal load because their calibrated capacities differ.
        load = phase["load"]
        focus = max(zones, key=lambda z: (load.get(role_of[z], load.get("other", 0)), z == busy))
        decisions = decision_series(observations, offset, focus) if adaptive else []
        eligible = eligible_series(observations, offset, focus)
        trigger = phase["start_ms"]
        rel = (trigger - start) / 1000
        in_phase = [r for r in series if rel <= r["t"] < rel + phase["seconds"]]
        before = [r for r in series if rel - 3 * window <= r["t"] < rel]
        baseline_cross = mean(r["zones"][focus]["cross_zone"] for r in before)
        shift = next((r["t"] - rel for r in in_phase if baseline_cross is not None and r["zones"][focus]["cross_zone"] is not None
                      and abs(r["zones"][focus]["cross_zone"] - baseline_cross) >= 0.1), None)
        recovery = None
        for i in range(len(in_phase) - k + 1):
            if all(r["pass"] for r in in_phase[i:i + k]):
                recovery = in_phase[i]["t"] - rel
                break
        local_again = None
        for i in range(len(in_phase) - k + 1):
            # A window without successful calls says nothing about locality.
            if all(r["zones"][focus]["cross_zone"] is not None and r["zones"][focus]["cross_zone"] <= 0.05 for r in in_phase[i:i + k]):
                local_again = in_phase[i]["t"] - rel
                break
        changes = [(t, v) for t, v in decisions if trigger <= t < phase["end_ms"]]
        eligible_changes = [(t, v) for t, v in eligible if trigger <= t < phase["end_ms"]]
        dynamics[phase["name"]] = {
            "focus_zone": focus, "windows_failing": sum(not r["pass"] for r in in_phase), "windows": len(in_phase),
            "slo_recovery_s": recovery, "traffic_shift_s": shift, "locality_return_s": local_again,
            "decision_at_start": value_at(decisions, trigger), "decision_changes": len(changes),
            "first_decision_change_s": (changes[0][0] - trigger) / 1000 if changes else None,
            "eligible_at_start": value_at(eligible, trigger), "eligible_changes": len(eligible_changes),
            "first_eligible_change_s": (eligible_changes[0][0] - trigger) / 1000 if eligible_changes else None,
        }
    before, after = meta["operator_metrics"]["before"], meta["operator_metrics"]["after"]
    service = meta["service"]

    def delta(prefix: str) -> float:
        return sum(v - before.get(k, 0.0) for k, v in after.items() if k.startswith(prefix) and f'service="{service}"' in k)

    def reconcile_seconds() -> float | None:
        """Mean reconciliation duration over the run, all of the operator's controllers."""
        def total(name: str) -> float:
            return sum(v - before.get(k, 0.0) for k, v in after.items() if k.startswith(name))
        count = total("controller_runtime_reconcile_time_seconds_count")
        return total("controller_runtime_reconcile_time_seconds_sum") / count if count > 0 else None

    def usage(match, field: str = "system_pods") -> float | None:
        """Mean CPU cores (system_pods) or memory bytes (pod_memory) of the
        containers selected by match(pod key, container)."""
        return mean(sum(c for pod, containers in o[field].items() for name, c in containers.items() if match(pod, name))
                    for o in observations if field in o)

    # Routing machinery of the alternatives: istiod plus the callers' Envoy sidecars.
    components = {"operator": lambda pod, c: "/adaptive-locality-operator" in pod,
                  "probe": lambda pod, c: "/adaptive-locality-latency-probe" in pod,
                  "istio": lambda pod, c: pod.startswith("istio-system/") or c == "istio-proxy"}
    operator_cpu, probe_cpu, istio_cpu = (usage(match) for match in components.values())
    dataplane = meta.get("dataplane", "kube-proxy")
    speeds = defaultdict(list)
    for phase in phases.values():
        for z, s in phase["host_speed"].items():
            if s is not None:
                speeds[z].append(s)
    result = {
        "id": meta["id"], "scenario": meta["scenario"], "configuration": meta["configuration"], "dataplane": dataplane, "mode": meta["mode"],
        "repetition": meta["repetition"], "roles": meta["roles"], "phases": phases, "dynamics": dynamics,
        "decisions": [((t - start) / 1000, v) for t, v in busy_decisions], "eligible": [((t - start) / 1000, v) for t, v in busy_eligible],
        # Istio's outlier detection in the busy zone's sidecar; None without one.
        "ejections": [((t - start) / 1000, v) for t, v in ejections] or None,
        "events": [{**{k: e[k] for k in ("action", "at")}, "t": (e["begin_ms"] - start) / 1000,
                    **({"endpoints_not_ready_s": seconds_until_not_ready(observations, offset, e["zone"], e["begin_ms"])}
                       if e["action"] in ("stop_nodes", "crash") else {})} for e in meta["events"]],
        "overhead": {"operator_cpu_cores": operator_cpu, "probe_cpu_cores": probe_cpu, "istio_cpu_cores": istio_cpu,
                     **{f"{name}_memory_bytes": usage(match, "pod_memory") for name, match in components.items()},
                     "operator_network_bps": network_rate(counters, f"{SYSTEM_NAMESPACE}/adaptive-locality-operator"),
                     "probe_network_bps": network_rate(counters, f"{SYSTEM_NAMESPACE}/adaptive-locality-latency-probe"),
                     "istiod_network_bps": network_rate(counters, "istio-system/istiod"),
                     "reconcile_seconds_mean": reconcile_seconds(),
                     "hint_patches": delta("adaptive_locality_hint_patches_total"),
                     "admission_mutations": delta("adaptive_locality_admission_mutations_total"),
                     "routing_transitions": delta("adaptive_locality_routing_transitions_total")},
        "native_hints_at_start": meta.get("native_hints_at_start"),
        # Runs recorded before the clock check have no "clock".
        "clock_ok": (meta.get("clock") or {}).get("ok"),
        # Lowest and highest host speed per zone over the phases, warmup
        # included; empty without a calibration that recorded the backend's
        # cost or a phase in which it could be measured.
        "host_speed": {z: [min(v), max(v)] for z, v in sorted(speeds.items())},
        "speed_unmeasured": [z for z in zones if z not in speeds],
        "speed_ok": all(abs(s - 1) <= SPEED_TOLERANCE for v in speeds.values() for s in v) if speeds else None,
        "loadgen_max_lag_ms": max(p["max_start_lag_ms"] for s in meta["loadgen"].values() for p in s["phases"]),
        "observer_errors": meta["observer_errors"], "series": series,
        # Node CPU per zone over time (cores; one node per zone), for plots.
        "cpu": [((o["local_ms"] + offset - start) / 1000, {workers[n]: s["cores"] for n, s in o["node_cpu"].items() if n in workers})
                for o in observations if "node_cpu" in o],
    }
    (directory / "metrics.json").write_text(json.dumps(result, indent=1) + "\n")
    return result


def host_speed(intervals: list[dict], reference: float | None, cpus: float | None, events: list[dict], zone: str) -> float | None:
    """Median over clean intervals (no failed call, 25-85 % busy) of the
    calibration's CPU per call over the interval's; a capacity event's work
    factor scales the reference after its rollout, and an interval
    overlapping the rollout (the new Pod serves before it ends) is left out.
    None without such an interval."""
    if not reference or not cpus:
        return None
    changes = [e for e in events if e["action"] == "capacity" and e.get("zone") == zone]
    speeds = []
    for i in intervals:
        if i["failed"] or not SPEED_UTILISATION[0] <= i["cores"] / cpus <= SPEED_UTILISATION[1]:
            continue
        if any(i["start_ms"] < e["end_ms"] and i["end_ms"] > e["begin_ms"] for e in changes):
            continue
        factor = next((e["work_factor"] for e in reversed(changes) if i["start_ms"] >= e["end_ms"]), 1)
        speeds.append(reference * factor / i["ms_per_call"])
    return statistics.median(speeds) if speeds else None


def share(run: dict, phase: dict, source: str, target: str | None) -> float | None:
    """Share of the source role's scheduled calls answered in the target role's
    zone, or failed without a destination when target is None."""
    summary = phase["zones"][run["roles"][source]]
    if not summary["scheduled"]:
        return None
    count = summary["scheduled"] - summary["ok"] if target is None else summary["destinations"].get(run["roles"][target], 0)
    return count / summary["scheduled"]


def aggregate(runs: list[dict]) -> list[dict]:
    """One row per scenario/configuration/mode/phase with mean, min, and max over repetitions."""
    groups = defaultdict(list)
    for run in runs:
        for name, phase in run["phases"].items():
            if phase["measure"]:
                groups[(run["scenario"], run["configuration"], run["mode"], name)].append((run, phase))
    rows = []
    for (scenario, configuration, mode, name), members in sorted(groups.items()):
        def collect(get):
            values = [get(r, p) for r, p in members]
            values = [v for v in values if v is not None]
            return (mean(values), min(values), max(values)) if values else (None, None, None)
        busy = lambda r: r["roles"]["busy"]
        metrics = {
            "success": collect(lambda r, p: p["all"]["success"]),
            "timeout_rate": collect(lambda r, p: p["all"]["timeout_rate"]),
            "mean_ms": collect(lambda r, p: p["all"]["mean_ms"]),
            "p50_ms": collect(lambda r, p: p["all"]["p50_ms"]),
            "p95_ms": collect(lambda r, p: p["all"]["p95_ms"]),
            "p99_ms": collect(lambda r, p: p["all"]["p99_ms"]),
            "busy_success": collect(lambda r, p: p["zones"][busy(r)]["success"]),
            "busy_mean_ms": collect(lambda r, p: p["zones"][busy(r)]["mean_ms"]),
            "busy_p95_ms": collect(lambda r, p: p["zones"][busy(r)]["p95_ms"]),
            "cross_zone": collect(lambda r, p: p["all"]["cross_zone"]),
            "busy_cross_zone": collect(lambda r, p: p["zones"][busy(r)]["cross_zone"]),
            "cross_zone_bytes": collect(lambda r, p: (p.get("bytes") or {}).get("cross_zone")),
            "busy_cross_zone_bytes": collect(lambda r, p: (p.get("bytes") or {}).get("cross_zone_by_caller", {}).get(busy(r))),
            "goodput_rps": collect(lambda r, p: p["all"]["goodput_rps"]),
            "offered_rps": collect(lambda r, p: p["all"]["offered_rps"]),
            "throughput_rps": collect(lambda r, p: p["all"]["throughput_rps"]),
            "endpoint_cv": collect(lambda r, p: p["all"]["endpoint_cv"]),
            "reused": collect(lambda r, p: p["all"]["reused"]),
            "busy_node_cpu": collect(lambda r, p: p["node_cpu_cores"].get(busy(r))),
            "busy_backend_cpu": collect(lambda r, p: p.get("backend_cpu_cores", {}).get(busy(r))),
            "busy_host_speed": collect(lambda r, p: p.get("host_speed", {}).get(busy(r))),
            "caller_throttled_max": collect(lambda r, p: max((v for v in p.get("caller_throttled", {}).values() if v is not None), default=None)),
            "slice_updates_per_min": collect(lambda r, p: (p.get("endpointslice_updates") or {}).get("per_minute")),
            "slice_hint_only_updates": collect(lambda r, p: (p.get("endpointslice_updates") or {}).get("hint_only")),
            "slo_recovery_s": collect(lambda r, p: r["dynamics"].get(name, {}).get("slo_recovery_s")),
            "failing_windows": collect(lambda r, p: r["dynamics"].get(name, {}).get("windows_failing")),
            "decision_changes": collect(lambda r, p: r["dynamics"].get(name, {}).get("decision_changes")),
            "first_eligible_change_s": collect(lambda r, p: r["dynamics"].get(name, {}).get("first_eligible_change_s")),
            "traffic_shift_s": collect(lambda r, p: r["dynamics"].get(name, {}).get("traffic_shift_s")),
            "locality_return_s": collect(lambda r, p: r["dynamics"].get(name, {}).get("locality_return_s")),
        }
        for source in members[0][0]["roles"]:
            metrics |= {f"from_{source}_to_{target}": collect(lambda r, p, s=source, t=target: share(r, p, s, t))
                        for target in members[0][0]["roles"]}
            metrics[f"from_{source}_failed"] = collect(lambda r, p, s=source: share(r, p, s, None))
        rows.append({"scenario": scenario, "configuration": configuration, "mode": mode, "phase": name,
                     "repetitions": len(members), "slo_pass": sum(p["slo_pass"] for _, p in members), "metrics": metrics,
                     "recovered": sum(r["dynamics"].get(name, {}).get("slo_recovery_s") is not None for r, _ in members),
                     "clock_faults": sum(r.get("clock_ok") is False for r, _ in members),
                     "speed_flags": sum(r.get("speed_ok") is False for r, _ in members),
                     "speed_unmeasured": sum(r.get("speed_ok") is None for r, _ in members)})
    return rows


def fmt(value, scale=1.0, digits=1, suffix=""):
    return "–" if value is None else f"{value * scale:.{digits}f}{suffix}"


def tables(rows: list[dict]) -> str:
    lines = []
    for scenario in sorted({r["scenario"] for r in rows}):
        lines += [f"\n### {scenario}\n",
                  "| phase | configuration | mode | SLO pass | success | busy success | mean ms | p95 ms | busy mean ms | busy p95 ms | cross-zone | busy cross-zone | cross-zone bytes | goodput rps | failing windows | recovery s | decision changes |",
                  "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in [r for r in rows if r["scenario"] == scenario]:
            m = r["metrics"]
            lines.append(
                f"| {r['phase']} | {r['configuration']} | {r['mode']} | {r['slo_pass']}/{r['repetitions']} "
                f"| {fmt(m['success'][0], 100, 2, '%')} | {fmt(m['busy_success'][0], 100, 2, '%')} "
                f"| {fmt(m['mean_ms'][0])} | {fmt(m['p95_ms'][0])} | {fmt(m['busy_mean_ms'][0])} | {fmt(m['busy_p95_ms'][0])} ({fmt(m['busy_p95_ms'][1], digits=0)}–{fmt(m['busy_p95_ms'][2], digits=0)}) "
                f"| {fmt(m['cross_zone'][0], 100, 1, '%')} | {fmt(m['busy_cross_zone'][0], 100, 1, '%')} | {fmt(m['cross_zone_bytes'][0], 100, 1, '%')} "
                f"| {fmt(m['goodput_rps'][0], digits=0)} | {fmt(m['failing_windows'][0])} "
                f"| {fmt(m['slo_recovery_s'][0], digits=0)} ({r['recovered']}/{r['repetitions']}) | {fmt(m['decision_changes'][0])} |")
        members = [r for r in rows if r["scenario"] == scenario]
        roles = [k[len("from_"):-len("_failed")] for k in members[0]["metrics"] if k.endswith("_failed")]
        lines += [f"\nZone matrix, % of each source role's scheduled calls by destination role ({'/'.join(roles)}/failed):\n",
                  "| phase | configuration | mode | " + " | ".join(f"from {s}" for s in roles) + " |",
                  "|---|---|---|" + "---|" * len(roles)]
        for r in members:
            cells = ["–" if r["metrics"][f"from_{s}_failed"][0] is None
                     else "/".join(fmt(r["metrics"][f"from_{s}_{t}"][0], 100, 0) for t in [f"to_{d}" for d in roles] + ["failed"])
                     for s in roles]
            lines.append(f"| {r['phase']} | {r['configuration']} | {r['mode']} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("suite_dir")
    args = parser.parse_args()
    suite_dir = Path(args.suite_dir)
    environment = json.loads((suite_dir / "environment.json").read_text())
    workers = {w["name"]: w["zone"] for w in environment["workers"]}
    # The backend runs one worker per CPU it sees (k3d: effective_node_cpus).
    cpus = {w["zone"]: environment["profile"].get("effective_node_cpus") or w["cpu_capacity"] for w in environment["workers"]}
    calibration = json.loads((suite_dir / "calibration.json").read_text()) if (suite_dir / "calibration.json").exists() else {}
    reference = {z: v.get("backend_ms_per_call") for z, v in calibration.get("zones", {}).items()}
    runs = []
    for directory in sorted(p for p in suite_dir.iterdir() if (p / "done.json").exists()):
        try:
            runs.append(analyze_run(directory, workers, cpus, reference))
        except Exception as error:
            print(f"skipping {directory.name}: {error}", file=sys.stderr)
    rows = aggregate(runs)
    faulty = [r["id"] for r in runs if r.get("clock_ok") is False]
    if faulty:
        print(f"WARNING: {len(faulty)} runs with a clock rate fault: {faulty}", file=sys.stderr)
    drifted = [r["id"] for r in runs if r.get("speed_ok") is False]
    if drifted:
        print(f"WARNING: {len(drifted)} runs with a host speed outside ±{SPEED_TOLERANCE:.0%} of the calibration: {drifted}",
              file=sys.stderr)
    unmeasured = [r["id"] for r in runs if r.get("speed_ok") is None and reference and any(reference.values())]
    if unmeasured:
        print(f"WARNING: {len(unmeasured)} runs without a host-speed measurement: {unmeasured}", file=sys.stderr)
    (suite_dir / "summary.json").write_text(json.dumps({"runs": len(runs), "rows": rows}, indent=1) + "\n")
    with (suite_dir / "summary.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["scenario", "configuration", "mode", "phase", "repetitions", "slo_pass", "metric", "mean", "min", "max"])
        for r in rows:
            for metric, (m, lo, hi) in r["metrics"].items():
                writer.writerow([r["scenario"], r["configuration"], r["mode"], r["phase"], r["repetitions"], r["slo_pass"], metric, m, lo, hi])
    (suite_dir / "tables.md").write_text(tables(rows))
    print(f"analysed {len(runs)} runs -> {suite_dir / 'summary.json'}, summary.csv, tables.md")


if __name__ == "__main__":
    main()
