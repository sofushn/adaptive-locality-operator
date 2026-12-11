"""Measure each zone's backend capacity so suites can express load as a
fraction of it. Every zone's caller drives its own zone's backend pod directly
(bypassing the Services) through increasing open-loop steps; the zones are
measured concurrently because their CPUs are independent."""
from __future__ import annotations

import json
import re
import statistics
import time
from pathlib import Path

from .load import Callers
from .observe import Observer
from .profile import CONFIGURATIONS, NAMESPACE, Profile
from .stats import backend_cost, backend_intervals, linear_fit, mean, percentile, read_calls
from .topology import Topology, slug

# 5 % steps around the knee: the reference CPU per call comes from the steps
# next to it, and the highest step throughput, recorded beside the capacity,
# is only as fine as the steps. The steps start from the backends' start-up
# cost, which can be a slower spell's; the 150 % step saturates a zone whose
# host is faster now, so its saturated cores can be measured.
STEPS = [0.2, 0.4, 0.6, 0.8, 0.9, 0.95, 1.0, 1.05, 1.1, 1.15, 1.2, 1.35, 1.5]


def zone_result(zone: str, calls: list, observations: list[dict], counters: list[dict], node: str, estimate: dict,
                offset: float, start_at: float, step_seconds: int, latency_limit_ms: float, timeout_ms: float = 2000,
                factors: list[float] = STEPS) -> dict:
    """One zone's calibration from its calls and the observer's records."""
    prefix = f"{NAMESPACE}/backend-{slug(zone)}-"
    steps = []
    phase_start = start_at + 10_000
    for factor in factors:
        name = f"step-{factor:.2f}"
        in_phase = [c for c in calls if c.phase == name]
        ok = [c for c in in_phase if c.ok]
        # Node CPU samples cover a trailing window; skip the first 15 s of each step.
        cpu = [o["node_cpu"][node]["cores"] for o in observations
               if "node_cpu" in o and phase_start + 15_000 <= o["local_ms"] + offset <= phase_start + step_seconds * 1000]
        cost = backend_cost(counters, offset, calls, zone, prefix, phase_start, phase_start + step_seconds * 1000)
        steps.append({"factor": factor, "start_ms": phase_start, "offered_rps": len(in_phase) / step_seconds, "ok_rps": len(ok) / step_seconds,
                      "success": len(ok) / len(in_phase) if in_phase else 0.0,
                      "p50_ms": percentile([c.response_ms for c in ok], 50), "p95_ms": percentile([c.response_ms for c in ok], 95),
                      "timeouts": sum(c.err == "timeout" for c in in_phase), "node_cpu_cores": mean(cpu),
                      "backend_ms_per_call": cost and cost["ms_per_call"]})
        phase_start += step_seconds * 1000
    unsaturated = [s for s in steps if s["factor"] <= 0.8 and s["node_cpu_cores"] is not None]
    slope, intercept = linear_fit([s["ok_rps"] for s in unsaturated], [s["node_cpu_cores"] for s in unsaturated]) if len(unsaturated) >= 2 else (None, None)
    observed = max(s["ok_rps"] for s in steps)
    sustainable = max((s["offered_rps"] for s in steps if s["success"] >= 0.99 and (s["p95_ms"] or 1e9) <= latency_limit_ms), default=None)
    saturated = steps[-1]["success"] < 0.99
    # The host speed the capacity belongs to, as backend CPU per call:
    # the median over the steps next to the knee, from
    # 90 % up to the last one that met the objectives (the last three
    # meeting steps if the zone failed before 90 %).
    meeting = [s for s in steps if s["backend_ms_per_call"] is not None and s["success"] >= 0.99
               and (s["p95_ms"] or 1e9) <= latency_limit_ms]
    costs = [s["backend_ms_per_call"] for s in meeting if s["factor"] >= 0.9] or [s["backend_ms_per_call"] for s in meeting[-3:]]
    reference_cost = statistics.median(costs) if costs else None
    intervals = backend_intervals(counters, offset, calls, zone, prefix, start_at, phase_start)
    # Capacity is the saturation throughput: the cores a saturated backend
    # uses divided by the CPU per call at the knee. The highest throughput
    # a step achieved would do only if the host kept one speed through
    # the knee; a speed drop there cut zones a and b short by 10-15 %.
    # Both are recorded and compared.
    failing = [s for s in steps if s["success"] < 0.99]
    knee_end = failing[0]["start_ms"] + step_seconds * 1000 if failing else phase_start
    # Saturated: from the first step that missed the objectives on, with the
    # backend's CPU pinned (at least 90 % of the CPUs). Failed calls come only
    # once a 2 s queue has filled, often after a step's last cAdvisor sample;
    # a step that missed only through a short queueing burst stays below 90 %.
    # The cores a pinned backend uses do not depend on the host's speed.
    missed = next((s["start_ms"] for s in steps if s["success"] < 0.99 or (s["p95_ms"] or 1e9) > latency_limit_ms), None)
    saturated_cores = [i["cores"] for i in intervals if missed is not None and i["start_ms"] >= missed and i["cores"] >= 0.9 * estimate["cpus"]]
    saturation_cores = statistics.median(saturated_cores) if saturated_cores else None
    capacity = saturation_cores * 1000 / reference_cost if saturation_cores and reference_cost else observed
    # Every clean interval from the 40 % step through the first failing
    # step, so a speed change at the knee counts too: off by more than
    # the analysis's tolerance, the capacity may belong to another speed.
    first_measured = next((s["start_ms"] for s in steps if s["factor"] >= 0.4), start_at)
    drifted = [i for i in intervals if reference_cost and first_measured <= i["start_ms"] and i["end_ms"] <= knee_end and not i["failed"]
               and i["cores"] >= 0.25 * estimate["cpus"] and abs(i["ms_per_call"] / reference_cost - 1) > 0.1]
    result = {**estimate, "capacity_rps": capacity, "observed_capacity_rps": observed, "saturation_cores": saturation_cores,
              "sustainable_rps": sustainable, "saturated": saturated, "backend_ms_per_call": reference_cost, "speed_changed": bool(drifted),
              "cpu_cores_per_request": slope, "idle_node_cpu_cores": intercept, "steps": steps}
    log(f"{zone}: capacity {capacity:.0f} rps ({saturation_cores or float('nan'):.2f} saturated cores / "
        f"{reference_cost or float('nan'):.2f} ms backend CPU per call; highest step throughput {observed:.0f} rps), "
        f"sustainable {sustainable or 0:.0f} rps within {latency_limit_ms} ms")
    if not saturated:
        log(f"WARNING: {zone} did not saturate; its capacity is only a lower bound. Rerun calibrate.")
    if drifted:
        log(f"WARNING: {zone}'s host changed speed during the calibration: backend CPU per call "
            + ", ".join(f"{i['ms_per_call']:.1f} ms at {(i['start_ms'] - start_at) / 1000:.0f} s" for i in drifted)
            + f" against {reference_cost:.1f} ms at the knee. Rerun calibrate.")
    # A speed drop at the knee ends the steps early, below the derived
    # capacity (278 against 307 rps; the steps are 5 % apart). A step over
    # capacity passes only while its queue fills, which bounds the excess at
    # the timeout over the step length (2 s / 30 s); beyond that plus a margin
    # the host sped up after the knee.
    upper = 1 + timeout_ms / (step_seconds * 1000) + 0.03
    if saturation_cores and reference_cost and not 0.93 * capacity <= observed <= upper * capacity:
        log(f"WARNING: {zone}'s highest step throughput ({observed:.0f} rps) is outside {0.93 * capacity:.0f}-{upper * capacity:.0f} rps "
            "around its capacity: the host changed speed at or after the knee. Rerun calibrate.")
    if saturated and not saturation_cores:
        log(f"WARNING: {zone} has no saturated interval with its CPU pinned; its capacity is the highest step throughput. Rerun calibrate.")
    return result


def log(message: str):
    print(f"[calibrate] {message}", flush=True)


def backend_pods(kube, topology: Topology) -> dict[str, dict]:
    pods = kube.json("get", "pods", "-n", NAMESPACE, "-l", "app.kubernetes.io/name=exp-backend")["items"]
    by_slug = {slug(z): z for z in topology.zones}
    result = {}
    for pod in pods:
        if pod["status"].get("phase") == "Running" and pod["status"].get("podIP"):
            result[by_slug[pod["metadata"]["labels"]["zone"]]] = {"name": pod["metadata"]["name"], "ip": pod["status"]["podIP"],
                                                                  "node": pod["spec"]["nodeName"]}
    return result


def idle_cost_ms(kube, pod: str) -> float:
    text = kube.out("-n", NAMESPACE, "logs", pod)
    match = re.search(r"work units took ([0-9.]+)(µs|us|ms|s) on an idle start; (\d+) workers", text)
    if not match:
        raise RuntimeError(f"no cost line in {pod} log")
    value, unit = float(match.group(1)), match.group(2)
    return value * {"µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1e3}[unit]


def run(kube, profile: Profile, topology: Topology, step_seconds: int = 30, timeout_ms: int = 2000, latency_limit_ms: float = 100) -> dict:
    callers = Callers(kube, topology)
    pods = backend_pods(kube, topology)
    stamp = time.strftime("%Y%m%dT%H%M%S")
    run_id = f"calibration-{stamp}"
    directory = profile.results / "calibration" / stamp
    directory.mkdir(parents=True, exist_ok=True)
    offset, _ = callers.clock_offset_ms(topology.zones[0])
    start_at = round(time.time() * 1000 + offset + 15000)
    estimates = {}
    for zone in topology.zones:
        cost = idle_cost_ms(kube, pods[zone]["name"])
        cpus = profile.get("effective_node_cpus") or next(w.cpu_capacity for w in topology.nodes_in(zone))
        estimates[zone] = {"idle_cost_ms": cost, "cpus": cpus, "estimate_rps": cpus / (cost / 1000)}
    # One startup sample per backend is noisy; step every zone from the median
    # estimate so each one is driven past saturation.
    reference = sorted(e["estimate_rps"] for e in estimates.values())[len(estimates) // 2]
    for zone in topology.zones:
        phases = [{"name": "warmup", "seconds": 10, "rate": round(0.2 * reference, 2), "measure": False}]
        phases += [{"name": f"step-{factor:.2f}", "seconds": step_seconds, "rate": round(factor * reference, 2),
                    "measure": True} for factor in STEPS]
        callers.start(run_id, zone, {"run_id": run_id, "source_zone": zone, "url": f"http://{pods[zone]['ip']}:8080/work",
                                     "start_at_ms": start_at, "timeout_ms": timeout_ms, "keep_alive": True,
                                     "max_connection_age_ms": 0, "max_in_flight": 4000, "phases": phases})
        log(f"{zone}: idle cost {estimates[zone]['idle_cost_ms']:.2f} ms on {estimates[zone]['cpus']} CPUs; stepping from {reference:.0f} rps")
    observer = Observer(kube, CONFIGURATIONS["default"]["service"], directory / "observations.jsonl")
    observer.start()
    duration = 10 + step_seconds * len(STEPS)
    time.sleep(max(0, (start_at - offset) / 1000 - time.time()) + duration + 5)
    deadline = time.time() + 120
    while any(callers.state(run_id, zone) != "done" for zone in topology.zones):
        if time.time() > deadline:
            raise RuntimeError("calibration load did not finish: " + "; ".join(callers.log(run_id, z) for z in topology.zones))
        time.sleep(5)
    observer.stop()
    for zone in topology.zones:
        callers.fetch(run_id, zone, directory)
        callers.cleanup(run_id, zone)

    observations = [json.loads(line) for line in (directory / "observations.jsonl").read_text().splitlines()]
    counters = [json.loads(line) for line in (directory / "counters.jsonl").read_text().splitlines() if line.strip()]
    result = {"run_id": run_id, "created": stamp, "step_seconds": step_seconds, "timeout_ms": timeout_ms,
              "latency_limit_ms": latency_limit_ms, "reference_rps": reference, "start_at_ms": start_at, "clock_offset_ms": offset, "zones": {}}
    for zone in topology.zones:
        calls = read_calls(directory / f"calls-{slug(zone)}.csv.gz", zone)
        result["zones"][zone] = zone_result(zone, calls, observations, counters, pods[zone]["node"], estimates[zone],
                                            offset, start_at, step_seconds, latency_limit_ms, timeout_ms)
    (directory / "calibration.json").write_text(json.dumps(result, indent=2) + "\n")
    (profile.state / "calibration.json").write_text(json.dumps(result, indent=2) + "\n")
    log(f"saved {directory / 'calibration.json'} and {profile.state / 'calibration.json'}")
    return result


def reanalyse(profile: Profile, topology: Topology, directory: Path) -> dict:
    """Recompute a recorded calibration with the current rules, from its own
    calls and observer records and its own steps; the previous
    result is kept as calibration.previous.json. The recomputed calibration
    becomes the one suites use."""
    old = json.loads((directory / "calibration.json").read_text())
    if "start_at_ms" not in old:
        raise SystemExit(f"{directory} was recorded before calibrations saved their start time; it cannot be reanalysed")
    observations = [json.loads(line) for line in (directory / "observations.jsonl").read_text().splitlines() if line.strip()]
    counters = [json.loads(line) for line in (directory / "counters.jsonl").read_text().splitlines() if line.strip()]
    result = {**old, "reanalysed": time.strftime("%Y%m%dT%H%M%S"), "zones": {}}
    for zone, recorded in old["zones"].items():
        calls = read_calls(directory / f"calls-{slug(zone)}.csv.gz", zone)
        estimate = {k: recorded[k] for k in ("idle_cost_ms", "cpus", "estimate_rps")}
        result["zones"][zone] = zone_result(zone, calls, observations, counters, topology.nodes_in(zone)[0].name, estimate,
                                            old["clock_offset_ms"], old["start_at_ms"], old["step_seconds"], old["latency_limit_ms"],
                                            old["timeout_ms"], [s["factor"] for s in recorded["steps"]])
    (directory / "calibration.previous.json").write_text(json.dumps(old, indent=2) + "\n")
    (directory / "calibration.json").write_text(json.dumps(result, indent=2) + "\n")
    (profile.state / "calibration.json").write_text(json.dumps(result, indent=2) + "\n")
    log(f"saved {directory / 'calibration.json'} (previous kept) and {profile.state / 'calibration.json'}")
    return result
