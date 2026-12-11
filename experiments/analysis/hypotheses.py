#!/usr/bin/env python3
"""Evaluate H1-H35 of experiments/HYPOTHESES.md against an analysed suite (run analyze.py first).

    python3 experiments/analysis/hypotheses.py experiments/results/<profile>/<suite>

Writes hypotheses.md and hypotheses.json in the suite directory. Each
hypothesis has a condition that is judged in one round, and one rule gives the
verdict from the rounds: "supported" when the condition held in at least two
thirds of them, "not supported" in fewer than one third, "mixed" in between,
and "no data" without a round to judge.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tb.stats import mean  # noqa: E402


def load(suite_dir: Path) -> list[dict]:
    return [json.loads((p / "metrics.json").read_text()) for p in sorted(suite_dir.iterdir()) if (p / "metrics.json").exists()]


def comparison_runs(runs):
    """The runs of the comparison part, which H1-H21 are judged on: the
    factor part of suites/campaign.json adds connection modes and scenarios
    that those conditions do not cover."""
    suite = json.loads((Path(__file__).resolve().parent.parent / "suites" / "campaign.json").read_text())
    blocks = [b for b in suite["matrix"] if b["part"] == "comparison"]
    return [r for r in runs if any(r["scenario"] in b["scenarios"] and r["configuration"] in b["configurations"] and r["mode"] in b["modes"]
                                   for b in blocks)]


def select(runs, scenario, configuration, mode):
    """Runs of one configuration; configurations measured in one mode only
    (default, strict-local, istio) are compared in that mode."""
    chosen = [r for r in runs if (r["scenario"], r["configuration"]) == (scenario, configuration)]
    if {r["mode"] for r in chosen} - {mode}:
        chosen = [r for r in chosen if r["mode"] == mode] or chosen
    return sorted(chosen, key=lambda r: r["repetition"])


def recovery_or_phase(run, name):
    value = run["dynamics"][name]["slo_recovery_s"]
    return run["phases"][name]["seconds"] if value is None else value


def phase(run, name):
    return run["phases"][name]


def busy(run):
    return run["roles"]["busy"]


def pct(value):
    return "–" if value is None else f"{100 * value:.1f}%"


def num(value, digits=0):
    return "–" if value is None else f"{value:.{digits}f}"


def excludes(eligible: str | None, zone: str) -> bool:
    """"*" (not every endpoint hinted) and "none" (no hint for the source) both
    make kube-proxy fall back to cluster-wide routing, which includes the zone."""
    return eligible is not None and eligible not in ("*", "none") and zone not in eligible.split(",")


def avoidance(run, zone, start, end):
    """Whether the busy zone's eligible set excludes zone at start + 60 s and at
    every later change until end, and how the zone was exposed in [start, end]:
    "never eligible", or the seconds it was eligible and when it first was.
    (The time until the zone was first excluded is 0 by construction when the
    busy zone was local at the stimulus, so it says nothing about avoidance.)"""
    values = [(t, v) for t, v in run["eligible"] if t <= end]
    at = next((v for t, v in reversed(values) if t <= start + 60), None)
    later = [v for t, v in values if start + 60 < t <= end]
    avoided = excludes(at, zone) and all(excludes(v, zone) for v in later)
    at_start = next((v for t, v in reversed(values) if t <= start), None)
    steps = [(start, at_start)] + [(t, v) for t, v in values if start < t <= end] + [(end, None)]
    spans = [(t, nxt - t) for (t, v), (nxt, _) in zip(steps, steps[1:]) if v is not None and not excludes(v, zone)]
    if not spans:
        return avoided, "never eligible"
    return avoided, f"eligible {sum(d for _, d in spans):.0f} s from +{spans[0][0] - start:.0f} s"


def by_round(*groups):
    """The runs of several selections joined by round: one tuple per round that
    every selection has a run in. A round without one of them (a partial suite,
    or the steady-hosts subset) says nothing about a comparison."""
    keyed = [{r["repetition"]: r for r in group} for group in groups]
    return [tuple(k[n] for k in keyed) for n in sorted(set.intersection(*(set(k) for k in keyed)))] if keyed else []


def verdict(flags: list[bool]) -> str:
    """One rule for every hypothesis (HYPOTHESES.md, "Verdict rule"):
    each flag says whether the hypothesis's condition held in one round."""
    if not flags:
        return "no data"
    held = sum(bool(f) for f in flags)
    return "supported" if 3 * held >= 2 * len(flags) else ("not supported" if 3 * held < len(flags) else "mixed")


def judged(flags: list[bool], evidence: str) -> tuple[str, str]:
    if not flags:
        return "no data", ""
    return verdict(flags), f"held in {sum(bool(f) for f in flags)}/{len(flags)} rounds; {evidence}"


def h1(runs, mode, variant="adaptive"):
    a = select(runs, "uneven", variant, mode)
    cross = [phase(r, "uneven")["zones"][busy(r)]["cross_zone"] for r in a]
    flags = [c is not None and c <= 0.05 and phase(r, "uneven")["slo_pass"] for r, c in zip(a, cross)]
    return judged(flags, (f"busy-zone cross-zone {[pct(c) for c in cross]}; SLO pass {sum(phase(r, 'uneven')['slo_pass'] for r in a)}/{len(a)}; "
                          f"default cross-zone {pct(mean(phase(r, 'uneven')['zones'][busy(r)]['cross_zone'] for r in select(runs, 'uneven', 'default', mode)))}"))


def h2(runs, mode, variant="adaptive"):
    a = select(runs, "remote-loaded", variant, mode)
    flags, times = [], []
    for r in a:
        loaded = phase(r, "loaded")
        avoided, exposure = avoidance(r, r["roles"]["other1"], loaded["start_s"], loaded["start_s"] + loaded["seconds"])
        times.append(exposure)
        flags.append(avoided and loaded["slo_pass"])
    return judged(flags, (f"loaded zone in the busy zone's eligible set: {times}; SLO pass {sum(phase(r, 'loaded')['slo_pass'] for r in a)}/{len(a)}; "
                          f"loaded-zone success {[pct(phase(r, 'loaded')['zones'][r['roles']['other1']]['success']) for r in a]}"))


def h3(runs, mode, variant="adaptive"):
    a, d = select(runs, "delay", variant, mode), select(runs, "delay", "default", mode)
    flags, times = [], []
    for r, rd in by_round(a, d):
        delayed = r["roles"]["other1"]
        start = next(e["t"] for e in r["events"] if e["action"] == "delay")
        avoided, exposure = avoidance(r, delayed, start, start + r["phases"]["delayed"]["seconds"])
        times.append(exposure)
        a_p95, d_p95 = phase(r, "delayed")["zones"][busy(r)]["p95_ms"], phase(rd, "delayed")["zones"][busy(rd)]["p95_ms"]
        flags.append(avoided and a_p95 is not None and d_p95 is not None and a_p95 < d_p95)
    return judged(flags, (f"delayed zone in the busy zone's eligible set: {times}; busy-zone p95 ms adaptive "
                          f"{[num(phase(r, 'delayed')['zones'][busy(r)]['p95_ms']) for r in a]} vs default "
                          f"{[num(phase(r, 'delayed')['zones'][busy(r)]['p95_ms']) for r in d]}"))


def h4(runs, mode, variant="adaptive"):
    a = select(runs, "delay-steps", variant, mode)
    flags, notes = [], []
    for r in a:
        far = r["roles"]["other1"]
        (s4, n4), (s8, n8), (s16, n16) = ((phase(r, n)["start_s"], phase(r, n)["seconds"]) for n in ("rtt-4", "rtt-8", "rtt-16"))
        at = lambda t: next((v for u, v in reversed(r["eligible"]) if u <= t), None)
        within = lambda start, end: [at(start)] + [v for u, v in r["eligible"] if start < u <= end]
        kept = all(v is not None and not excludes(v, far) for v in within(s4, s4 + n4))
        switched = all(excludes(v, far) for v in within(s8 + n8, s16 + n16))
        first = next((u - s8 for u, v in r["eligible"] if s8 <= u <= s16 + n16 and excludes(v, far)), None)
        flags.append(kept and switched)
        notes.append(f"r{r['repetition']}: kept at +4 ms {kept}, excluded from +{num(first)} s after +8 ms" if first is not None
                     else f"r{r['repetition']}: kept at +4 ms {kept}, never excluded")
    return judged(flags, "; ".join(notes))


def h5(runs, mode, variant="adaptive"):
    a = select(runs, "transition", variant, mode)
    changes = [r["dynamics"]["uneven"]["decision_changes"] for r in a]
    return judged([c <= 2 for c in changes], f"busy-zone decision changes per round: {changes}")


MOVING_HOT = ("hot-busy", "hot-other1", "hot-other2")


def h6(runs, mode, variant="adaptive"):
    a = select(runs, "moving", variant, mode)
    flags = [all(r["dynamics"][n]["slo_recovery_s"] is not None and r["dynamics"][n]["decision_changes"] <= 2 for n in MOVING_HOT) for r in a]
    return judged(flags, (f"SLO recovery s per hot phase {[[r['dynamics'][n]['slo_recovery_s'] for n in MOVING_HOT] for r in a]}; "
                          f"hot-zone decision changes {[[r['dynamics'][n]['decision_changes'] for n in MOVING_HOT] for r in a]}"))


def h7(runs, mode, variant="adaptive"):
    a = select(runs, "transition", variant, mode)
    returns = [r["dynamics"]["after"]["locality_return_s"] for r in a]
    return judged([v is not None and v <= 150 for v in returns], f"seconds to ≤ 5% busy-zone cross-zone: {returns}")


def h8(runs):
    x, a = select(runs, "transition", "istio-adaptive", "bounded"), select(runs, "transition", "adaptive", "bounded")
    flags = []
    for rx, ra in by_round(x, a):
        cx, ca = (phase(r, "uneven")["zones"][busy(r)]["cross_zone"] for r in (rx, ra))
        flags.append(cx is not None and ca is not None and abs(cx - ca) <= 0.10)
    return judged(flags, (f"busy-zone cross-zone istio-adaptive {pct(mean(phase(r, 'uneven')['zones'][busy(r)]['cross_zone'] for r in x))} "
                          f"vs adaptive {pct(mean(phase(r, 'uneven')['zones'][busy(r)]['cross_zone'] for r in a))}"))


def h9(runs, mode):
    x, a = select(runs, "transition", "istio-adaptive", mode), select(runs, "transition", "adaptive", mode)
    flags = [recovery_or_phase(rx, "uneven") <= recovery_or_phase(ra, "uneven") for rx, ra in by_round(x, a)]
    return judged(flags, (
        f"mean SLO recovery s: istio-adaptive {num(mean(recovery_or_phase(r, 'uneven') for r in x))} vs adaptive "
        f"{num(mean(recovery_or_phase(r, 'uneven') for r in a))}; first busy-zone traffic shift s "
        f"istio-adaptive {[r['dynamics']['uneven']['traffic_shift_s'] for r in x]} vs adaptive {[r['dynamics']['uneven']['traffic_shift_s'] for r in a]}"))


def h10(runs, variant="adaptive"):
    reuse, bounded = select(runs, "transition", variant, "reuse"), select(runs, "transition", variant, "bounded")
    flags = []
    for rr, rb in by_round(reuse, bounded):
        cr, cb = (phase(r, "uneven")["zones"][busy(r)]["cross_zone"] for r in (rr, rb))
        # A run that never recovers is later than any run that does.
        later = (lambda v: float("inf") if v is None else v)
        slower = later(rr["dynamics"]["uneven"]["slo_recovery_s"]) > later(rb["dynamics"]["uneven"]["slo_recovery_s"])
        flags.append(cr is not None and cb is not None and (cr <= cb - 0.10 or slower))
    return judged(flags, (
        f"busy-zone cross-zone reuse {pct(mean(phase(r, 'uneven')['zones'][busy(r)]['cross_zone'] for r in reuse))} vs bounded "
        f"{pct(mean(phase(r, 'uneven')['zones'][busy(r)]['cross_zone'] for r in bounded))}; SLO recovery s reuse "
        f"{[r['dynamics']['uneven']['slo_recovery_s'] for r in reuse]} vs bounded {[r['dynamics']['uneven']['slo_recovery_s'] for r in bounded]}; "
        f"connection reuse fraction reuse {pct(mean(phase(r, 'uneven')['all']['reused'] for r in reuse))} vs bounded "
        f"{pct(mean(phase(r, 'uneven')['all']['reused'] for r in bounded))}"))


def h11(runs, mode, variant="adaptive"):
    held, notes = {}, []
    for scenario, name in [("balanced", "steady"), ("transition", "before")]:
        a, p = select(runs, scenario, variant, mode), select(runs, scenario, "prefer-zone", mode)
        for ra, rp in by_round(a, p):
            cross = phase(ra, name)["all"]["cross_zone"]
            held.setdefault(ra["repetition"], []).append(
                cross is not None and cross <= 0.05 and (not phase(rp, name)["slo_pass"] or phase(ra, name)["slo_pass"]))
        notes.append(f"{scenario}/{name}: adaptive cross-zone {', '.join(pct(phase(r, name)['all']['cross_zone']) for r in a)}; "
                     f"SLO pass adaptive {sum(phase(r, name)['slo_pass'] for r in a)}/{len(a)}, prefer-zone {sum(phase(r, name)['slo_pass'] for r in p)}/{len(p)}")
    # A round counts when both phases were measured in it.
    return judged([all(v) for _, v in sorted(held.items()) if len(v) == 2], "; ".join(notes))


def h12(runs, mode, variant="adaptive"):
    a, d, p = (select(runs, "transition", c, mode) for c in (variant, "default", "prefer-zone"))
    flags = []
    for ra, rd, rp in by_round(a, d, p):
        ca, cd = phase(ra, "uneven")["all"]["cross_zone"], phase(rd, "uneven")["all"]["cross_zone"]
        flags.append(phase(ra, "uneven")["slo_pass"] and not phase(rp, "uneven")["slo_pass"] and ca is not None and cd is not None and ca < cd)
    return judged(flags, (
        f"SLO pass adaptive {sum(phase(r, 'uneven')['slo_pass'] for r in a)}/{len(a)}, prefer-zone "
        f"{sum(phase(r, 'uneven')['slo_pass'] for r in p)}/{len(p)}, default {sum(phase(r, 'uneven')['slo_pass'] for r in d)}/{len(d)}; "
        f"cross-zone adaptive {pct(mean(phase(r, 'uneven')['all']['cross_zone'] for r in a))} vs default "
        f"{pct(mean(phase(r, 'uneven')['all']['cross_zone'] for r in d))}; "
        f"busy-zone success adaptive {pct(mean(phase(r, 'uneven')['zones'][busy(r)]['success'] for r in a))}, "
        f"prefer-zone {pct(mean(phase(r, 'uneven')['zones'][busy(r)]['success'] for r in p))}"))


RAMP_HIGH = ("ramp-105", "ramp-120")


def h13(runs, mode, variant="adaptive"):
    a, p = select(runs, "ramp", variant, mode), select(runs, "ramp", "prefer-zone", mode)
    high = lambda r: all(phase(r, n)["slo_pass"] for n in RAMP_HIGH)
    flags, expansions, deadline = [], [], None
    for r, rp in by_round(a, p):
        # Seconds after the ramp starts until the busy zone's eligible set first
        # includes another zone ("*" and "none" route cluster-wide).
        start, zone = phase(r, "ramp-60")["start_s"], busy(r)
        at_start = next((v for t, v in reversed(r["eligible"]) if t <= start), None)
        timeline = [(0.0, at_start)] + [(t - start, v) for t, v in r["eligible"] if t > start]
        expanded = next((t for t, v in timeline if v is not None and (v in ("*", "none") or set(v.split(",")) != {zone})), None)
        deadline = phase(r, "ramp-105")["start_s"] - start
        expansions.append(expanded)
        flags.append(expanded is not None and expanded < deadline and high(r) and not high(rp))
    return judged(flags, (
        f"ramp-105 and ramp-120 passed: {variant} {sum(high(r) for r in a)}/{len(a)}, prefer-zone {sum(high(r) for r in p)}/{len(p)}; "
        f"seconds after the ramp start until the busy zone expanded: {[num(e) for e in expansions]} (ramp-105 starts at {num(deadline)} s)"))


def h14(runs, mode, variant="adaptive"):
    a, d, p = (select(runs, "capacity", c, mode) for c in (variant, "default", "prefer-zone"))
    flags = [phase(ra, "high")["slo_pass"] and not phase(rd, "high")["slo_pass"] and not phase(rp, "high")["slo_pass"] for ra, rd, rp in by_round(a, d, p)]
    small = [pct(mean(phase(r, "high")["zones"][busy(r)]["success"] for r in group)) for group in (a, d, p)]
    return judged(flags, (
        f"high-phase SLO pass {variant} {sum(phase(r, 'high')['slo_pass'] for r in a)}/{len(a)}, default "
        f"{sum(phase(r, 'high')['slo_pass'] for r in d)}/{len(d)}, prefer-zone {sum(phase(r, 'high')['slo_pass'] for r in p)}/{len(p)}; "
        f"small-zone success {small[0]}, {small[1]}, {small[2]}"))


def h15(runs, mode, variant="adaptive", scenario="failure"):
    a, d = select(runs, scenario, variant, mode), select(runs, scenario, "default", mode)
    flags = []
    for ra, rd in by_round(a, d):
        sa, sd = phase(ra, "outage")["all"]["success"], phase(rd, "outage")["all"]["success"]
        flags.append(sa is not None and sd is not None and sa >= sd - 0.01 and ra["dynamics"]["outage"]["slo_recovery_s"] is not None)
    return judged(flags, (
        f"outage success adaptive {pct(mean(phase(r, 'outage')['all']['success'] for r in a))} vs default "
        f"{pct(mean(phase(r, 'outage')['all']['success'] for r in d))}, prefer-zone "
        f"{pct(mean(phase(r, 'outage')['all']['success'] for r in select(runs, scenario, 'prefer-zone', mode)))}; "
        f"adaptive recovery s {[r['dynamics']['outage']['slo_recovery_s'] for r in a]}; busy-zone p95 ms adaptive "
        f"{[num(phase(r, 'outage')['zones'][busy(r)]['p95_ms']) for r in a]}, "
        f"default {[num(phase(r, 'outage')['zones'][busy(r)]['p95_ms']) for r in d]}"))


def h16(runs, mode, variant="adaptive"):
    outcome, evidence = h15(runs, mode, variant, "crash")
    if outcome == "no data":
        return outcome, evidence
    a = select(runs, "crash", variant, mode)
    detected = [next((e.get("endpoints_not_ready_s") for e in r["events"] if e["action"] == "crash"), None) for r in a]
    graceful = mean(phase(r, "outage")["all"]["success"] for r in select(runs, "failure", variant, mode))
    return outcome, (f"{evidence}; seconds until the crashed endpoint was not ready {detected}; "
                     f"{variant} outage success after a graceful scale-down (failure) {pct(graceful)}")


def h17(runs, mode, variant="adaptive"):
    a = select(runs, "zone-failure", variant, mode)
    recovered = [r["dynamics"]["zone-down"]["slo_recovery_s"] for r in a]
    detected = [next((e.get("endpoints_not_ready_s") for e in r["events"] if e["action"] == "stop_nodes"), None) for r in a]
    return judged([v is not None for v in recovered], (
        f"SLO recovery s in zone-down {recovered}; seconds until the failed zone's endpoints were not ready {detected}; "
        f"zone-down success {[pct(phase(r, 'zone-down')['all']['success']) for r in a]}, default "
        f"{[pct(phase(r, 'zone-down')['all']['success']) for r in select(runs, 'zone-failure', 'default', mode)]}"))


def h18(runs, mode, variant="adaptive"):
    a, i = select(runs, "transition", variant, mode), select(runs, "transition", "istio", mode)
    flags = [recovery_or_phase(ri, "uneven") < recovery_or_phase(ra, "uneven") for ra, ri in by_round(a, i)]
    return judged(flags, (f"mean SLO recovery s: istio {num(mean(recovery_or_phase(r, 'uneven') for r in i))} vs {variant} "
                          f"{num(mean(recovery_or_phase(r, 'uneven') for r in a))}"))


def h19(runs, mode, variant="adaptive"):
    i, a, d = (select(runs, "zone-failure", c, mode) for c in ("istio", variant, "default"))
    flags = [recovery_or_phase(ri, "zone-down") < min(recovery_or_phase(ra, "zone-down"), recovery_or_phase(rd, "zone-down")) for ri, ra, rd in by_round(i, a, d)]
    return judged(flags, ("mean SLO recovery s in zone-down: " + ", ".join(
        f"{name} {num(mean(recovery_or_phase(r, 'zone-down') for r in group))}" for name, group in (("istio", i), (variant, a), ("default", d)))))


def h20(runs, mode, variant="adaptive"):
    a, i = select(runs, "transition", variant, mode), select(runs, "transition", "istio", mode)
    flags = []
    for ra, ri in by_round(a, i):
        ca, ci = phase(ra, "uneven")["all"]["cross_zone"], phase(ri, "uneven")["all"]["cross_zone"]
        sa, si = phase(ra, "uneven")["all"]["success"], phase(ri, "uneven")["all"]["success"]
        flags.append(None not in (ca, ci, sa, si) and ca < ci and sa >= si - 0.01)
    return judged(flags, (
        f"cross-zone {variant} {pct(mean(phase(r, 'uneven')['all']['cross_zone'] for r in a))} vs istio "
        f"{pct(mean(phase(r, 'uneven')['all']['cross_zone'] for r in i))}; success "
        f"{pct(mean(phase(r, 'uneven')['all']['success'] for r in a))} vs {pct(mean(phase(r, 'uneven')['all']['success'] for r in i))}"))


def h21(runs, variant="adaptive"):
    def cores(configuration, value):
        rounds = {}
        for r in runs:
            if r["configuration"] == configuration and value(r) is not None:
                rounds.setdefault(r["repetition"], []).append(value(r))
        return {n: mean(v) for n, v in rounds.items()}
    native = cores(variant, lambda r: None if r["overhead"]["operator_cpu_cores"] is None
                   else r["overhead"]["operator_cpu_cores"] + r["overhead"]["probe_cpu_cores"])
    mesh = cores("istio", lambda r: r["overhead"]["istio_cpu_cores"])
    shared = sorted(set(native) & set(mesh))
    return judged([native[n] < mesh[n] for n in shared], (
        f"mean CPU cores per round: operator + probes {[num(native[n], 3) for n in shared]} vs istiod + sidecars {[num(mesh[n], 3) for n in shared]}"))


# The factor part (H22-H35). Its conditions name their configurations and
# connection modes, so a run is never replaced by one in another mode.
MODES = ("bounded", "reuse")
AGES = {"age-1s": 1, "bounded": 5, "age-20s": 20, "age-60s": 60}
WINDOW_S = 10  # objectives.window_seconds in the suite


def rounds_of(runs, scenario, *cells):
    """One tuple of runs per round that has every (configuration, mode)."""
    return by_round(*([r for r in runs if (r["scenario"], r["configuration"], r["mode"]) == (scenario, *cell)] for cell in cells))


def span(run, first, last=None):
    """Start and end in seconds of a phase, or of several in a row."""
    end = phase(run, last or first)
    return phase(run, first)["start_s"], end["start_s"] + end["seconds"]


def value_at(series, at):
    return next((v for t, v in reversed(series) if t <= at), None)


def expanded(decision):
    return decision is not None and not decision.startswith("Local")


def first_expansion(run, start, end):
    """Seconds to the busy zone's first decision that adds a remote zone; 0
    when it is already expanded at the start, None without one."""
    if expanded(value_at(run["decisions"], start)):
        return 0
    return next((t - start for t, v in run["decisions"] if start <= t < end and expanded(v)), None)


def return_decision(run, name):
    """When the busy zone first returns to local after being expanded."""
    start, end = span(run, name)
    before = expanded(value_at(run["decisions"], start))
    for t, v in run["decisions"]:
        if start <= t < end:
            if before and not expanded(v):
                return t
            before = before or expanded(v)
    return None


def home_after(run, name, since):
    """Seconds from since to the first window of the phase in which at most
    10 % of the busy zone's calls cross zones."""
    if since is None:
        return None
    for row in run["series"]:
        cross = row["zones"][busy(run)]["cross_zone"]
        if since - WINDOW_S <= row["t"] < span(run, name)[1] and cross is not None and cross <= 0.1:
            return max(row["t"] - since, 0)
    return None


def stable_recovery(run, name):
    """Seconds to the first window from which every window to the end of the
    phase meets the objectives; the phase length when the last one fails."""
    start, end = span(run, name)
    stable = end
    for row in reversed([r for r in run["series"] if start <= r["t"] < end]):
        if not row["pass"]:
            break
        stable = row["t"]
    return stable - start


def each(values):
    return " / ".join(num(v) for v in values)


def h22(runs, mode):
    times = [[first_expansion(r, *span(r, "uneven")) for r in row]
             for row in rounds_of(runs, "step", *((c, mode) for c in ("adaptive", "adaptive-p30", "adaptive-p60")))]
    return judged([None not in t and t[0] < t[1] < t[2] for t in times], f"first expansion s at 15 / 30 / 60 s: {[each(t) for t in times]}")


def h23(runs, mode):
    waits = []
    for row in rounds_of(runs, "step", *((c, mode) for c in ("adaptive", "adaptive-p30", "adaptive-p60"))):
        pairs = [(first_expansion(r, *span(r, "uneven")), r["dynamics"]["uneven"]["slo_recovery_s"]) for r in row]
        waits.append([None if None in p else p[1] - p[0] for p in pairs])
    return judged([all(w is not None and w <= 20 for w in row) for row in waits],
                  f"recovery s after the first expansion at 15 / 30 / 60 s: {[each(w) for w in waits]}")


def h24(runs, mode):
    times = [[first_expansion(r, *span(r, "ramp-60", "ramp-120")) for r in row]
             for row in rounds_of(runs, "ramp", ("adaptive", mode), ("adaptive-p60", mode))]
    return judged([None not in t and t[0] < t[1] for t in times], f"first expansion s at 15 / 60 s: {[each(t) for t in times]}")


def h25(runs):
    lags = [[home_after(r, "after", return_decision(r, "after")) for r in row] for row in rounds_of(runs, "step", *(("adaptive", m) for m in AGES))]
    flags = [None not in row and all(lag <= age + 10 for lag, age in zip(row, AGES.values())) and row[3] > row[1] for row in lags]
    return judged(flags, f"local s after the return decision at 1 / 5 / 20 / 60 s: {[each(row) for row in lags]}")


def h26(runs):
    flags, lags, late = [], [], []
    for *aged, reuse in rounds_of(runs, "failure", *(("adaptive", m) for m in AGES), ("adaptive", "reuse")):
        row = []
        for r in aged:
            start, _ = span(r, "restored")
            # From the local endpoint rejoining the busy zone's hints.
            row.append(home_after(r, "restored", next((t for t, v in r["eligible"] if t >= start and busy(r) in v.split(",")), start)))
        end = span(reuse, "restored")[1]
        tail = mean(w["zones"][busy(reuse)]["cross_zone"] for w in reuse["series"] if end - 60 <= w["t"] < end)
        flags.append(None not in row and all(lag <= age + 20 for lag, age in zip(row, AGES.values())) and tail is not None and tail >= 0.9)
        lags.append(row)
        late.append(tail)
    return judged(flags, (f"local s after rejoining the hints at 1 / 5 / 20 / 60 s: {[each(row) for row in lags]}; "
                          f"reuse cross-zone in the last 60 s {[pct(t) for t in late]}"))


def h27(runs, mode):
    times = [[stable_recovery(r, "uneven") for r in row] for row in rounds_of(runs, "step", ("adaptive", mode), ("istio", mode))]
    return judged([a < i for a, i in times], f"stable recovery s, adaptive / istio: {[each(t) for t in times]}")


def h28(runs):
    flags, ejected = [], []
    for (r,) in rounds_of(runs, "step", ("istio-eject10", "bounded")):
        if r.get("ejections") is None:
            continue  # the sidecar was not recorded
        start, end = span(r, "uneven")
        ejected.append(any(zones for t, zones in r["ejections"] if start <= t < end))
        flags.append(not ejected[-1] and not phase(r, "uneven")["slo_pass"])
    return judged(flags, f"rounds with an ejection {sum(ejected)}/{len(ejected)}")


def h29(runs):
    passes = [[phase(r, "zone-down")["slo_pass"] for r in row]
              for row in rounds_of(runs, "zone-failure", ("istio-eject34", "bounded"), ("istio-eject67", "bounded"))]
    return judged([not any(p) for p in passes], f"rounds passing at 34 % {sum(p[0] for p in passes)}, at 67 % {sum(p[1] for p in passes)}")


def h30(runs, mode):
    lags = [home_after(r, "after", return_decision(r, "after")) for (r,) in rounds_of(runs, "step", ("istio-adaptive", mode))]
    return judged([lag is not None and lag <= 15 for lag in lags], f"local s after the return decision {[num(lag) for lag in lags]}")


def h31(runs, mode):
    times = [[stable_recovery(r, "uneven") for r in row] for row in rounds_of(runs, "step", ("istio-adaptive", mode), ("adaptive", mode))]
    return judged([abs(i - a) <= 10 for i, a in times], f"stable recovery s, istio-adaptive / adaptive: {[each(t) for t in times]}")


def h32(runs, mode):
    flags, exposures = [], []
    for (r,) in rounds_of(runs, "remote-loaded-65", ("adaptive", mode)):
        avoided, exposure = avoidance(r, r["roles"]["other1"], *span(r, "loaded"))
        flags.append(avoided and phase(r, "loaded")["after_reaction"]["slo_pass"])
        exposures.append(exposure)
    return judged(flags, f"loaded zone in the busy zone's eligible set: {exposures}")


def h33(runs, mode):
    times = [r["dynamics"]["after"]["locality_return_s"] for (r,) in rounds_of(runs, "step", ("adaptive", mode))]
    return judged([t is not None and t <= 150 for t in times], f"return to locality s {[num(t) for t in times]}")


def h34(runs, mode):
    flags = []
    for (r,) in rounds_of(runs, "capacity-45", ("adaptive", mode)):
        start, end = span(r, "high")
        flags.append(all(v == busy(r) for v in [value_at(r["eligible"], start)] + [v for t, v in r["eligible"] if start < t < end]))
    return judged(flags, f"rounds with a remote zone eligible {len(flags) - sum(flags)}/{len(flags)}")


def h35(runs):
    rows = [(first_expansion(r, *span(r, "high")), phase(r, "high")["after_reaction"]["slo_pass"])
            for (r,) in rounds_of(runs, "capacity-25", ("adaptive", "bounded"))]
    return judged([t is not None and t <= 45 and ok for t, ok in rows],
                  f"first expansion s {[num(t) for t, _ in rows]}; SLO pass without the first 45 s {sum(ok for _, ok in rows)}/{len(rows)}")


# (id, title, function, configurations, modes); modes is a label when the
# function names the modes itself.
FACTOR = [("H22", "First expansion later with a longer signal period", h22, "adaptive, -p30, -p60", MODES),
          ("H23", "Recovery within 20 s of the first expansion", h23, "adaptive, -p30, -p60", ("bounded",)),
          ("H24", "A 60 s signal period delays the first expansion on ramp", h24, "adaptive, -p60", MODES),
          ("H25", "Traffic follows a hint change within one connection lifetime", h25, "adaptive", "ages"),
          ("H26", "Traffic comes home within one connection lifetime, and not with reuse", h26, "adaptive", "ages"),
          ("H27", "Stable recovery before Istio", h27, "adaptive vs istio", MODES),
          ("H28", "Istio's default ejection limit ejects none of three endpoints", h28, "istio-eject10", "bounded"),
          ("H29", "Neither a 34 % nor a 67 % ejection limit passes the zone loss", h29, "istio-eject34, -eject67", "bounded"),
          ("H30", "Per-request routing returns within 15 s of the return decision", h30, "istio-adaptive", MODES),
          ("H31", "Similar stable recovery through both data planes", h31, "istio-adaptive vs adaptive", MODES),
          ("H32", "Avoids a loaded zone below its own expansion limit", h32, "adaptive", MODES),
          ("H33", "Returns to locality within 150 s in a longer phase", h33, "adaptive", MODES),
          ("H34", "Does not move load projected not to fit", h34, "adaptive", MODES),
          ("H35", "Expands and restores the objectives when the projection fits", h35, "adaptive", "bounded")]


def evaluate_factor(runs: list[dict]) -> list[dict]:
    results = []
    for identifier, title, function, variant, modes in FACTOR:
        for mode in modes if isinstance(modes, tuple) else (modes,):
            outcome, evidence = function(runs, mode) if isinstance(modes, tuple) else function(runs)
            results.append({"id": identifier, "title": title, "variant": variant, "mode": mode, "verdict": outcome, "evidence": evidence})
    return results


PER_MODE = [("H1", "Stays local when the busy zone has headroom", h1),
            ("H2", "Sends overflow to the idle zone, not the loaded one", h2),
            ("H3", "Avoids a remote zone whose latency rises", h3),
            ("H4", "Trades zone distance against spare CPU: switches between +4 and +8 ms", h4),
            ("H5", "Stable under constant uneven demand (≤ 2 decision changes)", h5),
            ("H6", "Follows a moving hot zone with stable decisions", h6),
            ("H7", "Returns to locality within 150 s after rebalancing", h7),
            ("H11", "Balanced demand: as local as PreferSameZone without losing service", h11),
            ("H12", "Uneven overload: objectives kept with less cross-zone traffic than default", h12),
            ("H13", "Expands before rising demand saturates the zone", h13),
            ("H14", "Relieves a zone with less capacity", h14),
            ("H15", "Local backend loss costs no more availability than default", h15),
            ("H16", "An abrupt local backend crash costs no more availability than default", h16),
            ("H17", "Recovers when the zone taking the overflow fails", h17),
            ("H18", "Istio recovers the objectives sooner than the native signal path", h18),
            ("H19", "Istio recovers from a zone failure sooner than native routing", h19),
            ("H20", "More local than Istio under uneven overload at similar availability", h20)]
# Not for istio-adaptive: H10 needs both connection modes; H18–H21 compare
# the native signal path with Istio.
NATIVE_ONLY = {"H10", "H18", "H20", "H21", "H19"}


def evaluate(runs: list[dict], variants: list[str]) -> list[dict]:
    results = []

    def add(identifier, title, outcome_evidence, mode, variant=""):
        outcome, evidence = outcome_evidence
        results.append({"id": identifier, "title": title, "variant": variant, "mode": mode, "verdict": outcome, "evidence": evidence})

    def modes_of(configuration):
        return sorted({r["mode"] for r in runs if r["configuration"] == configuration})

    for variant in variants:
        for identifier, title, function in PER_MODE:
            if variant == "istio-adaptive" and identifier in NATIVE_ONLY:
                continue
            for mode in modes_of(variant):
                add(identifier, title, function(runs, mode, variant), mode, variant)
        if variant != "istio-adaptive":
            add("H10", "Long-lived connections limit adaptation", h10(runs, variant), "reuse vs bounded", variant)
            add("H21", "The native integration costs less CPU than the mesh", h21(runs, variant), "all", variant)
    for mode in modes_of("adaptive"):
        add("H9", "Per-request actuation recovers at least as fast as per-connection", h9(runs, mode), mode, "istio-adaptive vs adaptive")
    add("H8", "The same decisions give the same split through xDS", h8(runs), "bounded", "istio-adaptive vs adaptive")
    results.sort(key=lambda r: (int(r["id"][1:]), r["variant"], r["mode"]))
    return results


def after_reaction(run: dict) -> dict:
    """The run with each phase's summaries and SLO verdict taken without the
    phase's first seconds (analyze.REACTION_ALLOWANCE_S); runs analysed before
    that existed are unchanged."""
    phases = {name: {**p, **{k: p["after_reaction"][k] for k in ("all", "zones", "slo_pass")}} if "after_reaction" in p else p
              for name, p in run["phases"].items()}
    return {**run, "phases": phases}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("suite_dirs", nargs="+", help="analysed suites; the first receives the output unless --out is given")
    parser.add_argument("--out")
    parser.add_argument("--variant", action="append",
                        help="evaluate the per-variant hypotheses for this configuration instead of the adaptive ones; "
                             "the dev loop passes default to run every evaluator on its data (verdicts meaningless)")
    args = parser.parse_args()
    runs = [run for d in args.suite_dirs for run in load(Path(d))]
    # A run whose clocks ran at the wrong rate measured every duration wrong;
    # runs recorded before the check have no verdict on it.
    faulty = sorted(r["id"] for r in runs if r.get("clock_ok") is False)
    runs = [r for r in runs if r.get("clock_ok") is not False]
    factor = evaluate_factor(runs)
    runs = comparison_runs(runs)
    out = Path(args.out or args.suite_dirs[0])
    variants = args.variant or [v for v in ("adaptive", "istio-adaptive") if any(r["configuration"] == v for r in runs)]
    results = evaluate(runs, variants)
    # Supplementary verdicts (HYPOTHESES.md, "Verdict rule"): the same
    # criteria with each phase judged after the reaction allowance. Criteria
    # on recovery times, decisions, and eligibility do not change.
    later = {(r["id"], r["variant"], r["mode"]): r["verdict"] for r in evaluate([after_reaction(r) for r in runs], variants)}
    # Sensitivity to host speed: the same criteria on the runs
    # whose hosts stayed within the tolerance of the calibration. Flagged runs
    # stay in the main verdict: dropping them would keep only the runs from
    # steady spells, a selection of its own.
    drifted = sorted(str(r.get("id")) for r in runs if r.get("speed_ok") is False)
    unmeasured = sorted(str(r.get("id")) for r in runs if r.get("speed_ok") is None)
    steady_runs = [r for r in runs if r.get("speed_ok") is True]
    steady = {(r["id"], r["variant"], r["mode"]): r["verdict"] for r in evaluate(steady_runs, variants)}
    for r in results:
        r["verdict_after_reaction"] = later[(r["id"], r["variant"], r["mode"])]
        r["verdict_steady_hosts"] = steady.get((r["id"], r["variant"], r["mode"]))
    # H22-H35 have no supplementary verdicts (HYPOTHESES.md, "Verdict rule").
    results += [{**r, "verdict_after_reaction": None, "verdict_steady_hosts": None} for r in factor]
    lines = [f"Runs excluded for a clock rate fault: {len(faulty)}" + (f" {faulty}" if faulty else ""),
             "The host speeds below are those of the comparison part, the runs H1-H21 are judged on.",
             f"Runs with a host speed outside the tolerance, left out only of the steady-hosts verdict: {len(drifted)}"
             + (f" {drifted}" if drifted else ""),
             f"Runs without a host-speed measurement, also left out of it: {len(unmeasured)}" + (f" {unmeasured}" if unmeasured else ""),
             f"The steady-hosts verdict uses {len(steady_runs)} of {len(runs)} runs; in "
             f"{sum(r['roles']['busy'] in r.get('speed_unmeasured', []) for r in steady_runs)} of them the busy zone itself was never "
             "measured (busy in every phase; always-local configurations in delay, delay-steps, zone-failure).", "",
             "| ID | Hypothesis | Variant | Mode | Verdict | Verdict after reaction | Verdict on steady hosts | Evidence |",
             "|---|---|---|---|---|---|---|---|"]
    lines += [f"| {r['id']} | {r['title']} | {r['variant']} | {r['mode']} | **{r['verdict']}** | {r['verdict_after_reaction'] or '–'} "
              f"| {r['verdict_steady_hosts'] or '–'} | {r['evidence']} |" for r in results]
    (out / "hypotheses.md").write_text("\n".join(lines) + "\n")
    (out / "hypotheses.json").write_text(json.dumps(results, indent=2) + "\n")
    print("\n".join(f"{r['id']} [{r['variant']} {r['mode']}] {r['verdict']}" + (f" (after reaction: {r['verdict_after_reaction']})" if r["verdict_after_reaction"] else "")
                    + f": {r['evidence']}"
                    for r in results))


if __name__ == "__main__":
    main()
