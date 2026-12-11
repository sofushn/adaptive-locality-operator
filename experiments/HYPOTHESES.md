# Hypotheses

The 35 hypotheses of the thesis, with the condition that decides each one.
The suite (`suites/campaign.json`) has two parts: H1–H21 belong to the
comparison part and H22–H35 to the factor part. `analysis/hypotheses.py`
evaluates all of them, H1–H21 on the runs of the comparison part.

## Terms

- **Busy zone:** the zone that receives the overload. It rotates through the
  three zones from round to round. `other1` and `other2` are the two others.
- **Objectives:** for every active source zone, at least 99 % successful calls
  and a p95 latency of at most 100 ms. A phase **passes** when every active
  source zone meets both.
- **Recovery time:** seconds from the start of a phase to the first of three
  consecutive 10 s windows that meet the objectives. A run that never recovers
  counts as the length of the phase when recovery times are compared.
- **Stable recovery time:** seconds to the first 10 s window from which every
  window to the end of the phase meets the objectives.
- **Cross-zone share:** successful calls answered in another zone, divided by
  all successful calls. It is the busy zone's share unless stated otherwise.
- **Return to locality:** the cross-zone share falls to at most 5 %.
- **Eligible zones:** the zones a source zone may send calls to, including
  every zone when routing falls back to cluster-wide routing.
- **Expansion and return decision:** the busy zone's first decision in a phase
  that adds a remote zone, and its first decision that removes it again.
- Phases are written as `scenario/phase`. Configurations are described in
  `tb/profile.py`, scenarios and connection modes in the suite files.

## Verdict rule

Every condition is judged in one round. A condition that compares
configurations uses their runs of the same round, and a round that lacks one of
those runs is not counted. The rounds give the verdict:

| Verdict | The condition holds in |
| --- | --- |
| supported | at least two thirds of the rounds |
| mixed | at least one third, but fewer than two thirds |
| not supported | fewer than one third |
| no data | no round had the runs the condition needs |

H1–H21 are judged separately for the connection modes `bounded` and `reuse`
where the condition allows it. H10 compares the modes and H21 combines them.
Except for H8–H10 and H18–H21, the same condition is also evaluated with
`istio-adaptive` in place of `adaptive`. H22–H35 are judged per mode where the
condition says so.

H1–H21 also receive two supplementary verdicts, which are reported next to the
primary one and never replace it:

- **Without the first 45 s:** the values of each phase (success, latency,
  cross-zone share) and whether it passes are calculated without its first
  45 s. Recovery times, decision changes and eligible zones stay on the full
  phase. The 45 s is the time the operator's signals need to react: 15 s
  Metrics Server resolution, a sample window of up to 20 s and two 5 s
  reconciliation intervals.
- **Steady hosts:** only runs whose hosts stayed within ±10 % of the speed
  measured in the calibration.

Runs with a clock fault are excluded from every verdict.

## Comparison part

### Policy response to load and latency

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H1 | `adaptive` stays local when the busy zone has headroom. | In `uneven/uneven`, the cross-zone share is at most 5 % and the phase passes. |
| H2 | `adaptive` excludes the already loaded remote zone while meeting the objectives. | In `remote-loaded/loaded`, the busy zone's eligible zones exclude `other1`, loaded to 80 %, from 60 s after the phase starts until it ends, and the phase passes. |
| H3 | `adaptive` avoids a remote zone whose latency rises. | In `delay/delayed`, the busy zone's eligible zones exclude the delayed zone from 60 s after the delay starts until the phase ends, and its p95 latency is below that of `default`. |
| H4 | `adaptive` trades zone distance against spare CPU, keeping overflow at a small RTT increase and moving it at a larger one. | `other1` is among the busy zone's eligible zones throughout `delay-steps/rtt-4`, and excluded from the end of `rtt-8` to the end of `rtt-16`. |
| H5 | The operator's decisions stay stable under constant demand. | In `transition/uneven`, the busy zone has at most two decision changes. |
| H6 | `adaptive` follows an overload that moves from zone to zone with stable decisions. | In each of `moving/hot-busy`, `moving/hot-other1` and `moving/hot-other2`, `adaptive` recovers within the phase and the overloaded zone has at most two decision changes. |
| H7 | `adaptive` returns to locality when demand rebalances. | In `transition/after`, the return to locality takes at most 150 s. |

### Connection lifetime and the limits of hints

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H8 | With `bounded` connections, the same decision rule produces similar traffic splits through the two data planes. | In `transition/uneven`, both in `bounded`, the cross-zone shares of `istio-adaptive` and `adaptive` differ by at most 10 percentage points. |
| H9 | Per-request routing recovers the objectives at least as fast as per-connection routing under the same decision rule. | In `transition/uneven`, the recovery time of `istio-adaptive` in `bounded` is at most that of `adaptive`, for each connection mode of `adaptive`. |
| H10 | Long-lived connections limit how much adaptation hints can achieve. | In `transition/uneven`, the cross-zone share of `adaptive` is at least 10 percentage points lower in `reuse` than in `bounded`, or its recovery is later in `reuse`. Here a run that never recovers is later than any run that does. |

### Comparison with native routing

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H11 | With balanced demand, `adaptive` is as local as `prefer-zone` without losing service quality. | In both `balanced/steady` and `transition/before`, the cross-zone share of `adaptive` over all source zones is at most 5 %, and `adaptive` passes whenever `prefer-zone` passes. |
| H12 | Under uneven demand above the busy zone's capacity, `adaptive` keeps the objectives with less cross-zone traffic than `default`, where `prefer-zone` fails them. | In `transition/uneven`, `adaptive` passes, `prefer-zone` does not, and the cross-zone share of `adaptive` over all source zones is below that of `default`. |
| H13 | Under gradually rising demand, `adaptive` expands before the busy zone saturates. | The busy zone's eligible zones include a remote zone before `ramp/ramp-105` starts, `adaptive` passes both `ramp-105` and `ramp-120`, and `prefer-zone` does not pass both. |
| H14 | `adaptive` relieves a zone with less capacity where routing unaware of that capacity does not. | In `capacity/high`, `adaptive` passes and neither `default` nor `prefer-zone` does. |

### Backend and zone failures

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H15 | Losing the local backend costs `adaptive` no more availability than native routing. | In `failure/outage`, success over all source zones for `adaptive` is at most 1 percentage point below that of `default`, and `adaptive` recovers within the phase. |
| H16 | An abrupt crash of the local backend costs `adaptive` no more availability than native routing. | As H15, in `crash/outage`. |
| H17 | When the zone taking overflow fails, `adaptive` recovers within the phase. | `adaptive` recovers within `zone-failure/zone-down`. |

### Comparison with Istio

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H18 | Istio's outlier detection recovers the objectives sooner under uneven overload than the operator. | In `transition/uneven`, the recovery time of `istio` is below that of `adaptive`. |
| H19 | Istio has a lower recovery time after zone loss than `adaptive` and `default`. | In `zone-failure/zone-down`, the recovery time of `istio` is below those of both `adaptive` and `default`. |
| H20 | Under uneven overload, `adaptive` keeps traffic more local than Istio's locality failover at similar availability. | In `transition/uneven`, the cross-zone share of `adaptive` over all source zones is below that of `istio`, and its success over all source zones is at most 1 percentage point lower. |
| H21 | The operator uses less routing CPU than Istio. | Over the round's runs of each configuration, mean CPU of the operator and probes in `adaptive` is below that of the Istio control plane and sidecars in `istio`. |

## Factor part

A decision or a return that never occurs in the phase does not meet the
condition.

### Signal period

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H22 | The operator's first expansion decision is later with a longer CPU signal period. | In `step/uneven`, the first expansion decision comes later with `adaptive-p30` than with `adaptive`, and later with `adaptive-p60` than with `adaptive-p30` (per mode). |
| H23 | With `bounded` connections, recovery follows the first expansion decision within 20 s. | In `step/uneven` with `bounded`, at each of the three periods the recovery time is at most 20 s after the first expansion decision. |
| H24 | A 60 s CPU signal period delays the first expansion decision on `ramp`. | On `ramp`, the first expansion decision comes later with `adaptive-p60` than with `adaptive` (per mode). |

### Connection lifetime in steps

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H25 | Traffic follows a hint change within one connection lifetime. | In `step/after`, at each of the ages 1, 5, 20 and 60 s, the cross-zone share falls to at most 10 % within the age plus 10 s of the return decision, and it takes longer at 60 s than at 5 s. |
| H26 | After a local backend returns, traffic comes home within one connection lifetime, and with unlimited reuse it does not. | In `failure/restored`, at each of the ages 1, 5, 20 and 60 s, the cross-zone share falls to at most 10 % within the age plus 20 s of the local endpoint rejoining the busy zone's hints, and with `reuse` it is at least 90 % in the last 60 s of the phase. |

### Istio's settings and per-request routing

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H27 | Measured by stable recovery, the operator restores the objectives before Istio's locality failover. | In `step/uneven`, the stable recovery time of `adaptive` is below that of `istio` (per mode). |
| H28 | With Istio's default ejection limit, locality failover does not act on three endpoints. | In `step/uneven`, the busy zone's sidecar ejects no endpoint during the phase with `istio-eject10`, and the phase does not pass. |
| H29 | Neither a 34 % nor a 67 % ejection limit makes the zone-loss phase pass. | In `zone-failure/zone-down`, the phase passes with neither `istio-eject34` nor `istio-eject67`. |
| H30 | Per-request routing returns traffic to locality within 15 s of the return decision in both connection modes. | In `step/after`, the cross-zone share of `istio-adaptive` falls to at most 10 % within 15 s of the return decision (per mode). |
| H31 | The two data planes have similar stable recovery times under the same decision rule. | In `step/uneven`, the stable recovery times of `istio-adaptive` and `adaptive` in the same mode differ by at most 10 s (per mode). |

### Load levels around the operator's limits

| ID | Hypothesis | Condition in one round |
| --- | --- | --- |
| H32 | `adaptive` avoids a loaded remote zone that is below its own expansion limit. | In `remote-loaded-65/loaded`, the busy zone's eligible zones exclude `other1`, loaded to 65 %, from 60 s after the phase starts until it ends, and the phase passes without its first 45 s (per mode). |
| H33 | `adaptive` returns to locality when the closing phase is longer than the return takes. | In `step/after`, the return to locality takes at most 150 s (per mode). |
| H34 | `adaptive` does not move load that it projects not to fit, even when the load would fit. | In `capacity-45/high`, the busy zone's eligible zones contain no remote zone at any time (per mode). |
| H35 | When the projection fits, `adaptive` expands a zone with half the capacity and restores the objectives. | In `capacity-25/high` with `bounded`, the first expansion decision comes within 45 s and the phase passes without its first 45 s. |

## When the rules were set

- The hypotheses H1–H21 were written before the comparison part's first round.
  H4 was written after one exploratory run, which counts in no verdict.
- The verdict rule was set on 2 December 2026, after rounds of the comparison
  part had been recorded. Before it, some conditions had to hold in every
  round and others compared means over the rounds. The thresholds inside the
  conditions did not change.
- H22–H35 were written on the same day, with the results of the comparison part
  known but before any run of the factor part.

The thesis discusses what this means for the results under data quality and in
the appendix on deviations.
