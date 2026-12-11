#!/bin/sh
# The campaign: rounds of suites/campaign.json, one after the other, on the
# first UCloud cluster (profiles/ruc.json) or, with CLUSTER=ruc2, on the second
# (profiles/ruc2.json). Each round: a calibration without warnings (up to five
# attempts, then a ten-minute wait, at most twelve times), the round's runs
# twice (the second pass retries failed runs; completed runs are skipped), the
# analysis, then round.done. A round with round.done is skipped, and an
# unfinished round resumes with the calibration it started with. The file
# results/<cluster>/campaign/PAUSE stops the chain before the next round. Before
# the first round it installs the workload, calibrates (the check compares
# each run's host speed with the calibration) and runs both checks,
# suites/check.json (analysis/check.py) and suites/manipulation-check.json
# (analysis/manipulation_check.py), and stops if either fails. A check that
# fails only on host speed is kept and run again on a new calibration, up to
# three times in all.
# Results: results/<cluster>/campaign/round-<n>/ (about 26 h per round).
# Usage, on the cluster's control plane, from the repository root:
#   [CLUSTER=ruc2] experiments/ucloud/campaign.sh [first round [last round]]   (default ruc, 1 12)
set -eu
cd "$(dirname "$0")/.."
cluster=${CLUSTER:-ruc}
tb() { python3 testbed.py -p "profiles/$cluster.json" "$@"; }
# A calibration without warnings, as described above; $1 names what it is for.
calibrate() {
  tries=0
  while :; do
    tries=$((tries + 1))
    out=$(tb calibrate 2>&1) || true
    echo "$out"
    echo "$out" | grep -q "saved " && ! echo "$out" | grep -q WARNING && return
    if [ "$tries" -ge 60 ]; then
      echo "CALIBRATION-FAILED $1: no calibration without warnings in $tries attempts"
      exit 1
    fi
    if [ $((tries % 5)) -eq 0 ]; then
      echo "calibration has warnings after $tries attempts (hosts changing speed); waiting 10 minutes"
      sleep 600
    else
      echo "calibration has warnings; retrying ($tries)"
    fi
  done
}
round=${1:-1}
last=${2:-12}
results=results/$cluster/campaign
check=$results/check
# A failed check from an earlier start is kept; an interrupted one is not.
if [ ! -f "$check/check.done" ]; then
  if [ -f "$check/manipulation.txt" ]; then mv "$check" "$check.failed-$(date -u +%Y%m%dT%H%M%SZ)"; else rm -rf "$check"; fi
fi
attempt=0
while [ ! -f "$check/check.done" ]; do
  attempt=$((attempt + 1))
  tb install --workload-only
  calibrate "check"
  tb run suites/check.json --results "$check/routing"
  python3 analysis/analyze.py "$check/routing" >/dev/null
  python3 analysis/check.py "$check/routing" | tee "$check/routing.txt"
  tb run suites/manipulation-check.json --results "$check/manipulation"
  python3 analysis/manipulation_check.py "$check/manipulation" | tee "$check/manipulation.txt"
  if grep -q " 0 failed expectations" "$check/routing.txt" && grep -q " 0 failed expectations" "$check/manipulation.txt"; then
    date -u +%FT%TZ > "$check/check.done"
    continue
  fi
  # A host that changed speed says nothing about the mechanisms: when every
  # failed expectation is the host speed, keep the attempt and run the
  # check again on a new calibration, at most three times.
  fails=$(cat "$check/routing.txt" "$check/manipulation.txt" | grep "^FAIL " || true)
  if [ "$attempt" -lt 3 ] && [ -n "$fails" ] && ! echo "$fails" | grep -qv " host speed within tolerance "; then
    kept=$check.failed-$(date -u +%Y%m%dT%H%M%SZ)
    mv "$check" "$kept"
    echo "the check failed only on host speed; kept in $kept, recalibrating and running it again (attempt $((attempt + 1)) of 3)"
  else
    echo "CHECK-FAILED: see $check/routing.txt and $check/manipulation.txt"
    exit 1
  fi
done
while [ "$round" -le "$last" ]; do
  dir=$results/round-$round
  if [ -f "$dir/round.done" ]; then
    round=$((round + 1))
    continue
  fi
  if [ -f "$results/PAUSE" ]; then
    echo "PAUSED before round $round"
    exit 0
  fi
  echo "== round $round ($dir) $(date -u +%FT%TZ)"
  if [ -f "$dir/calibration.json" ]; then
    echo "resuming round $round with its calibration"
    cp "$dir/calibration.json" ".state/$cluster/calibration.json"
  else
    calibrate "round $round"
  fi
  tb run suites/campaign.json --round "$round" || true
  tb run suites/campaign.json --round "$round" || true
  python3 analysis/analyze.py "$dir" || echo "analysis of round $round failed; the runs are recorded"
  tb run suites/campaign.json --round "$round" --dry-run | grep "suite campaign" > "$dir/round.done"
  echo "== round $round done $(date -u +%FT%TZ): $(cat "$dir/round.done")"
  round=$((round + 1))
done
