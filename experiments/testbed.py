#!/usr/bin/env python3
"""Experiment testbed for the adaptive locality operator.

One tool drives the local k3d emulation and the real test cluster; everything
environment-specific lives in a profile (profiles/*.json). Typical sequence:

    python3 experiments/testbed.py -p experiments/profiles/k3d.json cluster-up   # k3d only
    python3 experiments/testbed.py -p PROFILE preflight
    python3 experiments/testbed.py -p PROFILE images
    python3 experiments/testbed.py -p PROFILE install
    python3 experiments/testbed.py -p PROFILE preflight --installed
    python3 experiments/testbed.py -p PROFILE calibrate
    python3 experiments/testbed.py -p PROFILE run experiments/suites/campaign.json
    python3 experiments/analysis/analyze.py experiments/results/PROFILE/campaign
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from tb import calibrate, install, preflight  # noqa: E402
from tb.kube import Kube  # noqa: E402
from tb.netem import Netem  # noqa: E402
from tb.profile import NAMESPACE, SYSTEM_NAMESPACE, Profile  # noqa: E402
from tb.run import SuiteRunner  # noqa: E402
from tb.topology import discover  # noqa: E402


def kube_for(profile: Profile) -> Kube:
    return Kube(profile.kubectl(), profile.resolve(profile.get("kubeconfig")), profile.get("context"))


def cluster_up(profile: Profile, _args):
    """k3d only: create the cluster and pin each node to its own CPUs."""
    k3d = profile["k3d"]
    existing = subprocess.run(["k3d", "cluster", "list", "-o", "json"], capture_output=True, text=True, check=True).stdout
    if not any(c["name"] == k3d["cluster"] for c in json.loads(existing)):
        # The positional name overrides the config's, so profiles can share a config.
        subprocess.run(["k3d", "cluster", "create", k3d["cluster"], "--config", profile.resolve(k3d["config"])], check=True)
    kubeconfig = Path(profile.resolve(profile["kubeconfig"]))
    kubeconfig.parent.mkdir(parents=True, exist_ok=True)
    kubeconfig.write_text(subprocess.run(["k3d", "kubeconfig", "get", k3d["cluster"]], capture_output=True, text=True, check=True).stdout)
    kubeconfig.chmod(0o600)
    for container, cpus in k3d["cpusets"].items():
        subprocess.run(["docker", "update", "--cpuset-cpus", cpus, container], check=True, capture_output=True)
        print(f"pinned {container} to CPUs {cpus}")
    print(f"kubeconfig: {kubeconfig}")


def cmd_label_nodes(profile: Profile, _args):
    """Apply profile["node_zones"] ({node: zone}) and optional profile["region"] labels."""
    kube = kube_for(profile)
    for node, zone in profile["node_zones"].items():
        labels = [f"{profile['zone_label']}={zone}"]
        if profile.get("region"):
            labels.append(f"topology.kubernetes.io/region={profile['region']}")
        kube.out("label", "node", node, "--overwrite", *labels)
        print(f"{node}: {' '.join(labels)}")


def cmd_preflight(profile: Profile, args):
    print(f"preflight for profile {profile.name}")
    report = preflight.run(kube_for(profile), profile, installed=args.installed)
    path = profile.state / "preflight.json"
    path.write_text(json.dumps(report.items, indent=2) + "\n")
    print(f"saved {path}")
    if report.failed:
        sys.exit(1)


def cmd_images(profile: Profile, _args):
    for component, tag in install.images(profile).items():
        print(f"{component}: {tag}")


def cmd_install(profile: Profile, args):
    kube = kube_for(profile)
    topology = discover(kube, profile["zone_label"])
    if not args.workload_only:
        install.operator(kube, profile)
        install.operator_settings(kube, profile)
        install.pin_infrastructure(kube, profile)
        if profile.get("istio", {}).get("enabled"):
            install.mesh(kube, profile)
    install.workload(kube, profile, topology)
    netem = Netem(kube, topology)
    netem.apply(netem.matrix(profile.get("baseline_delay_ms", 0.0)))
    print(f"applied baseline one-way inter-zone delay {profile.get('baseline_delay_ms', 0.0)} ms")


def cmd_netem(profile: Profile, args):
    kube = kube_for(profile)
    netem = Netem(kube, discover(kube, profile["zone_label"]))
    if args.action == "baseline":
        netem.apply(netem.matrix(profile.get("baseline_delay_ms", 0.0)))
    elif args.action == "clear":
        netem.apply(netem.matrix(0.0))
    for node, text in netem.describe().items():
        print(f"== {node}\n{text}")


def cmd_calibrate(profile: Profile, args):
    kube = kube_for(profile)
    topology = discover(kube, profile["zone_label"])
    if args.reanalyse:
        calibrate.reanalyse(profile, topology, Path(args.reanalyse))
        return
    calibrate.run(kube, profile, topology, step_seconds=args.step_seconds)


def cmd_run(profile: Profile, args):
    kube = kube_for(profile)
    suite = json.loads(Path(args.suite).read_text())
    directory = Path(args.results) if args.results else None
    runner = SuiteRunner(kube, profile, discover(kube, profile["zone_label"]), suite, directory, args.round)
    runner.run_all(only=args.only, max_runs=args.max_runs, dry_run=args.dry_run)


def cmd_status(profile: Profile, _args):
    kube = kube_for(profile)
    print(kube.out("get", "nodes", "-L", profile["zone_label"]))
    print(kube.out("-n", SYSTEM_NAMESPACE, "get", "pods", "-o", "wide"))
    print(kube.out("-n", NAMESPACE, "get", "pods,svc", "-o", "wide", check=False))


def cmd_uninstall(profile: Profile, _args):
    kube = kube_for(profile)
    try:
        netem = Netem(kube, discover(kube, profile["zone_label"]))
        netem.apply(netem.matrix(0.0))
    except Exception as error:
        print(f"could not clear netem: {error}")
    install.remove(kube)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-p", "--profile", required=True)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("cluster-up", help="k3d only: create the local cluster and pin CPUs").set_defaults(func=cluster_up)
    sub.add_parser("label-nodes", help="label nodes with zones from profile node_zones").set_defaults(func=cmd_label_nodes)
    check = sub.add_parser("preflight", help="check the cluster and tools")
    check.add_argument("--installed", action="store_true", help="also check the installed operator and workload")
    check.set_defaults(func=cmd_preflight)
    sub.add_parser("images", help="build and deliver the three images").set_defaults(func=cmd_images)
    setup = sub.add_parser("install", help="install the operator, workload, and baseline delays")
    setup.add_argument("--workload-only", action="store_true")
    setup.set_defaults(func=cmd_install)
    netem = sub.add_parser("netem", help="show, reset to baseline, or clear inter-zone delays")
    netem.add_argument("action", choices=["show", "baseline", "clear"])
    netem.set_defaults(func=cmd_netem)
    measure = sub.add_parser("calibrate", help="measure each zone's backend capacity")
    measure.add_argument("--step-seconds", type=int, default=30)
    measure.add_argument("--reanalyse", metavar="DIR", help="recompute a recorded calibration with the current rules and use it")
    measure.set_defaults(func=cmd_calibrate)
    suite = sub.add_parser("run", help="run (or resume) an experiment suite")
    suite.add_argument("suite", help="suite JSON, e.g. experiments/suites/campaign.json")
    suite.add_argument("--only", help="regular expression selecting run IDs")
    suite.add_argument("--max-runs", type=int)
    suite.add_argument("--round", type=int, help="run only this repetition, the busy zone rotating by round "
                       "(default results directory results/<profile>/<suite name>/round-<n>)")
    suite.add_argument("--results", help="results directory (default results/<profile>/<suite name>); rerunning with it resumes")
    suite.add_argument("--dry-run", action="store_true", help="print the pending runs and estimated time")
    suite.set_defaults(func=cmd_run)
    sub.add_parser("status").set_defaults(func=cmd_status)
    sub.add_parser("uninstall", help="remove the experiment namespace and delays (keeps the operator)").set_defaults(func=cmd_uninstall)
    args = parser.parse_args()
    args.func(Profile(args.profile), args)


if __name__ == "__main__":
    main()
