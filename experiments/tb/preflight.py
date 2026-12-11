"""Environment checks. Run before installing and again before a suite."""
from __future__ import annotations

import json
import re
import subprocess
import time

from . import clock
from .profile import NAMESPACE, SYSTEM_NAMESPACE, Profile
from .topology import discover


class Report:
    def __init__(self):
        self.items = []

    def add(self, level: str, check: str, detail: str):
        self.items.append({"level": level, "check": check, "detail": detail})
        print(f"  [{level:4}] {check}: {detail}", flush=True)

    @property
    def failed(self) -> bool:
        return any(i["level"] == "FAIL" for i in self.items)


def minor(version: str) -> int:
    match = re.match(r"v?1\.(\d+)", version)
    return int(match.group(1)) if match else -1


def run(kube, profile: Profile, installed: bool) -> Report:
    report = Report()
    try:
        versions = json.loads(kube.out("version", "-o", "json", timeout=30))
    except Exception as error:
        report.add("FAIL", "cluster access", str(error))
        return report
    server, client = versions["serverVersion"]["gitVersion"], versions["clientVersion"]["gitVersion"]
    skew = abs(minor(server) - minor(client))
    report.add("OK" if skew <= 1 else "WARN", "kubectl version skew", f"client {client}, server {server}")
    if minor(server) < 33:
        report.add("FAIL", "Kubernetes version", "trafficDistribution PreferSameZone needs Kubernetes 1.33 or newer")

    topology = discover(kube, profile["zone_label"])
    zones = {zone: [w.name for w in topology.nodes_in(zone)] for zone in topology.zones}
    level = "OK" if len(zones) == 3 else ("WARN" if len(zones) >= 2 else "FAIL")
    report.add(level, "zones", f"{len(zones)} schedulable zones via {profile['zone_label']}: {zones}")
    for zone, nodes in zones.items():
        if len(nodes) != 1:
            report.add("WARN", "nodes per zone", f"{zone} has {len(nodes)} nodes; the analysis assumes node and zone locality coincide")
    capacities = sorted({w.cpu_capacity for w in topology.workers})
    report.add("OK" if len(capacities) == 1 else "WARN", "worker CPU capacity", f"{capacities} (cpu_scale {profile.cpu_scale()})")

    try:
        nodes = kube.raw("/apis/metrics.k8s.io/v1beta1/nodes", timeout=30)["items"]
        report.add("OK", "metrics API", f"{len(nodes)} node samples, window {nodes[0].get('window')}")
    except Exception as error:
        report.add("FAIL", "metrics API", f"metrics.k8s.io unavailable (install metrics-server): {error}")

    probe = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "preflight-prefer-zone", "namespace": "default"},
             "spec": {"trafficDistribution": "PreferSameZone", "ports": [{"port": 80}], "selector": {"app": "none"}}}
    result = kube.run("create", "--dry-run=server", "-o", "json", "-f", "-", input=json.dumps(probe), check=False)
    accepted = result.returncode == 0 and json.loads(result.stdout)["spec"].get("trafficDistribution") == "PreferSameZone"
    report.add("OK" if accepted else "FAIL", "PreferSameZone", "accepted by the API server" if accepted else result.stderr.strip()[:200])

    if profile["image_delivery"]["mode"] == "k3d-import":
        missing = [profile.image(c) for c in ("operator", "probe", "workload")
                   if subprocess.run(["docker", "image", "inspect", profile.image(c)], capture_output=True).returncode != 0]
        report.add("WARN" if missing else "OK", "local images", f"missing {missing}; run 'images'" if missing else "present")

    if not installed:
        check_clocks(report, None)
        return report

    operator = kube.run("-n", SYSTEM_NAMESPACE, "get", "deployment", "adaptive-locality-operator", "-o", "json", check=False)
    if operator.returncode != 0:
        report.add("FAIL", "operator", "not installed")
    else:
        status = json.loads(operator.stdout)["status"]
        ready = status.get("readyReplicas", 0)
        report.add("OK" if ready >= 1 else "FAIL", "operator", f"{ready} ready replica(s)")
    probes = kube.json("-n", SYSTEM_NAMESPACE, "get", "pods", "-l", "app.kubernetes.io/name=adaptive-locality-latency-probe")["items"]
    report.add("OK" if len(probes) >= len(topology.workers) else "FAIL", "latency probes", f"{len(probes)} pods for {len(topology.workers)} workers")

    policy = kube.run("-n", NAMESPACE, "get", "adaptivelocalitypolicy", "exp-adaptive", "-o", "json", check=False)
    if policy.returncode != 0:
        report.add("FAIL", "adaptive policy", "exp-adaptive policy missing; is the workload installed and the operator running?")
    else:
        conditions = {c["type"]: c["status"] for c in json.loads(policy.stdout).get("status", {}).get("conditions", [])}
        good = conditions.get("HintsApplied") == "True" and conditions.get("ObservationsAvailable") == "True"
        report.add("OK" if good else "WARN", "adaptive policy", f"conditions {conditions}")
    slices = kube.json("-n", NAMESPACE, "get", "endpointslices", "-l", "kubernetes.io/service-name=exp-adaptive")["items"]
    hinted = [e for s in slices for e in s.get("endpoints") or [] if (e.get("hints") or {}).get("forZones")]
    total = sum(len(s.get("endpoints") or []) for s in slices)
    report.add("OK" if total and len(hinted) == total else "FAIL", "adaptive hints", f"{len(hinted)}/{total} endpoints carry hints")

    tools = kube.json("-n", NAMESPACE, "get", "pods", "-l", "app.kubernetes.io/name=exp-node-tools")["items"]
    modes, offsets = {}, {}
    for pod in tools:
        name, node = pod["metadata"]["name"], pod["spec"]["nodeName"]
        mode = kube.exec(NAMESPACE, name, ["sh", "-c", "wget -qO- -T 3 http://127.0.0.1:10249/proxyMode 2>/dev/null || echo unavailable"], check=False)
        modes[node] = mode.stdout.strip() or "unavailable"
        before = time.time() * 1000
        remote = kube.exec(NAMESPACE, name, ["loadgen", "-now"], check=False).stdout.strip()
        after = time.time() * 1000
        if remote:
            offsets[node] = round(float(remote) - (before + after) / 2)
        netem = kube.exec(NAMESPACE, name, ["tc", "qdisc", "show"], check=False)
        if netem.returncode != 0:
            report.add("FAIL", "tc netem", f"{node}: {netem.stderr.strip()[:200]}")
    report.add("OK" if all(m in ("iptables", "ipvs", "nftables") for m in modes.values()) else "WARN", "kube-proxy mode", str(modes))
    spread = (max(offsets.values()) - min(offsets.values())) if offsets else None
    report.add("OK" if spread is not None and spread < 50 else "WARN", "node clock offsets (ms, incl. exec latency)", f"{offsets}; spread {spread}")
    check_clocks(report, kube)
    return report


def check_clocks(report: Report, kube, seconds: float = 20):
    """Clock rate of the harness host and, once installed, of every node: a
    time-sync fault that slows the monotonic clock scales every measured
    duration. Each run records the same check over its length."""
    nodes_before = clock.node_states(kube) if kube else {}
    host_before = clock.host_state()
    time.sleep(seconds)
    nodes_after = clock.node_states(kube) if kube else {}
    result = clock.summary(nodes_before, nodes_after, host_before, clock.host_state())
    sound = result["ok"] if kube else result["host_ratio"] is not None and abs(result["host_ratio"] - 1) <= clock.TOLERANCE
    report.add("OK" if sound else "FAIL", "clock rate (monotonic/raw)",
               f"host {result['host_ratio']:.5f}; nodes {({n: (round(v['ratio'], 5), v['tick']) for n, v in result['nodes'].items()})}"
               + ("" if sound else f"; rate or tick outside ±{clock.TOLERANCE} of nominal ({clock.NOMINAL_TICK}): a time-sync fault"))
