"""The istio-adaptive comparison system: the adaptive operator's decisions
applied through xDS instead of kube-proxy.

The operator plans for exp-istio-adaptive exactly as for exp-adaptive and
writes EndpointSlice hints, which Envoy ignores. This loop turns those hints
into Istio locality weights, so the same decisions reach the callers' sidecars
and are applied per request rather than per connection. It runs in the
harness, outside the operator's hint-only boundary, and only during
istio-adaptive runs.
"""
from __future__ import annotations

import json
import threading
import time
from collections import Counter
from pathlib import Path

from .observe import compact_slices
from .profile import NAMESPACE
from .topology import Topology


def weights(endpoints: list[dict], zones: list[str]) -> dict[str, dict[str, int]]:
    """Per source zone, the share of calls per destination zone that kube-proxy
    gives the same hints: an even split over the ready endpoints hinted for the
    zone, or over all ready endpoints when one lacks hints or none is hinted for
    the zone. Shares are whole percentages that sum to 100, as Istio requires."""
    ready = [e for e in endpoints if e["ready"] is not False and e["terminating"] is not True]
    result = {}
    for source in zones:
        chosen = [e for e in ready if source in e["hints"]]
        if not chosen or any(not e["hints"] for e in ready):
            chosen = ready
        if not chosen:
            continue
        exact = {zone: 100 * n / len(chosen) for zone, n in Counter(e["zone"] for e in chosen).items()}
        shares = {zone: int(value) for zone, value in exact.items()}
        # Largest remainders take the leftover points.
        for zone in sorted(exact, key=lambda z: (shares[z] - exact[z], z))[:100 - sum(shares.values())]:
            shares[zone] += 1
        result[source] = dict(sorted(shares.items()))
    return result


def destination_rule(service: str, distribute: list[dict]) -> dict:
    host = f"{service}.{NAMESPACE}.svc.cluster.local"
    # Istio's locality settings take effect only with outlier detection; the
    # threshold, as in Istio's locality-weight example, is high enough that it
    # does not eject, so routing follows the weights alone.
    return {"apiVersion": "networking.istio.io/v1", "kind": "DestinationRule", "metadata": {"name": service, "namespace": NAMESPACE},
            "spec": {"host": host, "trafficPolicy": {
                "loadBalancer": {"simple": "LEAST_REQUEST", "localityLbSetting": {"enabled": True, "distribute": distribute}},
                "outlierDetection": {"consecutive5xxErrors": 100, "interval": "1s", "baseEjectionTime": "1m"}}}}


class Translator(threading.Thread):
    """Polls the Service's hints and rewrites its DestinationRule when they change."""

    def __init__(self, kube, topology: Topology, service: str, path: Path, interval: float = 1.0):
        super().__init__(daemon=True)
        if any(not w.region for w in topology.workers):
            raise ValueError("istio-adaptive needs topology.kubernetes.io/region labels on the workers")
        self.kube, self.service, self.path, self.interval = kube, service, path, interval
        self.localities = {w.zone: f"{w.region}/{w.zone}/*" for w in topology.workers}
        self.applied = None
        self.writes = self.errors = 0
        self.stopping = threading.Event()

    def sync(self):
        slices = self.kube.json("get", "endpointslices", "-n", NAMESPACE, "-l", f"kubernetes.io/service-name={self.service}", timeout=20)
        plan = weights(compact_slices(slices["items"]), sorted(self.localities))
        if plan == self.applied:
            return
        distribute = [{"from": self.localities[source], "to": {self.localities[zone]: share for zone, share in to.items()}}
                      for source, to in plan.items()]
        self.kube.apply([destination_rule(self.service, distribute)])
        self.applied = plan
        self.writes += 1
        with self.path.open("a") as output:
            output.write(json.dumps({"local_ms": round(time.time() * 1000), "weights": plan}) + "\n")

    def run(self):
        while not self.stopping.wait(self.interval):
            try:
                self.sync()
            except Exception:  # Keep translating; failures are counted in run.json.
                self.errors += 1

    def stop(self):
        self.stopping.set()
        self.join(timeout=30)
