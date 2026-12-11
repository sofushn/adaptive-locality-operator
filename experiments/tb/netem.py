"""Inter-zone delay injection with tc netem, run from the node-tools DaemonSet.

Each node gets a prio root qdisc; every distinct delay value is one netem band,
and u32 filters send traffic for a peer node's InternalIP and pod CIDRs to that
band. Overlay traffic (outer destination = node IP) and routed pod traffic
(destination = pod IP) are both covered. Delays are one-way on the sending node,
so a symmetric delay adds twice the value to the round trip.
"""
from __future__ import annotations

from .profile import NAMESPACE
from .topology import Topology

REPLACEABLE_ROOTS = ("noqueue", "pfifo_fast", "fq_codel", "mq", "fq ", "prio 1:")


class Netem:
    def __init__(self, kube, topology: Topology):
        self.kube = kube
        self.topology = topology
        pods = kube.json("get", "pods", "-n", NAMESPACE, "-l", "app.kubernetes.io/name=exp-node-tools")["items"]
        self.tools = {p["spec"]["nodeName"]: p["metadata"]["name"] for p in pods if p["status"].get("phase") == "Running"}
        missing = [w.name for w in topology.workers if w.name not in self.tools]
        if missing:
            raise RuntimeError(f"node-tools is not running on {missing}")
        self.interfaces: dict[str, str] = {}

    def sh(self, node: str, script: str, check: bool = True) -> str:
        return self.kube.exec(NAMESPACE, self.tools[node], ["sh", "-c", script], check=check).stdout

    def interface(self, node: str) -> str:
        if node not in self.interfaces:
            peer = next(w.ip for w in self.topology.workers if w.name != node)
            route = self.sh(node, f"ip -o route get {peer}").split()
            self.interfaces[node] = route[route.index("dev") + 1]
        return self.interfaces[node]

    def root_qdisc(self, node: str) -> str:
        return self.sh(node, f"tc qdisc show dev {self.interface(node)} root").strip()

    def apply_node(self, node: str, delays: dict[str, float]):
        """delays maps peer node name -> one-way delay in ms (0 or absent: none)."""
        device = self.interface(node)
        root = self.root_qdisc(node)
        if root and not any(f"qdisc {kind}" in root for kind in REPLACEABLE_ROOTS):
            raise RuntimeError(f"{node} {device} has an unexpected root qdisc; refusing to replace it: {root}")
        commands = []
        if "qdisc prio 1:" in root:
            commands.append(f"tc qdisc del dev {device} root")
        values = sorted({round(v, 3) for v in delays.values() if v > 0})
        if values:
            bands = 3 + len(values)
            commands.append(f"tc qdisc add dev {device} root handle 1: prio bands {bands} priomap {' '.join(['1'] * 16)}")
            for i, value in enumerate(values):
                band = 4 + i
                commands.append(f"tc qdisc add dev {device} parent 1:{band} handle {band}0: netem delay {value}ms limit 100000")
            workers = {w.name: w for w in self.topology.workers}
            for peer, value in sorted(delays.items()):
                if value <= 0:
                    continue
                band = 4 + values.index(round(value, 3))
                for destination in [f"{workers[peer].ip}/32", *workers[peer].pod_cidrs]:
                    if ":" not in destination:
                        commands.append(f"tc filter add dev {device} protocol ip parent 1: prio 1 u32 match ip dst {destination} flowid 1:{band}")
        if commands:
            self.sh(node, " && ".join(commands))

    def apply(self, one_way: dict[tuple[str, str], float], nodes: list[str] | None = None):
        """one_way maps (source zone, destination zone) -> delay in ms; nodes
        limits the change to those senders (e.g. a restarted node)."""
        for worker in self.topology.workers:
            if nodes is not None and worker.name not in nodes:
                continue
            delays = {}
            for peer in self.topology.workers:
                if peer.zone != worker.zone:
                    delays[peer.name] = one_way.get((worker.zone, peer.zone), 0.0)
            self.apply_node(worker.name, delays)

    def matrix(self, baseline_ms: float, extra: dict[frozenset, float] | None = None) -> dict[tuple[str, str], float]:
        """Symmetric baseline between every zone pair plus symmetric extras."""
        extra = extra or {}
        result = {}
        for a in self.topology.zones:
            for b in self.topology.zones:
                if a != b:
                    result[(a, b)] = baseline_ms + extra.get(frozenset((a, b)), 0.0)
        return result

    def describe(self) -> dict[str, str]:
        return {w.name: self.sh(w.name, f"tc qdisc show dev {self.interface(w.name)}; tc filter show dev {self.interface(w.name)}", check=False)
                for w in self.topology.workers}
