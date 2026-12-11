"""Discover worker nodes and zones from node labels, and assign scenario roles."""
from __future__ import annotations

import re
from dataclasses import dataclass, field


@dataclass
class Worker:
    name: str
    zone: str
    region: str | None
    ip: str
    pod_cidrs: list[str]
    cpu_capacity: float


@dataclass
class Topology:
    workers: list[Worker]
    zones: list[str] = field(init=False)

    def __post_init__(self):
        self.zones = sorted({w.zone for w in self.workers})

    def nodes_in(self, zone: str) -> list[Worker]:
        return [w for w in self.workers if w.zone == zone]

    def roles(self, busy_index: int) -> dict[str, str]:
        """busy rotates through the zones; other1/other2 follow it cyclically.
        With symmetric scores the planner's lexical tie-break picks other1."""
        n = len(self.zones)
        roles = {"busy": self.zones[busy_index % n]}
        for i in range(1, n):
            roles[f"other{i}"] = self.zones[(busy_index + i) % n]
        return roles


def slug(value: str) -> str:
    return re.sub(r"[^a-z0-9-]+", "-", value.lower()).strip("-")


def cpu_quantity(value: str) -> float:
    return float(value[:-1]) / 1000 if value.endswith("m") else float(value)


def discover(kube, zone_label: str) -> Topology:
    workers = []
    for node in kube.json("get", "nodes")["items"]:
        labels = node["metadata"].get("labels", {})
        zone = labels.get(zone_label)
        taints = node["spec"].get("taints") or []
        control_plane = any(f"node-role.kubernetes.io/{role}" in labels for role in ("control-plane", "master"))
        if not zone or control_plane or any(t.get("effect") == "NoSchedule" for t in taints):
            continue
        ip = next(a["address"] for a in node["status"]["addresses"] if a["type"] == "InternalIP")
        workers.append(Worker(
            name=node["metadata"]["name"], zone=zone, region=labels.get("topology.kubernetes.io/region"), ip=ip,
            pod_cidrs=node["spec"].get("podCIDRs") or [], cpu_capacity=cpu_quantity(node["status"]["capacity"]["cpu"]),
        ))
    workers.sort(key=lambda w: (w.zone, w.name))
    return Topology(workers)
