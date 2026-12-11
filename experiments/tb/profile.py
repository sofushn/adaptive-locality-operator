"""Environment profiles: everything that differs between k3d and the real cluster."""
from __future__ import annotations

import json
import subprocess
from pathlib import Path

EXPERIMENTS = Path(__file__).resolve().parent.parent
REPO = EXPERIMENTS.parent
NAMESPACE = "thesis-exp"
SYSTEM_NAMESPACE = "thesis-system"
MESH_NAMESPACE = "thesis-mesh"
TOPOLOGY_MODE = "adaptive-locality-operator.io/topology-mode"
# Ignored by Kubernetes; makes hint-aware data planes such as Cilium use the
# operator's hints. kube-proxy uses hints regardless.
ADAPTIVE_ANNOTATIONS = {TOPOLOGY_MODE: "Adaptive", "service.kubernetes.io/topology-mode": "Adaptive"}

# Routing configurations. All Services select the same backends; they differ
# only in how requests are routed.
CONFIGURATIONS = {
    # Native kube-proxy/EndpointSlice mechanisms.
    "default": {"service": "exp-default"},
    "prefer-zone": {"service": "exp-prefer-zone", "spec": {"trafficDistribution": "PreferSameZone"}},
    # Topology Aware Routing: the EndpointSlice controller hints endpoints to
    # zones in proportion to their allocatable CPU (not its use), and removes
    # the hints when it cannot (e.g. fewer endpoints than zones).
    "auto": {"service": "exp-auto", "annotations": {"service.kubernetes.io/topology-mode": "Auto"}},
    # With one node per zone, node-local is strict zone locality without fallback.
    "strict-local": {"service": "exp-strict-local", "spec": {"internalTrafficPolicy": "Local"}},
    # The operator.
    "adaptive": {"service": "exp-adaptive", "annotations": ADAPTIVE_ANNOTATIONS, "adaptive": True},
    # xDS: Envoy sidecars in the callers, configured by Istio.
    "istio": {"service": "exp-istio", "mesh": "istio"},
    # The operator's decisions applied through xDS: its hints become Istio
    # locality weights (tb/xds.py), so Envoy applies them per request.
    "istio-adaptive": {"service": "exp-istio-adaptive", "annotations": ADAPTIVE_ANNOTATIONS, "adaptive": True, "mesh": "istio", "xds": True},
    # The factor part (HYPOTHESES.md). The operator and
    # Service of adaptive with a longer Metrics Server period (the harness sets
    # it before the run), and Istio with a lower ejection limit: Istio's
    # default (10 %), one endpoint of three (34 %) and two (67 %).
    "adaptive-p30": {"service": "exp-adaptive", "annotations": ADAPTIVE_ANNOTATIONS, "adaptive": True, "metric_resolution_s": 30},
    "adaptive-p60": {"service": "exp-adaptive", "annotations": ADAPTIVE_ANNOTATIONS, "adaptive": True, "metric_resolution_s": 60},
    "istio-eject10": {"service": "exp-istio-eject10", "mesh": "istio", "max_ejection_percent": 10},
    "istio-eject34": {"service": "exp-istio-eject34", "mesh": "istio", "max_ejection_percent": 34},
    "istio-eject67": {"service": "exp-istio-eject67", "mesh": "istio", "max_ejection_percent": 67},
}
# k3s's packaged Metrics Server scrapes the kubelets every 15 s.
METRIC_RESOLUTION_S = 15


IMAGE_SOURCES = ["cmd", "internal", "go.mod", "go.sum", "Containerfile", "Containerfile.latency-probe", "Containerfile.workload"]


def git(*args: str) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], capture_output=True, text=True).stdout.strip()


def git_revision() -> str:
    """HEAD, recorded with results to identify the harness."""
    return git("rev-parse", "--short=12", "HEAD") + ("-dirty" if git("status", "--porcelain") else "")


def source_revision() -> str:
    """Last commit touching the image sources, so harness or docs commits do
    not change image tags."""
    revision = git("log", "-1", "--format=%h", "--abbrev=12", "--", *IMAGE_SOURCES)
    return revision + ("-dirty" if git("status", "--porcelain", "--", *IMAGE_SOURCES) else "")


class Profile:
    def __init__(self, path: str):
        self.path = Path(path).resolve()
        self.data = json.loads(self.path.read_text())
        self.name = self.data["name"]
        self.state = EXPERIMENTS / ".state" / self.name
        self.state.mkdir(parents=True, exist_ok=True)
        self.results = EXPERIMENTS / "results" / self.name

    def __getitem__(self, key):
        return self.data[key]

    def get(self, key, default=None):
        return self.data.get(key, default)

    def resolve(self, value: str | None) -> str | None:
        if not value:
            return value
        path = Path(value).expanduser()
        return str(path if path.is_absolute() else (EXPERIMENTS / path))

    def kubectl(self) -> str:
        configured = self.data.get("kubectl", "kubectl")
        return self.resolve(configured) if "/" in configured else configured

    def image(self, component: str) -> str:
        """Image references may contain {revision}, replaced by the source revision."""
        return self.data["images"][component].replace("{revision}", source_revision())

    def work_units(self, zone: str) -> int:
        """Per-request CPU work of a zone's backend: backend.work_units_by_zone
        equalises CPU time per request across hosts of different speed."""
        backend = self.data["backend"]
        return backend.get("work_units_by_zone", {}).get(zone, backend["work_units"])

    def cpu_scale(self) -> float:
        return float(self.data.get("cpu_scale", 1.0))
