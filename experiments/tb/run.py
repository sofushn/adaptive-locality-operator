"""Run an experiment suite.

Every (repetition, scenario, configuration, connection mode) combination runs
once. Order is shuffled within each repetition (seeded) to counterbalance
drift, and the overloaded zone rotates between repetitions. A round is one
repetition run on its own, with the ID, order and busy zone it has in the
whole suite. Completed runs are skipped, so an interrupted suite resumes where
it stopped.
"""
from __future__ import annotations

import calendar
import json
import random
import re
import shutil
import statistics
import subprocess
import time
import traceback
from dataclasses import asdict, dataclass
from pathlib import Path

from .kube import KubeError
from .load import Callers
from .netem import Netem
from .observe import Observer, operator_metrics, parse_duration
from . import clock, install, manifests, xds
from .profile import CONFIGURATIONS, MESH_NAMESPACE, METRIC_RESOLUTION_S, NAMESPACE, SYSTEM_NAMESPACE, Profile, git_revision
from .topology import Topology, discover, slug


@dataclass
class RunSpec:
    id: str
    repetition: int
    scenario: str
    configuration: str
    mode: str
    busy_index: int


def plan(suite: dict, topology: Topology, round: int | None = None) -> list[RunSpec]:
    rng = random.Random(suite.get("seed", 1))
    runs = []
    for repetition in range(1, (round or suite["repetitions"]) + 1):
        busy = (repetition - 1) % len(topology.zones) if suite.get("rotate_busy_zone", True) else 0
        # A configuration may restrict its connection modes, e.g. per-request
        # balancing makes connection lifetime irrelevant to routing.
        modes = suite.get("modes_by_configuration", {})
        # A suite with a matrix runs only the combinations one of its blocks
        # names, so separate experiments share one shuffled order without
        # running the whole cross product.
        blocks = suite.get("matrix")
        combinations = [(s, c, m) for s in suite["scenarios"] for c in suite["configurations"]
                        for m in suite["connection_modes"] if m in modes.get(c, suite["connection_modes"])
                        and (not blocks or any(s in b["scenarios"] and c in b["configurations"] and m in b["modes"] for b in blocks))]
        rng.shuffle(combinations)
        runs += [RunSpec(f"r{repetition}-{s}-{c}-{m}", repetition, s, c, m, busy) for s, c, m in combinations]
    return [r for r in runs if round is None or r.repetition == round]


def unsupported(configurations: list[str], dataplane: str, istio: bool) -> dict[str, str]:
    """Configurations a cluster cannot run, with the reason. Every cluster runs
    the same suite and skips these, so results compare directly."""
    reasons = {}
    for name in configurations:
        needed = CONFIGURATIONS[name].get("dataplane", "kube-proxy")
        if needed != dataplane:
            reasons[name] = f"needs the {needed} data plane; the profile has {dataplane}"
        elif CONFIGURATIONS[name].get("mesh") and not istio:
            reasons[name] = "Istio is not enabled in the profile"
    return reasons


NODE_ACTIONS = ("stop_nodes", "start_nodes")
# Deployments whose loss would be measured instead of the routing when their
# node fails: the operator, its CPU and DNS sources, and the xDS control planes.
INFRASTRUCTURE = {SYSTEM_NAMESPACE: ("adaptive-locality-operator",), "kube-system": ("coredns", "metrics-server"),
                  "istio-system": ("istiod",)}


def unsupported_scenarios(scenarios: dict, node_control: dict | None) -> dict[str, str]:
    return {name: "the profile has no node_control commands to stop and start nodes" for name, scenario in scenarios.items()
            if not node_control and any(e["action"] in NODE_ACTIONS for e in scenario.get("events", []))}


def node_ready(node: dict) -> bool:
    """Ready, and the node controller has removed its unreachable/not-ready taints."""
    ready = any(c["type"] == "Ready" and c["status"] == "True" for c in node["status"].get("conditions", []))
    tainted = any(t["key"] in ("node.kubernetes.io/unreachable", "node.kubernetes.io/not-ready") for t in node["spec"].get("taints") or [])
    return ready and not tainted


def scenario_seconds(scenario: dict) -> float:
    return sum(p["seconds"] for p in scenario["phases"])


def phase_rates(phase: dict, roles: dict[str, str], capacity: dict[str, float]) -> dict[str, float]:
    """Loads are fractions of each zone's measured capacity, keyed by role
    (busy, other1, other2) with "other" as the default for other roles."""
    rates = {}
    for role, zone in roles.items():
        load = phase["load"]
        factor = load[role] if role in load else load["other"]
        rates[zone] = round(factor * capacity[zone], 3)
    return rates


def log(message: str, path: Path | None = None):
    line = f"{time.strftime('%H:%M:%S')} {message}"
    print(line, flush=True)
    if path:
        with path.open("a") as handle:
            handle.write(line + "\n")


class SuiteRunner:
    def __init__(self, kube, profile: Profile, topology: Topology, suite: dict, directory: Path | None = None,
                 round: int | None = None):
        self.kube, self.profile, self.topology, self.suite, self.round = kube, profile, topology, suite, round
        self.directory = directory or profile.results / suite["name"] / (f"round-{round}" if round else "")
        self.directory.mkdir(parents=True, exist_ok=True)
        self.progress = self.directory / "progress.log"
        # A suite interrupted during a zone failure leaves its nodes frozen.
        self.recover_nodes()
        topology = self.topology
        calibration = json.loads((profile.state / "calibration.json").read_text())
        self.capacity = {z: float(calibration["zones"][z]["capacity_rps"]) for z in topology.zones}
        self.calibration = calibration
        self.callers = Callers(kube, topology)
        self.mesh_callers = Callers(kube, topology, MESH_NAMESPACE) if profile.get("istio", {}).get("enabled") else None
        self.netem = Netem(kube, topology)
        self.dataplane = profile.get("dataplane", "kube-proxy")
        unknown = [c for c in suite["configurations"] if c not in CONFIGURATIONS]
        if unknown:
            raise ValueError(f"unknown configurations {unknown}; known: {sorted(CONFIGURATIONS)}")
        self.skipped = unsupported(suite["configurations"], self.dataplane, self.mesh_callers is not None)
        self.skipped_scenarios = unsupported_scenarios(suite["scenarios"], profile.get("node_control"))
        self.baseline = float(profile.get("baseline_delay_ms", 0.0))
        self.translator = None
        # Only a suite that varies the Metrics Server period touches Metrics Server.
        self.sets_resolution = any("metric_resolution_s" in CONFIGURATIONS[c] for c in suite["configurations"])

    # -- helpers ---------------------------------------------------------------
    def ready_endpoints(self, service: str) -> int:
        slices = self.kube.json("get", "endpointslices", "-n", NAMESPACE, "-l", f"kubernetes.io/service-name={service}")["items"]
        return sum(1 for s in slices for e in s.get("endpoints") or [] if (e.get("conditions") or {}).get("ready"))

    def hinted(self, service: str) -> bool:
        """Every endpoint of the Service carries zone hints."""
        slices = self.kube.json("get", "endpointslices", "-n", NAMESPACE, "-l", f"kubernetes.io/service-name={service}")["items"]
        endpoints = [e for s in slices for e in s.get("endpoints") or []]
        return bool(endpoints) and all((e.get("hints") or {}).get("forZones") for e in endpoints)

    def resync_native_hints(self, service: str, run_id: str) -> bool:
        """Topology Aware Routing (Auto) computes hints when the EndpointSlice
        controller syncs the Service. In 20 of 66 auto runs of the 2026-11-14
        campaign the hints were already absent at the start, and 19 of them
        measured cluster-wide routing. Any Service update queues a sync: touch an annotation
        and wait for the hints. Returns whether they are present."""
        if self.hinted(service):
            return True
        self.kube.out("-n", NAMESPACE, "annotate", "service", service, "--overwrite", f"experiments.thesis/resync={run_id}")
        try:
            self.kube.wait_for(lambda: self.hinted(service), 60, what=f"Topology Aware Routing hints on {service}")
        except KubeError as error:
            log(f"{run_id}: {error}; running without native hints", self.progress)
            return False
        return True

    def set_work_units(self, zone: str, units: int):
        """Per-request CPU work of a zone's backend; a change rolls the backend.
        Patching the current value changes nothing."""
        patch = [{"op": "replace", "path": "/spec/template/spec/containers/0/args", "value": ["--work-units", str(units)]}]
        self.kube.out("-n", NAMESPACE, "patch", f"deployment/backend-{slug(zone)}", "--type=json", "-p", json.dumps(patch))

    def set_metric_resolution(self, seconds: int):
        """How often Metrics Server scrapes the kubelets. A node's CPU sample
        is the average between two scrapes, so this is both the sample's
        window and how often the operator gets a new one. A change restarts
        Metrics Server, which serves samples again after two scrapes."""
        deployment = self.kube.json("-n", "kube-system", "get", "deployment", "metrics-server")
        args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
        wanted = f"--metric-resolution={seconds}s"
        if wanted in args:
            return
        log(f"setting the Metrics Server period to {seconds} s", self.progress)
        patch = [{"op": "replace", "path": "/spec/template/spec/containers/0/args",
                  "value": [a for a in args if not a.startswith("--metric-resolution")] + [wanted]}]
        self.kube.out("-n", "kube-system", "patch", "deployment", "metrics-server", "--type=json", "-p", json.dumps(patch))
        self.kube.out("-n", "kube-system", "rollout", "status", "deployment/metrics-server", "--timeout=180s", timeout=200)
        workers = {w.name for w in self.topology.workers}

        def sampled():
            result = self.kube.run("get", "--raw", "/apis/metrics.k8s.io/v1beta1/nodes", check=False, timeout=30)
            return result.returncode == 0 and workers <= {
                s["metadata"]["name"] for s in json.loads(result.stdout)["items"] if seconds / 2 < parse_duration(s["window"]) < 2 * seconds}
        self.kube.wait_for(sampled, 120 + 4 * seconds, interval=3, what=f"CPU samples with a {seconds} s window")

    def node_command(self, which: str, node: str):
        for command in self.profile["node_control"][which]:
            subprocess.run([part.replace("{node}", node) for part in command], check=True, capture_output=True, timeout=120)

    def nodes_ready(self, names) -> bool:
        nodes = {n["metadata"]["name"]: n for n in self.kube.json("get", "nodes")["items"]}
        return all(name in nodes and node_ready(nodes[name]) for name in names)

    def rediscover(self):
        """Topology after nodes restarted; the delays filter on node IPs and pod CIDRs."""
        topology = discover(self.kube, self.profile["zone_label"])
        before = {w.name: (w.ip, w.pod_cidrs) for w in self.topology.workers}
        changed = before != {w.name: (w.ip, w.pod_cidrs) for w in topology.workers}
        self.topology, self.netem = topology, Netem(self.kube, topology)
        return changed

    def recover_nodes(self) -> bool:
        """Resume any worker that is not Ready (after a zone failure, or a run
        interrupted while one was frozen) and wait for it and its pods."""
        # From the labels, not the topology: discovery skips a failed node.
        workers = [n for n in self.kube.json("get", "nodes")["items"] if self.profile["zone_label"] in n["metadata"].get("labels", {})
                   and "node-role.kubernetes.io/control-plane" not in n["metadata"]["labels"]]
        down = [n["metadata"]["name"] for n in workers if not node_ready(n)]
        if not down:
            return False
        if not self.profile.get("node_control"):
            raise RuntimeError(f"workers not Ready: {down}")
        for node in down:
            log(f"resuming {node}", self.progress)
            self.node_command("start", node)
        self.kube.wait_for(lambda: self.nodes_ready(n["metadata"]["name"] for n in workers), 300, interval=5, what="all workers Ready")
        for namespace in (SYSTEM_NAMESPACE, NAMESPACE, "kube-system"):
            for daemonset in self.kube.json("-n", namespace, "get", "daemonsets")["items"]:
                self.kube.out("-n", namespace, "rollout", "status", f"daemonset/{daemonset['metadata']['name']}", "--timeout=300s", timeout=320)
        for namespace in [NAMESPACE] + ([MESH_NAMESPACE] if self.profile.get("istio", {}).get("enabled") else []):
            self.kube.out("-n", namespace, "wait", "--for=condition=Ready", "pods", "--all", "--timeout=300s", timeout=320)
        self.rediscover()
        return True

    def check_isolation(self, zone: str):
        """Refuse to fail a zone that runs routing infrastructure."""
        nodes, found = {w.name for w in self.topology.nodes_in(zone)}, []
        for namespace, names in INFRASTRUCTURE.items():
            result = self.kube.run("-n", namespace, "get", "pods", "-o", "json", check=False, timeout=30)
            pods = json.loads(result.stdout)["items"] if result.returncode == 0 else []
            found += [f"{namespace}/{p['metadata']['name']}" for p in pods
                      if p["spec"].get("nodeName") in nodes and any(p["metadata"]["name"].startswith(f"{n}-") for n in names)]
        if found:
            raise RuntimeError(f"{zone} runs {found}; set infrastructure_on_control_plane in the profile and rerun install")

    def restore(self):
        self.recover_nodes()
        self.netem.apply(self.netem.matrix(self.baseline))
        # A run interrupted during `crash` leaves its backend crash-looping; a
        # new Pod starts without the fault marker.
        selector = ",".join(f"{k}={v}" for k, v in manifests.BACKEND_LABELS.items())
        for pod in self.kube.json("-n", NAMESPACE, "get", "pods", "-l", selector)["items"]:
            if any(s["name"] == "backend" and s.get("restartCount") for s in pod["status"].get("containerStatuses") or []):
                self.kube.out("-n", NAMESPACE, "delete", "pod", pod["metadata"]["name"], "--wait=false")
        for zone in self.topology.zones:
            self.set_work_units(zone, self.profile.work_units(zone))
            self.kube.out("-n", NAMESPACE, "scale", f"deployment/backend-{slug(zone)}", "--replicas=1")
        for zone in self.topology.zones:
            self.kube.out("-n", NAMESPACE, "rollout", "status", f"deployment/backend-{slug(zone)}", "--timeout=180s", timeout=200)

    def stop_translator(self) -> dict | None:
        if not self.translator:
            return None
        self.translator.stop()
        counts = {"writes": self.translator.writes, "errors": self.translator.errors}
        self.translator = None
        return counts

    def callers_for(self, configuration: str) -> Callers:
        return self.mesh_callers if CONFIGURATIONS[configuration].get("mesh") else self.callers

    def prepare(self, spec: RunSpec, service: str):
        self.recover_nodes()
        roles = self.topology.roles(spec.busy_index)
        for event in self.suite["scenarios"][spec.scenario].get("events", []):
            if event["action"] == "stop_nodes":
                self.check_isolation(roles[event["role"]])
        for callers in filter(None, (self.callers, self.mesh_callers)):
            callers.stop_all()
        stopped = time.time()
        self.restore()
        zones = len(self.topology.zones)
        self.kube.wait_for(lambda: self.ready_endpoints(service) == zones, 120, what=f"{zones} ready endpoints for {service}")
        configuration = CONFIGURATIONS[spec.configuration]
        resolution = configuration.get("metric_resolution_s", METRIC_RESOLUTION_S)
        if self.sets_resolution:
            self.set_metric_resolution(resolution)
        native_hints = None
        if configuration.get("annotations", {}).get("service.kubernetes.io/topology-mode") == "Auto":
            native_hints = self.resync_native_hints(service, spec.id)
        if configuration.get("adaptive"):
            # Metrics Server averages node CPU over a window ending at the
            # sample's timestamp, so right after a run the samples still show
            # its load. Wait until every worker's window starts after the
            # callers stopped, so the fresh evaluation below does not plan on
            # the previous run's load. Sample and status times are
            # the cluster's clock, stopped and deleted the harness host's.
            workers = {w.name for w in self.topology.workers}
            cluster_s = statistics.median(self.callers.clock_offset_ms(z)[0] for z in self.callers.pods) / 1000

            def idle_samples():
                samples = self.kube.raw("/apis/metrics.k8s.io/v1beta1/nodes", timeout=30)["items"]
                starts = {s["metadata"]["name"]: calendar.timegm(time.strptime(s["timestamp"], "%Y-%m-%dT%H:%M:%SZ"))
                          - parse_duration(s["window"]) for s in samples}
                return all(starts.get(name, 0) >= stopped + cluster_s for name in workers)
            # Such a sample exists two periods after the callers stopped at the latest.
            self.kube.wait_for(idle_samples, max(120, 60 + 3 * resolution), interval=3, what="CPU samples taken after the previous run's load")
            # Start every adaptive run without retained decisions or timers.
            deleted = time.time()
            self.kube.run("-n", NAMESPACE, "delete", "adaptivelocalitypolicy", service, "--ignore-not-found")

            def fresh():
                result = self.kube.run("-n", NAMESPACE, "get", "adaptivelocalitypolicy", service, "-o", "json", check=False)
                if result.returncode:
                    return False
                status = json.loads(result.stdout).get("status", {})
                evaluated = status.get("lastEvaluationTime")
                applied = any(c["type"] == "HintsApplied" and c["status"] == "True" for c in status.get("conditions", []))
                return applied and evaluated and calendar.timegm(time.strptime(evaluated, "%Y-%m-%dT%H:%M:%SZ")) >= deleted + cluster_s - 2
            self.kube.wait_for(fresh, 90, interval=3, what="a fresh adaptive policy evaluation")
        if configuration.get("xds"):
            self.translator = xds.Translator(self.kube, self.topology, service, self.directory / spec.id / "xds.jsonl")
            self.translator.sync()
            self.translator.start()
        time.sleep(self.suite.get("settle_seconds", 20))
        return native_hints

    def act(self, event: dict, roles: dict[str, str]) -> dict:
        action = event["action"]
        if action == "delay":
            a, b = (roles[r] for r in event["between"])
            extra = event["extra_rtt_ms"] / 2
            self.netem.apply(self.netem.matrix(self.baseline, {frozenset((a, b)): extra}))
            return {"zones": [a, b], "extra_one_way_ms": extra}
        if action == "clear_delay":
            self.netem.apply(self.netem.matrix(self.baseline))
            return {}
        if action == "scale":
            zone = roles[event["role"]]
            self.kube.out("-n", NAMESPACE, "scale", f"deployment/backend-{slug(zone)}", f"--replicas={event['replicas']}")
            return {"zone": zone, "replicas": event["replicas"]}
        if action == "crash":
            # The backend exits without draining and again at every restart
            # while the marker exists, so its endpoint stays not ready.
            zone = roles[event["role"]]
            selector = ",".join(f"{k}={v}" for k, v in manifests.BACKEND_LABELS.items()) + f",zone={slug(zone)}"
            pods = [p["metadata"]["name"] for p in self.kube.json("-n", NAMESPACE, "get", "pods", "-l", selector)["items"]
                    if not p["metadata"].get("deletionTimestamp")]
            if len(pods) != 1:
                raise RuntimeError(f"expected one backend Pod in {zone}, found {pods}")
            self.kube.out("-n", NAMESPACE, "exec", pods[0], "-c", "backend", "--", "touch", manifests.CRASH_FILE)
            return {"zone": zone, "pod": pods[0]}
        if action == "replace":
            # The replacement Pod has a fresh emptyDir without the marker.
            zone = roles[event["role"]]
            selector = ",".join(f"{k}={v}" for k, v in manifests.BACKEND_LABELS.items()) + f",zone={slug(zone)}"
            self.kube.out("-n", NAMESPACE, "delete", "pod", "-l", selector, "--wait=false")
            return {"zone": zone}
        if action == "capacity":
            # Lower a zone's capacity by making each request cost more CPU, like
            # slower hardware: node CPU still reads correctly, unlike a CPU
            # limit, which the node-level signal would not see.
            zone = roles[event["role"]]
            units = round(self.profile.work_units(zone) * event["work_factor"])
            self.set_work_units(zone, units)
            self.kube.out("-n", NAMESPACE, "rollout", "status", f"deployment/backend-{slug(zone)}", "--timeout=120s", timeout=140)
            return {"zone": zone, "work_units": units}
        if action == "stop_nodes":
            # Every node of the zone at once (docker pause on k3d: calls there
            # hang); its endpoints stay ready until the node controller marks
            # it NotReady.
            zone = roles[event["role"]]
            nodes = [w.name for w in self.topology.nodes_in(zone)]
            for node in nodes:
                self.node_command("stop", node)
            return {"zone": zone, "nodes": nodes}
        if action == "start_nodes":
            # Wait until the nodes are back and give them the baseline delay
            # again (a node restarted rather than resumed has lost its qdiscs),
            # so the rest of the phase measures the returning zone as before.
            zone = roles[event["role"]]
            nodes = [w.name for w in self.topology.nodes_in(zone)]
            for node in nodes:
                self.node_command("start", node)
            self.kube.wait_for(lambda: self.nodes_ready(nodes), 300, interval=2, what=f"{nodes} Ready")
            ready_at = time.time()

            def tools_running():
                pods = self.kube.json("-n", NAMESPACE, "get", "pods", "-l", "app.kubernetes.io/name=exp-node-tools")["items"]
                return all(any(p["spec"].get("nodeName") == n and all(c.get("ready") for c in p["status"].get("containerStatuses", [{}]))
                               for p in pods) for n in nodes)
            self.kube.wait_for(tools_running, 180, interval=2, what=f"node-tools on {nodes}")
            if self.rediscover():
                raise RuntimeError(f"{nodes} came back with a different IP or pod CIDR; the delay filters no longer match")
            self.netem.apply(self.netem.matrix(self.baseline), nodes=nodes)
            return {"zone": zone, "nodes": nodes, "ready_ms": round(ready_at * 1000)}
        raise ValueError(f"unknown action {action}")

    def images(self) -> dict[str, str]:
        images = {}
        for namespace, kind, name in [(SYSTEM_NAMESPACE, "deployment", "adaptive-locality-operator"),
                                      (SYSTEM_NAMESPACE, "daemonset", "adaptive-locality-latency-probe"),
                                      (NAMESPACE, "deployment", f"backend-{slug(self.topology.zones[0])}")]:
            spec = self.kube.json("-n", namespace, "get", kind, name)["spec"]["template"]["spec"]
            images[name] = spec["containers"][0]["image"]
        return images

    # -- one run ---------------------------------------------------------------
    def execute(self, spec: RunSpec) -> Path:
        scenario = self.suite["scenarios"][spec.scenario]
        connection = self.suite["connection_modes"][spec.mode]
        configuration = CONFIGURATIONS[spec.configuration]
        service = configuration["service"]
        callers = self.callers_for(spec.configuration)
        roles = self.topology.roles(spec.busy_index)
        directory = self.directory / spec.id
        if directory.exists():
            shutil.rmtree(directory)
        directory.mkdir(parents=True)
        native_hints = self.prepare(spec, service)

        if configuration.get("mesh"):
            # The sidecar routes by service name.
            url = f"http://{service}.{NAMESPACE}.svc.cluster.local/work"
        else:
            # The ClusterIP keeps DNS out of the measured path.
            url = f"http://{self.kube.json('-n', NAMESPACE, 'get', 'service', service)['spec']['clusterIP']}/work"
        # A zone without load in any phase gets no caller: in a zone failure its
        # caller would die with the node.
        rates = [phase_rates(p, roles, self.capacity) for p in scenario["phases"]]
        active = [z for z in self.topology.zones if any(r[z] > 0 for r in rates)]
        offset = statistics.median(callers.clock_offset_ms(z)[0] for z in active)
        clock_before, host_before = clock.node_states(self.kube), clock.host_state()
        start_at = round(time.time() * 1000 + offset + self.suite.get("lead_seconds", 15) * 1000)
        phases, cursor = [], start_at
        for phase in scenario["phases"]:
            rates = phase_rates(phase, roles, self.capacity)
            phases.append({"name": phase["name"], "seconds": phase["seconds"], "measure": phase["measure"], "load": phase["load"],
                           "start_ms": cursor, "end_ms": cursor + phase["seconds"] * 1000, "rates": rates})
            cursor += phase["seconds"] * 1000
        for zone in active:
            callers.start(spec.id, zone, {
                "run_id": spec.id, "source_zone": zone, "url": url, "start_at_ms": start_at,
                "timeout_ms": self.suite["timeout_ms"], "keep_alive": connection["keep_alive"],
                "max_connection_age_ms": connection.get("max_connection_age_ms", 0),
                "max_in_flight": self.suite.get("max_in_flight", 4000),
                "phases": [{"name": p["name"], "seconds": p["seconds"], "rate": p["rates"][zone], "measure": p["measure"]} for p in phases]})
        # Mesh runs also record what each loaded caller's sidecar holds about the endpoints.
        sidecars = (MESH_NAMESPACE, {z: callers.pods[z] for z in active}) if configuration.get("mesh") else None
        observer = Observer(self.kube, service, directory / "observations.jsonl", sidecars=sidecars)
        observer.start()
        # Stop the observer even if the run fails, so its threads and kubectl
        # watch do not outlive the run.
        try:
            metrics_before = operator_metrics(self.kube)

            def local(cluster_ms: float) -> float:
                return (cluster_ms - offset) / 1000

            events = []
            starts = {p["name"]: p["start_ms"] for p in phases}
            for event in sorted(scenario.get("events", []), key=lambda e: starts[e["at"]] + e.get("offset_seconds", 0) * 1000):
                due = starts[event["at"]] + event.get("offset_seconds", 0) * 1000
                time.sleep(max(0.0, local(due) - time.time()))
                begin = time.time() * 1000 + offset
                detail = self.act(event, roles)
                events.append({**event, "due_ms": due, "begin_ms": round(begin), "end_ms": round(time.time() * 1000 + offset), **detail})
            time.sleep(max(0.0, local(cursor) - time.time()) + 3)
            deadline = time.time() + self.suite["timeout_ms"] / 1000 + 120
            while True:
                states = {z: callers.state(spec.id, z) for z in active}
                if all(s == "done" for s in states.values()):
                    break
                if any(s == "failed" for s in states.values()) or time.time() > deadline:
                    raise RuntimeError(f"load generators did not finish: {states}; " + " | ".join(callers.log(spec.id, z)[-500:] for z in active))
                time.sleep(5)
        finally:
            observer.stop()
        translator = self.stop_translator()
        clock_state = clock.summary(clock_before, clock.node_states(self.kube), host_before, clock.host_state())
        if not clock_state["ok"]:
            log(f"{spec.id}: clock rate outside tolerance: {clock_state}", self.progress)
        metrics_after = operator_metrics(self.kube)
        for zone in active:
            callers.fetch(spec.id, zone, directory)
            callers.cleanup(spec.id, zone)
        settings = None
        if configuration.get("adaptive"):
            policy = self.kube.json("-n", NAMESPACE, "get", "adaptivelocalitypolicy", service)
            settings = policy.get("status", {}).get("effectiveSettings")
        metadata = {**asdict(spec), "suite": self.suite["name"], "dataplane": self.dataplane, "connection": connection,
                    "roles": roles, "service": service,
                    "url": url, "start_at_ms": start_at, "end_ms": cursor, "clock_offset_ms": offset, "phases": phases,
                    "events": events, "capacity_rps": self.capacity, "objectives": self.suite["objectives"],
                    "timeout_ms": self.suite["timeout_ms"], "profile": self.profile.name, "baseline_delay_ms": self.baseline,
                    "images": self.images(), "harness_revision": git_revision(), "operator_settings": settings,
                    "metric_resolution_s": configuration.get("metric_resolution_s", METRIC_RESOLUTION_S) if self.sets_resolution else None,
                    "operator_metrics": {"before": metrics_before, "after": metrics_after}, "observer_errors": observer.errors,
                    "observer": observer.settings(),
                    "xds_translator": translator, "native_hints_at_start": native_hints, "clock": clock_state,
                    "loadgen": {z: json.loads((directory / f"loadgen-{slug(z)}.json").read_text()) for z in active}}
        (directory / "run.json").write_text(json.dumps(metadata, indent=2) + "\n")
        self.restore()
        (directory / "done.json").write_text(json.dumps({"finished": time.strftime("%Y-%m-%dT%H:%M:%S")}) + "\n")
        return directory

    # -- whole suite -------------------------------------------------------------
    def run_all(self, only: str | None = None, max_runs: int | None = None, dry_run: bool = False):
        # Filter after planning so the remaining runs keep the order they have on other data planes.
        runs = [r for r in plan(self.suite, self.topology, self.round) if r.configuration not in self.skipped
                and r.scenario not in self.skipped_scenarios and (not only or re.search(only, r.id))]
        for name, reason in {**self.skipped, **self.skipped_scenarios}.items():
            log(f"skipping {name}: {reason}", self.progress)
        pending = [r for r in runs if not (self.directory / r.id / "done.json").exists()]
        per_run = {s: scenario_seconds(v) + self.suite.get("settle_seconds", 20) + 75 for s, v in self.suite["scenarios"].items()}
        total = sum(per_run[r.scenario] for r in pending[:max_runs])
        log(f"suite {self.suite['name']}: {len(runs)} runs, {len(runs) - len(pending)} done, {len(pending)} pending; "
            f"estimated {total / 3600:.1f} h; capacity {self.capacity}", self.progress)
        if dry_run:
            for r in pending[:max_runs]:
                print(f"  {r.id} (busy {self.topology.roles(r.busy_index)['busy']}, ~{per_run[r.scenario] / 60:.1f} min)")
            return
        # Before any run, so every scenario sees the same placement.
        install.pin_infrastructure(self.kube, self.profile)
        (self.directory / "suite.json").write_text(json.dumps(self.suite, indent=2) + "\n")
        (self.directory / "calibration.json").write_text(json.dumps(self.calibration, indent=2) + "\n")
        (self.directory / "environment.json").write_text(json.dumps({
            "profile": self.profile.data, "kubernetes": json.loads(self.kube.out("version", "-o", "json")),
            "workers": [asdict(w) for w in self.topology.workers], "harness_revision": git_revision(),
            "images": self.images(), "skipped_configurations": self.skipped,
            "skipped_scenarios": self.skipped_scenarios}, indent=2) + "\n")
        try:
            for index, spec in enumerate(pending[:max_runs], 1):
                started = time.time()
                log(f"[{index}/{len(pending[:max_runs])}] {spec.id} starting", self.progress)
                try:
                    self.execute(spec)
                    log(f"[{index}] {spec.id} done in {(time.time() - started) / 60:.1f} min", self.progress)
                except Exception as error:
                    log(f"[{index}] {spec.id} FAILED: {error}", self.progress)
                    failed = self.directory / spec.id
                    if failed.exists():
                        (failed / "failed.txt").write_text(traceback.format_exc())
                        failed.rename(self.directory / f"{spec.id}.failed-{time.strftime('%Y%m%dT%H%M%S')}")
                    try:
                        self.stop_translator()
                        for callers in filter(None, (self.callers, self.mesh_callers)):
                            callers.stop_all()
                        self.restore()
                    except Exception as cleanup:
                        log(f"cleanup after failure also failed: {cleanup}", self.progress)
        finally:
            # Leave the cluster with the period every other suite assumes.
            if self.sets_resolution:
                self.set_metric_resolution(METRIC_RESOLUTION_S)
