"""Background observer: records routing state, resource use, and EndpointSlice
updates during a run.

Status keeps only the latest decision, so the observer records time series in
the run directory, each from its own thread so that slow calls never delay
the routing-state polls:

- observations.jsonl: EndpointSlices, policy status, node CPU, and container
  CPU and memory (Metrics API), every interval;
- counters.jsonl: the backends' per-zone byte counters (nft, at the Pod
  boundary) and every kubelet's cumulative container CPU time, CFS
  throttling, and Pod network counters (cAdvisor), every counters_interval;
- endpointslice-events.jsonl: every change to the Service's EndpointSlices;
- envoy.jsonl (mesh runs): what each loaded caller's sidecar holds about the
  Service's endpoints (ejected or not, requests, errors, connections) and its
  statistics for the Service, every envoy_interval.

Timestamps are local; the run metadata stores the clock offset to the cluster.
"""
from __future__ import annotations

import codecs
import json
import re
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from .profile import MESH_NAMESPACE, NAMESPACE, SYSTEM_NAMESPACE

# Routing machinery whose CPU counts as overhead: the operator and probes, Istio's
# control plane and sidecars (kube-proxy is inside k3s).
OVERHEAD_NAMESPACES = (SYSTEM_NAMESPACE, "istio-system", MESH_NAMESPACE, "kube-system")
# Containers whose resource use is recorded: the overhead plus the backends and callers.
RESOURCE_NAMESPACES = OVERHEAD_NAMESPACES + (NAMESPACE,)
CADVISOR = {"container_cpu_usage_seconds_total": "cpu_seconds",
            "container_cpu_cfs_periods_total": "periods", "container_cpu_cfs_throttled_periods_total": "throttled_periods",
            "container_network_receive_bytes_total": "rx_bytes", "container_network_transmit_bytes_total": "tx_bytes"}


def compact_policy(policy: dict) -> dict:
    status = policy.get("status", {})
    return {"lastEvaluationTime": status.get("lastEvaluationTime"),
            "conditions": {c["type"]: c["status"] for c in status.get("conditions", [])},
            "zones": [{k: z.get(k) for k in ("name", "state", "destinationZone", "fallbackRegion", "reason",
                                            "lastTransitionTime", "localReturnSince", "capacityBlocked", "receivedOverflowAt",
                                            "expansionCPUUtilization", "expansionDestinationCPUUtilization", "measuredRemoteShare")}
                      | {"candidates": [{k: c.get(k) for k in ("destinationZone", "cpuUtilization", "meanEWMARTTMillis", "score", "capacityEligible")}
                                        for c in z.get("candidates", [])]}
                      for z in status.get("sourceZones", [])]}


def compact_slices(slices: list[dict]) -> list[dict]:
    endpoints = []
    for s in slices:
        for e in s.get("endpoints") or []:
            conditions = e.get("conditions", {})
            endpoints.append({"zone": e.get("zone"), "pod": (e.get("targetRef") or {}).get("name"),
                              "ready": conditions.get("ready"), "terminating": conditions.get("terminating"),
                              "hints": sorted(z["name"] for z in (e.get("hints") or {}).get("forZones", []))})
    return sorted(endpoints, key=lambda e: (e["zone"] or "", e["pod"] or ""))


class Observer:
    def __init__(self, kube, service: str, path: Path, interval: float = 2.5, resources_every: int = 2, counters_interval: float = 10.0,
                 sidecars: tuple[str, dict[str, str]] | None = None, envoy_interval: float = 5.0):
        self.kube, self.service, self.path = kube, service, path
        self.interval, self.resources_every, self.counters_interval = interval, resources_every, counters_interval
        self.counters_path, self.events_path = path.parent / "counters.jsonl", path.parent / "endpointslice-events.jsonl"
        # (namespace, {zone: caller Pod}) of the sidecars to record, for mesh runs.
        self.sidecars, self.envoy_interval, self.envoy_path, self.envoy_errors = sidecars, envoy_interval, path.parent / "envoy.jsonl", 0
        self.stopping = threading.Event()
        self.proc_lock = threading.Lock()  # the watch process versus stop()
        self.proc = None
        self.errors = self.counter_errors = self.watch_restarts = 0
        targets = (self.observe, self.scrape, self.watch) + ((self.envoy,) if sidecars else ())
        self.threads = [threading.Thread(target=target, daemon=True) for target in targets]

    def start(self):
        for thread in self.threads:
            thread.start()

    def stop(self):
        self.stopping.set()
        with self.proc_lock:
            proc = self.proc
        if proc and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        for thread in self.threads:
            thread.join(timeout=60)

    def settings(self) -> dict:
        return {"interval_s": self.interval, "resources_every": self.resources_every, "counters_interval_s": self.counters_interval,
                "counter_errors": self.counter_errors, "watch_restarts": self.watch_restarts,
                "envoy_interval_s": self.envoy_interval if self.sidecars else None, "envoy_errors": self.envoy_errors}

    # -- routing state and resource use (Metrics API) ------------------------------

    def poll(self, index: int) -> dict:
        record = {"local_ms": round(time.time() * 1000)}
        try:
            slices = self.kube.json("get", "endpointslices", "-n", NAMESPACE, "-l", f"kubernetes.io/service-name={self.service}", timeout=20)
            record["endpoints"] = compact_slices(slices["items"])
            policy = self.kube.run("get", "adaptivelocalitypolicy", self.service, "-n", NAMESPACE, "-o", "json", check=False, timeout=20)
            if policy.returncode == 0:
                record["policy"] = compact_policy(json.loads(policy.stdout))
            if index % self.resources_every == 0:
                nodes = self.kube.raw("/apis/metrics.k8s.io/v1beta1/nodes", timeout=20)
                # The sample is the average over window_s ending at timestamp.
                record["node_cpu"] = {n["metadata"]["name"]: {"cores": parse_cpu(n["usage"]["cpu"]), "timestamp": n["timestamp"],
                                                              "window_s": parse_duration(n["window"])}
                                      for n in nodes["items"]}
                # Container CPU (cores) and memory (bytes) per "<namespace>/<pod>";
                # system_pods keeps its name for older runs but now includes the workload.
                record["system_pods"], record["pod_memory"] = {}, {}
                for namespace in RESOURCE_NAMESPACES:
                    pods = self.kube.run("get", "--raw", f"/apis/metrics.k8s.io/v1beta1/namespaces/{namespace}/pods", check=False, timeout=20)
                    if pods.returncode == 0:
                        for p in json.loads(pods.stdout)["items"]:
                            key = f"{namespace}/{p['metadata']['name']}"
                            record["system_pods"][key] = {c["name"]: parse_cpu(c["usage"]["cpu"]) for c in p["containers"]}
                            record["pod_memory"][key] = {c["name"]: parse_memory(c["usage"]["memory"]) for c in p["containers"]}
        except Exception as error:  # Keep observing; gaps are visible in the series.
            self.errors += 1
            record["error"] = str(error)[:300]
        return record

    def observe(self):
        with self.path.open("a") as output:
            index = 0
            while not self.stopping.is_set():
                started = time.monotonic()
                output.write(json.dumps(self.poll(index)) + "\n")
                output.flush()
                index += 1
                self.stopping.wait(max(0.0, self.interval - (time.monotonic() - started)))

    # -- byte, throttling, and network counters --------------------------------------
    def counters(self, nodes: list[str]) -> dict:
        record, errors = {"local_ms": round(time.time() * 1000), "bytes": {}, "cadvisor": {}}, []
        try:
            # Cumulative per-zone byte counters of every running backend Pod (terminating ones included).
            for pod in self.kube.json("get", "pods", "-n", NAMESPACE, "-l", "app.kubernetes.io/name=exp-backend", timeout=10)["items"]:
                if pod["status"].get("phase") != "Running":
                    continue
                backend = next(c for c in pod["spec"]["containers"] if c["name"] == "backend")
                entry = {"uid": pod["metadata"]["uid"], "zone": next((e.get("value") for e in backend.get("env", []) if e["name"] == "ZONE"), None)}
                try:
                    text = self.kube.exec(NAMESPACE, pod["metadata"]["name"], ["nft", "list", "table", "inet", "exp_bytes"], container="bytes", timeout=8).stdout
                    entry["counters"] = parse_nft_counters(text)
                except Exception as error:
                    self.counter_errors += 1
                    entry["error"] = str(error)[:200]
                record["bytes"][pod["metadata"]["name"]] = entry
        except Exception as error:
            self.counter_errors += 1
            errors.append(f"bytes: {str(error)[:200]}")
        for node in nodes:
            try:
                # Short timeout: a frozen node (zone-failure) must not stall the other nodes' readings.
                text = self.kube.out("get", "--raw", f"/api/v1/nodes/{node}/proxy/metrics/cadvisor", timeout=8)
                record["cadvisor"][node] = cadvisor_usage(text, RESOURCE_NAMESPACES)
            except Exception as error:
                self.counter_errors += 1
                errors.append(f"{node}: {str(error)[:200]}")
        if errors:
            record["error"] = "; ".join(errors)[:600]
        return record

    def scrape(self):
        try:
            nodes = [n["metadata"]["name"] for n in self.kube.json("get", "nodes", timeout=20)["items"]]
        except Exception:
            self.counter_errors += 1
            return
        with self.counters_path.open("a") as output:
            while True:
                started = time.monotonic()
                output.write(json.dumps(self.counters(nodes)) + "\n")
                output.flush()
                if self.stopping.wait(max(0.0, self.counters_interval - (time.monotonic() - started))):
                    break
            output.write(json.dumps(self.counters(nodes)) + "\n")  # Final totals once the load has stopped.

    # -- Envoy's view of the endpoints (mesh runs) ---------------------------------
    def envoy(self):
        """Outlier detection ejects and re-admits endpoints inside each
        sidecar, which no Kubernetes object shows. Each poll starts
        pilot-agent twice in the sidecar container, so sidecar CPU in these
        runs includes the polling."""
        namespace, pods = self.sidecars
        cluster = f"{self.service}.{NAMESPACE}.svc.cluster.local"
        with self.envoy_path.open("a") as output:
            while not self.stopping.is_set():
                started = time.monotonic()
                record = {"local_ms": round(time.time() * 1000), "sidecars": {}}
                for zone, pod in pods.items():
                    try:
                        hosts = self.kube.exec(namespace, pod, ["pilot-agent", "request", "GET", "clusters"], container="istio-proxy", timeout=8).stdout
                        # The statistics are a bonus: Istio exposes only some by default.
                        stats = self.kube.exec(namespace, pod, ["pilot-agent", "request", "GET", f"stats?filter={cluster}"],
                                               container="istio-proxy", timeout=8, check=False).stdout
                        record["sidecars"][zone] = {"hosts": envoy_hosts(hosts, cluster), "stats": envoy_stats(stats)}
                    except Exception as error:
                        self.envoy_errors += 1
                        record["sidecars"][zone] = {"error": str(error)[:200]}
                output.write(json.dumps(record) + "\n")
                output.flush()
                self.stopping.wait(max(0.0, self.envoy_interval - (time.monotonic() - started)))

    # -- EndpointSlice watch -------------------------------------------------------
    def watch(self):
        """Record every change to the Service's EndpointSlices as it arrives;
        restart kubectl with bounded backoff if it exits early."""
        command = [*self.kube.base, "get", "endpointslices", "-n", NAMESPACE, "-l", f"kubernetes.io/service-name={self.service}",
                   "--watch", "--output-watch-events", "-o", "json"]
        failures = 0
        with self.events_path.open("a") as output:
            while True:
                started = time.monotonic()
                with tempfile.TemporaryFile() as stderr:
                    with self.proc_lock:
                        if self.stopping.is_set():
                            return
                        self.proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=stderr)
                    decode, buffer = codecs.getincrementaldecoder("utf-8")(errors="replace").decode, ""
                    with self.proc as proc:
                        while chunk := proc.stdout.read1(65536):
                            events, buffer = split_json_stream(buffer + decode(chunk))
                            for event in events:
                                obj = event.get("object") or {}
                                metadata = obj.get("metadata") or {}
                                output.write(json.dumps({
                                    "local_ms": round(time.time() * 1000), "type": event.get("type"), "name": metadata.get("name"),
                                    "resourceVersion": metadata.get("resourceVersion"), "endpoints": compact_slices([obj])}) + "\n")
                            output.flush()
                    if self.stopping.is_set():
                        return
                    stderr.seek(0)
                    message = stderr.read().decode(errors="replace").strip()
                self.watch_restarts += 1
                record = {"local_ms": round(time.time() * 1000), "restart": True}
                if message:
                    record["error"] = message[-300:]
                output.write(json.dumps(record) + "\n")
                output.flush()
                failures = 0 if time.monotonic() - started > 60 else failures + 1
                self.stopping.wait(min(30.0, 2.0 ** failures))


def split_json_stream(buffer: str) -> tuple[list, str]:
    """Complete JSON values at the start of buffer and the incomplete rest;
    kubectl --watch -o json writes pretty-printed objects back to back."""
    values, decoder = [], json.JSONDecoder()
    buffer = buffer.lstrip()
    while buffer:
        try:
            value, end = decoder.raw_decode(buffer)
        except json.JSONDecodeError:
            break
        values.append(value)
        buffer = buffer[end:].lstrip()
    return values, buffer


NFT_COUNTER = re.compile(r'counter packets (\d+) bytes (\d+).*comment "((?:[^"\\]|\\.)*)"')


def parse_nft_counters(text: str) -> dict[str, list[int]]:
    """[packets, bytes] per rule comment from `nft list table`."""
    return {m[3]: [int(m[1]), int(m[2])] for m in NFT_COUNTER.finditer(text)}


PROMETHEUS_NAME = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
PROMETHEUS_LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*,?')
PROMETHEUS_ESCAPE = re.compile(r"\\(.)")


def parse_prometheus(text: str, names) -> list[tuple[str, dict, float, int | None]]:
    """(name, labels, value, timestamp ms or None) of the named metrics'
    samples in the Prometheus text format; label values may contain escapes
    and commas."""
    names = set(names)
    prefixes = tuple(names)
    samples = []
    for line in text.splitlines():
        if not line.startswith(prefixes):
            continue
        name = PROMETHEUS_NAME.match(line).group()
        if name not in names:
            continue
        labels, position = {}, len(name)
        if line.startswith("{", position):
            position += 1
            while match := PROMETHEUS_LABEL.match(line, position):
                labels[match[1]] = PROMETHEUS_ESCAPE.sub(lambda m: "\n" if m[1] == "n" else m[1], match[2])
                position = match.end()
            position = line.index("}", position) + 1
        fields = line[position:].split()
        samples.append((name, labels, float(fields[0]), int(fields[1]) if len(fields) > 1 else None))
    return samples


def cadvisor_usage(text: str, namespaces) -> dict:
    """Per "<namespace>/<pod>": cumulative CPU seconds (with cAdvisor's sample
    time in ms, cpu_ms: it refreshes them only every 10-15 s), CFS periods, and
    throttled periods per container, and network bytes summed over interfaces.
    Network is per Pod sandbox, so series of several cgroups sharing it are
    not added; the largest is kept."""
    pods, network = {}, {}
    for name, labels, value, timestamp in parse_prometheus(text, CADVISOR):
        if labels.get("namespace") not in namespaces or not labels.get("pod"):
            continue
        key, field = f"{labels['namespace']}/{labels['pod']}", CADVISOR[name]
        if field in ("rx_bytes", "tx_bytes"):
            cgroup = network.setdefault(key, {}).setdefault(labels.get("id", labels.get("container", "")), {"rx_bytes": 0, "tx_bytes": 0})
            cgroup[field] += int(value)
        elif labels.get("container") not in (None, "", "POD"):
            container = pods.setdefault(key, {"containers": {}})["containers"].setdefault(labels["container"], {})
            if field == "cpu_seconds":
                container["cpu_seconds"] = value
                if timestamp is not None:
                    container["cpu_ms"] = timestamp
            else:
                container[field] = int(value)
    for key, cgroups in network.items():
        pods.setdefault(key, {"containers": {}})["network"] = max(cgroups.values(), key=lambda c: c["rx_bytes"] + c["tx_bytes"])
    return pods


def envoy_hosts(text: str, cluster: str) -> dict[str, dict]:
    """Per endpoint address, Envoy's per-host values for the outbound cluster
    of a Service from the admin endpoint /clusters, whose lines read
    "<cluster>::<address>::<name>::<value>". health_flags is "healthy" or the
    reasons a host is out, e.g. "/failed_outlier_check" while ejected."""
    hosts = {}
    for line in text.splitlines():
        parts = line.strip().split("::")
        if len(parts) == 4 and parts[0].endswith(f"|{cluster}") and parts[1][:1].isdigit():
            hosts.setdefault(parts[1], {})[parts[2]] = int(parts[3]) if parts[3].isdigit() else parts[3]
    return hosts


def envoy_stats(text: str) -> dict[str, int]:
    """Counters and gauges from the admin endpoint /stats ("<name>: <value>"); histograms are skipped."""
    stats = {}
    for line in text.splitlines():
        name, _, value = line.rpartition(": ")
        if name and value.strip().isdigit():
            stats[name] = int(value)
    return stats


DURATION = re.compile(r"(\d+(?:\.\d+)?)(h|ms|m|s)")


def parse_duration(value: str) -> float:
    """Seconds of a Go duration such as 15.012s or 1m0.5s (the Metrics API's window)."""
    return sum(float(number) * {"h": 3600, "m": 60, "s": 1, "ms": 0.001}[unit] for number, unit in DURATION.findall(value))


def parse_cpu(value: str) -> float:
    if value.endswith("n"):
        return int(value[:-1]) / 1e9
    if value.endswith("u"):
        return int(value[:-1]) / 1e6
    if value.endswith("m"):
        return int(value[:-1]) / 1e3
    return float(value)


MEMORY_UNITS = {"Ki": 2 ** 10, "Mi": 2 ** 20, "Gi": 2 ** 30, "Ti": 2 ** 40, "k": 10 ** 3, "M": 10 ** 6, "G": 10 ** 9, "T": 10 ** 12}


def parse_memory(value: str) -> int:
    """Bytes of a Kubernetes memory quantity such as 12345Ki, 12Mi, or 4096."""
    for suffix, factor in MEMORY_UNITS.items():
        if value.endswith(suffix):
            return round(float(value[:-len(suffix)]) * factor)
    return round(float(value))


def operator_metrics(kube) -> dict[str, float]:
    """Scrape the operator's adaptive_locality_* series through the API server proxy."""
    result = kube.run("get", "--raw", f"/api/v1/namespaces/{SYSTEM_NAMESPACE}/services/adaptive-locality-operator:metrics/proxy/metrics",
                      check=False, timeout=30)
    series = {}
    for line in result.stdout.splitlines():
        if line.startswith(("adaptive_locality_", "controller_runtime_reconcile_total", "controller_runtime_reconcile_time_seconds_sum",
                            "controller_runtime_reconcile_time_seconds_count")):
            name, _, value = line.rpartition(" ")
            try:
                series[name] = float(value)
            except ValueError:
                pass
    return series
