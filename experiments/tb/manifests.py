"""Experiment workload manifests, rendered from the discovered zones."""
from __future__ import annotations

from .profile import CONFIGURATIONS, MESH_NAMESPACE, NAMESPACE
from .topology import Topology, slug

BACKEND_LABELS = {"app.kubernetes.io/name": "exp-backend"}
# The crash scenario's fault marker (cmd/testbackend --crash-file), in an
# emptyDir so that it survives container restarts but not Pod replacement.
CRASH_FILE = "/fault/crash"
NONROOT = {"runAsNonRoot": True, "runAsUser": 65532, "allowPrivilegeEscalation": False}
NOT_CONTROL_PLANE = {"key": "node-role.kubernetes.io/control-plane", "operator": "DoesNotExist"}


def workers_only(*expressions: dict) -> dict:
    """Keep experiment pods off control-plane nodes even if one carries a zone label."""
    return {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
        {"matchExpressions": [NOT_CONTROL_PLANE, *expressions]}]}}}


def namespace() -> dict:
    # node-tools needs hostNetwork and NET_ADMIN for tc netem.
    return {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NAMESPACE, "labels": {
        "pod-security.kubernetes.io/enforce": "privileged", "app.kubernetes.io/part-of": "thesis-experiments"}}}


def services() -> list[dict]:
    """One Service per configuration; all select the same backends."""
    result = {}
    for configuration in CONFIGURATIONS.values():
        spec = {"selector": BACKEND_LABELS, "ports": [{"name": "http", "port": 80, "targetPort": "http"}], **configuration.get("spec", {})}
        # Configurations that differ only outside the Service share it.
        result.setdefault(configuration["service"], {"apiVersion": "v1", "kind": "Service", "spec": spec, "metadata": {
            "name": configuration["service"], "namespace": NAMESPACE, "annotations": configuration.get("annotations", {})}})
    return list(result.values())


def byte_counter_rules(topology: Topology) -> str:
    """nft ruleset counting a backend Pod's IPv4 bytes on eth0 per peer zone,
    matched by the zone's Node pod CIDRs ("in:<zone>" received, "out:<zone>"
    sent). The first matching rule returns, so the Pod's default gateway (its
    node: kubelet probes) is counted before the CIDR containing it; @GATEWAY@
    is filled in inside the Pod."""
    cidrs = {}
    for zone in topology.zones:
        cidrs[zone] = [c for w in topology.nodes_in(zone) for c in w.pod_cidrs if ":" not in c]
        if not cidrs[zone]:
            raise ValueError(f"zone {zone} has no IPv4 pod CIDR (Node spec.podCIDRs); cannot count its traffic")
    chains = []
    for chain, hook, interface, address in [("in", "input", "iifname", "saddr"), ("out", "output", "oifname", "daddr")]:
        rules = [f'{interface} "eth0" ip {address} @GATEWAY@ counter return comment "{chain}:node"']
        rules += [f'{interface} "eth0" ip {address} {{ {", ".join(cidrs[z])} }} counter return comment "{chain}:{z}"' for z in topology.zones]
        rules.append(f'{interface} "eth0" counter comment "{chain}:other"')
        chains.append(f"  chain {chain} {{\n    type filter hook {hook} priority -300; policy accept;\n"
                      + "".join(f"    {rule}\n" for rule in rules) + "  }\n")
    return "table inet exp_bytes {\n" + "".join(chains) + "}\n"


# Installs the counters once per Pod network namespace, so a restarted sidecar
# keeps the totals instead of appending duplicate rules.
BYTES_COMMAND = ("set -e; if ! nft list table inet exp_bytes >/dev/null 2>&1; then "
                 "gw=$(ip -4 route show default | awk '{print $3; exit}'); [ -n \"$gw\" ]; "
                 "printf '%s\\n' \"$NFT_RULES\" | sed \"s/@GATEWAY@/$gw/g\" | nft -f -; fi; "
                 "trap 'exit 0' TERM; while :; do sleep 3600 & wait; done")


def backend(topology: Topology, zone: str, zone_label: str, image: str, pull_policy: str, work_units: int, resources: dict) -> dict:
    labels = dict(BACKEND_LABELS, zone=slug(zone))
    container = {
        "name": "backend", "image": image, "imagePullPolicy": pull_policy,
        "command": ["testbackend"], "args": ["--work-units", str(work_units)],
        "env": [{"name": "BACKEND_ID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}, {"name": "ZONE", "value": zone},
                {"name": "CRASH_FILE", "value": CRASH_FILE}],
        "ports": [{"name": "http", "containerPort": 8080}],
        "volumeMounts": [{"name": "fault", "mountPath": "/fault"}],
        # TCP readiness: an HTTP probe would queue behind CPU-bound requests and
        # turn overload into readiness flapping, confounding the routing comparison.
        "readinessProbe": {"tcpSocket": {"port": "http"}, "periodSeconds": 2, "failureThreshold": 1},
        "resources": resources, "securityContext": NONROOT,
    }
    # Native sidecar holding the byte counters; its startup probe keeps the
    # backend from starting before counting is in place.
    counter = {
        "name": "bytes", "image": image, "imagePullPolicy": pull_policy, "restartPolicy": "Always",
        "command": ["sh", "-c", BYTES_COMMAND], "env": [{"name": "NFT_RULES", "value": byte_counter_rules(topology)}],
        "startupProbe": {"exec": {"command": ["nft", "list", "table", "inet", "exp_bytes"]}, "periodSeconds": 1, "failureThreshold": 30},
        "resources": {"requests": {"cpu": "5m", "memory": "8Mi"}, "limits": {"memory": "32Mi"}},
        "securityContext": {"runAsUser": 0, "runAsNonRoot": False, "allowPrivilegeEscalation": False,
                            "capabilities": {"drop": ["ALL"], "add": ["NET_ADMIN"]}},
    }
    return {"apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": f"backend-{slug(zone)}", "namespace": NAMESPACE, "labels": labels},
            "spec": {"replicas": 1, "selector": {"matchLabels": labels}, "template": {
                "metadata": {"labels": labels},
                "spec": {"nodeSelector": {zone_label: zone}, "affinity": workers_only(), "terminationGracePeriodSeconds": 30,
                         "automountServiceAccountToken": False, "initContainers": [counter], "containers": [container],
                         "volumes": [{"name": "fault", "emptyDir": {}}]}}}}


def caller(zone: str, zone_label: str, image: str, pull_policy: str, resources: dict, namespace: str = NAMESPACE) -> dict:
    return {"apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": f"caller-{slug(zone)}", "namespace": namespace,
                         "labels": {"app.kubernetes.io/name": "exp-caller", "zone": slug(zone)}},
            "spec": {"nodeSelector": {zone_label: zone}, "affinity": workers_only(), "automountServiceAccountToken": False,
                     "containers": [{"name": "loadgen", "image": image, "imagePullPolicy": pull_policy,
                                     "command": ["sh", "-c", "trap 'exit 0' TERM; while :; do sleep 3600 & wait; done"],
                                     "resources": resources, "securityContext": NONROOT,
                                     "volumeMounts": [{"name": "data", "mountPath": "/data"}]}],
                     "volumes": [{"name": "data", "emptyDir": {}}]}}


def node_tools(zone_label: str, image: str, pull_policy: str) -> dict:
    labels = {"app.kubernetes.io/name": "exp-node-tools"}
    return {"apiVersion": "apps/v1", "kind": "DaemonSet",
            "metadata": {"name": "exp-node-tools", "namespace": NAMESPACE, "labels": labels},
            "spec": {"selector": {"matchLabels": labels}, "template": {"metadata": {"labels": labels}, "spec": {
                "hostNetwork": True, "dnsPolicy": "ClusterFirstWithHostNet", "automountServiceAccountToken": False,
                "affinity": workers_only({"key": zone_label, "operator": "Exists"}),
                "terminationGracePeriodSeconds": 1,
                "containers": [{"name": "tools", "image": image, "imagePullPolicy": pull_policy,
                                "command": ["sh", "-c", "trap 'exit 0' TERM; while :; do sleep 3600 & wait; done"],
                                "securityContext": {"runAsUser": 0, "capabilities": {"add": ["NET_ADMIN"]}},
                                "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}, "limits": {"memory": "64Mi"}}}]}}}}


def istio(timeout_ms: int) -> list[dict]:
    """Istio's documented locality failover: locality-aware load balancing
    with outlier detection, which ejects an endpoint after consecutive 5xx
    (including 504s from the route timeout) so traffic fails over to the next
    locality. The route timeout sits below the load generator's timeout so the
    proxy, not the client, observes overload. Configurations with
    max_ejection_percent differ only in how many endpoints may be ejected at
    once (Envoy ejects one more only while that keeps the ejected share at or
    below the limit)."""
    objects = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": MESH_NAMESPACE, "labels": {
        "istio-injection": "enabled", "pod-security.kubernetes.io/enforce": "privileged", "app.kubernetes.io/part-of": "thesis-experiments"}}}]
    for configuration in CONFIGURATIONS.values():
        if configuration.get("mesh") != "istio":
            continue
        service = configuration["service"]
        host = f"{service}.{NAMESPACE}.svc.cluster.local"
        if configuration.get("xds"):
            # istio-adaptive differs from adaptive only in actuation: no retries and
            # no route timeout, so the load generator's timeout applies as for
            # kube-proxy. Its DestinationRule is written during runs (tb/xds.py).
            objects.append({"apiVersion": "networking.istio.io/v1", "kind": "VirtualService", "metadata": {"name": service, "namespace": NAMESPACE},
                            "spec": {"hosts": [host], "http": [{"route": [{"destination": {"host": host}}], "retries": {"attempts": 0}}]}})
            continue
        objects += [
            {"apiVersion": "networking.istio.io/v1", "kind": "DestinationRule", "metadata": {"name": service, "namespace": NAMESPACE},
             "spec": {"host": host, "trafficPolicy": {
                 "loadBalancer": {"simple": "LEAST_REQUEST", "localityLbSetting": {"enabled": True}},
                 "outlierDetection": {"consecutive5xxErrors": 5, "interval": "5s", "baseEjectionTime": "30s",
                                      "maxEjectionPercent": configuration.get("max_ejection_percent", 100)}}}},
            {"apiVersion": "networking.istio.io/v1", "kind": "VirtualService", "metadata": {"name": service, "namespace": NAMESPACE},
             # No retries: Istio retries by default, which would turn failed attempts
             # into successes that native routing and the load generator never get.
             "spec": {"hosts": [host], "http": [{"route": [{"destination": {"host": host}}], "timeout": f"{timeout_ms}ms",
                                                 "retries": {"attempts": 0}}]}}]
    return objects


def workload(topology: Topology, profile) -> list[dict]:
    zone_label = profile["zone_label"]
    image, pull = profile.image("workload"), profile["images"].get("pull_policy", "IfNotPresent")
    pods = [node_tools(zone_label, image, pull)]
    for zone in topology.zones:
        pods.append(backend(topology, zone, zone_label, image, pull, profile.work_units(zone), profile["backend"]["resources"]))
        pods.append(caller(zone, zone_label, image, pull, profile["caller"]["resources"]))
    mesh = []
    if profile.get("istio", {}).get("enabled"):
        mesh = istio(profile["istio"].get("route_timeout_ms", 1500))
        for zone in topology.zones:
            pods.append(caller(zone, zone_label, image, pull, profile["caller"]["resources"], namespace=MESH_NAMESPACE))
    secret = profile["images"].get("pull_secret")
    if secret:
        for obj in pods:
            spec = obj["spec"]["template"]["spec"] if obj["kind"] != "Pod" else obj["spec"]
            spec["imagePullSecrets"] = [{"name": secret}]
    policies = [p for p in (policy(c) for c in CONFIGURATIONS.values()) if p]
    return [namespace(), *mesh, *services(), *policies, *pods]


def locality_config(cpu_scale: float) -> dict | None:
    """Cluster defaults for the operator. With cpu_scale s, node CPU is reported
    as s times its true utilization (k3d workers see the whole VM's CPUs), so
    the weight is divided by s and the limits multiplied by s. Because the
    score is linear in CPU, decisions equal those on correctly reported nodes."""
    if cpu_scale == 1.0:
        return None
    return {"apiVersion": "adaptive-locality-operator.io/v1alpha1", "kind": "AdaptiveLocalityConfig",
            "metadata": {"name": "default"},
            "spec": {"capacity": {"destinationCPUUtilizationLimit": round(0.85 * cpu_scale, 6),
                                  "destinationCPURecoveryLimit": round(0.75 * cpu_scale, 6),
                                  "localExpansionLimit": round(0.75 * cpu_scale, 6)},
                     "scoring": {"cpuUtilizationWeight": round(25 / cpu_scale, 6)}}}
