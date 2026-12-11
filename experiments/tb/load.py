"""Control the per-zone caller pods that run the load generator."""
from __future__ import annotations

import base64
import json
import time
from pathlib import Path

from .profile import NAMESPACE
from .topology import Topology, slug


class Callers:
    """Caller pods in namespace; mesh callers also carry an Envoy sidecar."""

    def __init__(self, kube, topology: Topology, namespace: str = NAMESPACE):
        self.kube, self.namespace = kube, namespace
        self.pods = {zone: f"caller-{slug(zone)}" for zone in topology.zones}

    def sh(self, zone: str, script: str, input: str | None = None, check: bool = True, timeout: float = 60):
        return self.kube.exec(self.namespace, self.pods[zone], ["sh", "-c", script], container="loadgen", input=input, check=check, timeout=timeout)

    def clock_offset_ms(self, zone: str) -> tuple[float, float]:
        """Cluster clock minus local clock, and the measurement round trip."""
        before = time.time() * 1000
        remote = float(self.sh(zone, "loadgen -now").stdout.strip())
        after = time.time() * 1000
        return remote - (before + after) / 2, after - before

    def start(self, run_id: str, zone: str, config: dict):
        directory = f"/data/{run_id}"
        # Pass the config in the command rather than on stdin: kubectl exec
        # occasionally delivered an empty stdin, leaving an empty file.
        encoded = json.dumps(config).encode()
        written = self.sh(zone, f"rm -rf {directory} && mkdir -p {directory} && echo {base64.b64encode(encoded).decode()} "
                                f"| base64 -d > {directory}/config.json && wc -c < {directory}/config.json").stdout.strip()
        if written != str(len(encoded)):
            raise RuntimeError(f"config for {zone} has {written} bytes, expected {len(encoded)}")
        # Detach so the call survives the end of this exec session.
        self.sh(zone, f"cd {directory} && setsid nohup loadgen -config config.json -out calls.csv.gz "
                      f"-summary summary.json > loadgen.log 2>&1 < /dev/null &")

    def state(self, run_id: str, zone: str) -> str:
        directory = f"/data/{run_id}"
        result = self.sh(zone, f"if [ -f {directory}/summary.json ]; then echo done; "
                               f"elif pgrep -f '[l]oadgen -config' >/dev/null; then echo running; else echo failed; fi", check=False)
        return result.stdout.strip() or "unknown"

    def log(self, run_id: str, zone: str) -> str:
        return self.sh(zone, f"tail -n 50 /data/{run_id}/loadgen.log", check=False).stdout

    def fetch(self, run_id: str, zone: str, destination: Path):
        destination.mkdir(parents=True, exist_ok=True)
        name = slug(zone)
        for remote, local in [("calls.csv.gz", f"calls-{name}.csv.gz"), ("summary.json", f"loadgen-{name}.json"),
                              ("loadgen.log", f"loadgen-{name}.log")]:
            self.kube.out("cp", "-c", "loadgen", f"{self.namespace}/{self.pods[zone]}:/data/{run_id}/{remote}", str(destination / local), timeout=300)

    def cleanup(self, run_id: str, zone: str):
        self.sh(zone, f"pkill -f '[l]oadgen -config' ; rm -rf /data/{run_id}", check=False)

    def stop_all(self):
        for zone in self.pods:
            self.sh(zone, "pkill -f '[l]oadgen -config'; true", check=False)
