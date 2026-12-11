"""Thin kubectl wrapper. Every call names the kubeconfig/context explicitly so the
testbed never acts on whatever context happens to be current."""
from __future__ import annotations

import json
import subprocess
import time


class KubeError(RuntimeError):
    pass


class Kube:
    def __init__(self, kubectl: str, kubeconfig: str | None = None, context: str | None = None):
        self.base = [kubectl]
        if kubeconfig:
            self.base += ["--kubeconfig", kubeconfig]
        if context:
            self.base += ["--context", context]

    def run(self, *args: str, input: str | bytes | None = None, check: bool = True, timeout: float = 120, binary: bool = False):
        command = self.base + list(args)
        try:
            proc = subprocess.run(command, input=input, capture_output=True, timeout=timeout, text=not binary)
        except subprocess.TimeoutExpired as error:
            raise KubeError(f"kubectl {' '.join(args)} timed out after {timeout}s") from error
        if check and proc.returncode != 0:
            stderr = proc.stderr if not binary else proc.stderr.decode(errors="replace")
            raise KubeError(f"kubectl {' '.join(args)}: {stderr.strip()}")
        return proc

    def out(self, *args: str, **kwargs) -> str:
        return self.run(*args, **kwargs).stdout

    def json(self, *args: str, **kwargs):
        return json.loads(self.out(*args, "-o", "json", **kwargs))

    def raw(self, path: str, **kwargs):
        return json.loads(self.out("get", "--raw", path, **kwargs))

    def apply(self, objects: list[dict]) -> str:
        document = json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})
        return self.out("apply", "-f", "-", input=document)

    def exec(self, namespace: str, pod: str, command: list[str], container: str | None = None,
             input: str | bytes | None = None, timeout: float = 120, check: bool = True, binary: bool = False):
        args = ["-n", namespace, "exec"] + (["-i"] if input is not None else []) + [pod]
        if container:
            args += ["-c", container]
        return self.run(*args, "--", *command, input=input, timeout=timeout, check=check, binary=binary)

    def exists(self, *args: str) -> bool:
        return self.run("get", *args, "--ignore-not-found", "-o", "name", check=False).stdout.strip() != ""

    def wait_for(self, predicate, timeout: float, interval: float = 2, what: str = "condition"):
        deadline = time.monotonic() + timeout
        while True:
            result = predicate()
            if result:
                return result
            if time.monotonic() > deadline:
                raise KubeError(f"timed out after {timeout}s waiting for {what}")
            time.sleep(interval)
