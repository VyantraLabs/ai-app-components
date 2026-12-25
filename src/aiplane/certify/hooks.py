"""Capability hooks for destructive checks: Chaos (kill a pod, restart a dependency) and Upgrade (adopter commands).

Without a hook the check raises NotCertifiable, which the plugin reports as 'not certified', never as passed.
"""
from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable
from typing import Protocol

from . import NotCertifiable
from .config import CertifyConfig, ChaosConfig, UpgradeConfig


class Chaos(Protocol):
    def kill_pod(self, target: str, hard: bool = False) -> None: ...   # hard: SIGKILL, no graceful shutdown
    def restart_dependency(self, name: str) -> None: ...
    def scale(self, target: str, replicas: int) -> None: ...
    def wait_ready(self, target: str, timeout_s: float | None = None) -> None: ...
    def logs(self, target: str) -> str: ...


class NoChaos:
    def _no(self, *_: object, **__: object) -> None:
        raise NotCertifiable("no chaos hook configured (chaos.kind is none)")

    kill_pod = restart_dependency = scale = wait_ready = logs = _no


def _kubectl(argv: list[str]) -> str:
    return subprocess.run(argv, check=True, capture_output=True, text=True, timeout=120).stdout


class KubectlChaos:
    """Every call carries `--context <configured>`; a missing or unknown context is refused at construction."""

    def __init__(self, cfg: ChaosConfig, run: Callable[[list[str]], str] = _kubectl, sleep: Callable[[float], None] = time.sleep):
        if not cfg.context:
            raise ValueError("chaos.context is required for kind kubectl")
        if cfg.context not in run(["kubectl", "config", "get-contexts", "-o", "name"]).split():
            raise ValueError(f"kubectl context {cfg.context!r} is not known")
        self._cfg, self._run, self._sleep = cfg, run, sleep
        self._after_kill: dict[str, tuple[set[str], int]] = {}   # target -> (killed uids, pods that must be ready again)

    def _kubectl(self, target: str, *args: str) -> str:
        ns = self._target(target).namespace
        return self._run(["kubectl", "--context", self._cfg.context, "-n", ns, *args])

    def _target(self, name: str):
        if name not in self._cfg.targets:
            raise NotCertifiable(f"no chaos target {name!r} configured")
        return self._cfg.targets[name]

    def _pods(self, target: str) -> list[dict]:
        out = self._kubectl(target, "get", "pods", "-l", self._target(target).selector, "-o", "json")
        return json.loads(out)["items"]

    def kill_pod(self, target: str, hard: bool = False) -> None:
        pods = self._pods(target)
        if not pods:
            raise NotCertifiable(f"chaos target {target!r}: no pod matches its selector")
        self._after_kill[target] = ({p["metadata"]["uid"] for p in pods}, len(pods))
        self._kubectl(target, "delete", "pod", *[p["metadata"]["name"] for p in pods], "--wait=false",
                      *(["--grace-period=0", "--force"] if hard else []))

    def logs(self, target: str) -> str:
        """The log lines of every pod of the target (the caller greps them; a suite never prints them)."""
        names = [p["metadata"]["name"] for p in self._pods(target)]
        return "\n".join(self._kubectl(target, "logs", n, "--all-containers", "--tail=-1") for n in names)

    def restart_dependency(self, name: str) -> None:
        self.kill_pod(name)
        self.wait_ready(name)

    def scale(self, target: str, replicas: int) -> None:
        """Set the replicas of the target's deployments (0 = an outage you control) and wait until that many pods are ready."""
        t = self._target(target)
        what = [t.workload] if t.workload else ["deployment", "-l", t.selector]
        self._kubectl(target, "scale", *what, f"--replicas={replicas}")
        self._after_kill[target] = (set(), replicas)
        self.wait_ready(target)

    def wait_ready(self, target: str, timeout_s: float | None = None) -> None:
        killed, want = self._after_kill.get(target, (set(), 1))
        for _ in range(int(timeout_s or self._cfg.ready_timeout_s)):
            pods = self._pods(target)
            ready = [p for p in pods if "deletionTimestamp" not in p["metadata"] and p["metadata"]["uid"] not in killed
                     and any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))]
            if len(ready) >= want and len(ready) == len(pods):
                return
            self._sleep(1)
        raise TimeoutError(f"{target}: not ready again within the timeout")


class Upgrade:
    def __init__(self, cfg: UpgradeConfig):
        self._cfg = cfg

    def _run(self, name: str) -> None:
        argv = getattr(self._cfg, name)
        if not argv:
            raise NotCertifiable(f"no upgrade hook configured ({name})")
        code = subprocess.run(argv, capture_output=True, timeout=3600, check=False).returncode
        if code:
            raise RuntimeError(f"upgrade hook {name} exited {code}")

    def prepare_old(self) -> None:
        self._run("prepare_old")

    def upgrade(self) -> None:
        self._run("upgrade")


class ModelDelay:
    """Adopter command that makes every model call take `seconds` (0 restores normal), so a job runs long enough to be disturbed.
    argv is a list; the text `{seconds}` in an argument is replaced. The command returns once the new delay is in force."""

    def __init__(self, argv: list[str] | None):
        self._argv = argv

    def set(self, seconds: int) -> None:
        if not self._argv:
            raise NotCertifiable("no model_delay hook configured: nothing can hold a model call open while a pod is killed")
        code = subprocess.run([a.replace("{seconds}", str(seconds)) for a in self._argv], capture_output=True, timeout=300, check=False).returncode
        if code:
            raise RuntimeError(f"model_delay hook exited {code}")


def make_chaos(cfg: CertifyConfig) -> Chaos:
    return KubectlChaos(cfg.chaos) if cfg.chaos.kind == "kubectl" else NoChaos()
