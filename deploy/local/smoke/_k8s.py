"""Helpers for the smoke scripts: kubectl always pinned to the kind context, and a port-forward context manager."""
from __future__ import annotations

import contextlib
import socket
import subprocess
import time

CTX = "kind-aiplane-local"


def kubectl(*args: str, check: bool = True) -> str:
    out = subprocess.run(["kubectl", "--context", CTX, *args], capture_output=True, text=True)
    if check and out.returncode:
        raise RuntimeError(f"kubectl {' '.join(args[:3])} failed: {out.stderr.strip()[:300]}")
    return out.stdout


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def port_forward(namespace: str, target: str, remote_port: int):
    """`with port_forward('ns', 'svc/name', 8080) as port:` -> 127.0.0.1:port reaches the service."""
    local = _free_port()
    proc = subprocess.Popen(["kubectl", "--context", CTX, "-n", namespace, "port-forward", target, f"{local}:{remote_port}"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", local), timeout=0.2):
                break
            if proc.poll() is not None:
                raise RuntimeError(f"port-forward to {target} exited")
            time.sleep(0.1)
        else:
            raise RuntimeError(f"port-forward to {target} not ready")
        yield local
    finally:
        proc.terminate()
        proc.wait(5)


def check(ok: bool, what: str) -> None:
    print(("PASS " if ok else "FAIL ") + what)
    if not ok:
        raise SystemExit(1)
