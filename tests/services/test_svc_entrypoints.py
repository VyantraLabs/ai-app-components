"""`python -m aiplane.services.<name>` exits non-zero and names the missing variables, before opening anything."""
from __future__ import annotations

import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
START_BUDGET_S = 120  # a cold interpreter on a loaded CI machine imports slowly; a hang still fails
MODULES = [
    ("retrieval_api", []), ("job_api", []), ("chat_api", []), ("worker", ["bulk"]), ("bridge", []), ("migrate", []),
]


@pytest.mark.parametrize(("module", "args"), MODULES)
def test_a_misconfigured_process_fails_fast_with_the_variable_names(module, args, tmp_path):
    done = subprocess.run(
        [sys.executable, "-m", f"aiplane.services.{module}", *args],
        capture_output=True, text=True, env={}, cwd=tmp_path, timeout=START_BUDGET_S, check=False,
    )
    assert done.returncode == 1
    assert "configuration error: missing required settings: AIPLANE_" in done.stderr
    assert "Traceback" not in done.stderr


def test_the_worker_needs_a_pool_name(tmp_path):
    done = subprocess.run(
        [sys.executable, "-m", "aiplane.services.worker"], capture_output=True, text=True, env={}, cwd=tmp_path,
        timeout=START_BUDGET_S, check=False,
    )
    assert done.returncode == 1 and "interactive|bulk|ingest|parse|all" in done.stderr


@pytest.mark.parametrize(("env", "named"), [
    ({"AIPLANE_LOG_LEVEL": "LOUD"}, "AIPLANE_LOG_LEVEL"),
    ({"AIPLANE_HOST_PORTS_PATH": "BAD_YAML"}, "AIPLANE_HOST_PORTS_PATH is not valid YAML at line"),
])
def test_an_expected_startup_failure_is_one_line_without_a_traceback(env, named, tmp_path):
    bad = tmp_path / "bad.yaml"
    bad.write_text("token_verifier: [unclosed\n  secret-looking-text: pw-leaky\n")
    env = {k: str(bad) if v == "BAD_YAML" else v for k, v in env.items()}
    done = subprocess.run(
        [sys.executable, "-m", "aiplane.services.retrieval_api"], capture_output=True, text=True, cwd=tmp_path,
        env={"AIPLANE_MODE": "dev", "AIPLANE_CONFIG_PATH": str(ROOT / "config" / "default.yaml"), **env},
        timeout=START_BUDGET_S, check=False,
    )
    assert done.returncode == 1 and named in done.stderr and "Traceback" not in done.stderr
    assert len(done.stderr.strip().splitlines()) == 1 and "pw-leaky" not in done.stderr


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.parametrize(("module", "port_var"), [("retrieval_api", "AIPLANE_HTTP_PORT"), ("bridge", "AIPLANE_HEALTH_PORT")])
def test_a_dev_process_serves_health_and_exits_cleanly_on_sigterm(module, port_var, ports_file, tmp_path):
    port = free_port()
    env = {
        "AIPLANE_MODE": "dev", "AIPLANE_HOST_PORTS_PATH": str(ports_file), port_var: str(port),
        "AIPLANE_CONFIG_PATH": str(ROOT / "config" / "default.yaml"),  # the dev default is relative to the cwd
    }
    log = (tmp_path / "out.log").open("w")
    proc = subprocess.Popen(
        [sys.executable, "-m", f"aiplane.services.{module}"], env=env, cwd=tmp_path, stdout=log, stderr=log,
    )
    try:
        deadline = time.monotonic() + START_BUDGET_S
        while True:
            assert proc.poll() is None, f"process exited early: {(tmp_path / 'out.log').read_text()[-500:]}"
            assert time.monotonic() < deadline, "process did not start serving within the start budget"
            try:
                reply = httpx.get(f"http://127.0.0.1:{port}/healthz")
                break
            except httpx.TransportError:
                time.sleep(0.1)
        assert reply.status_code == 200 and reply.json()["mode"] == "dev"
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=30) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
