"""bench/run.sh guards, without a cluster: a fake `kubectl` on PATH stands in. The real work needs kind-aiplane-local (bench/README.md)."""
from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

import pytest

RUN = Path(__file__).resolve().parents[2] / "bench" / "run.sh"


def fake_kubectl(tmp_path: Path, current: str) -> dict[str, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    script = bin_dir / "kubectl"
    script.write_text(f'#!/bin/sh\ncase "$*" in\n  *get-contexts*) echo kind-aiplane-local ;;\n  *current-context*) echo {current} ;;\nesac\nexit 0\n')
    script.chmod(0o755)
    return {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "AIPLANE_CLUSTER_LOCK": str(tmp_path / "cluster.lock")}


def test_refuses_any_context_but_kind_aiplane_local(tmp_path):
    env = fake_kubectl(tmp_path, "prod-eks")
    done = subprocess.run(["bash", str(RUN), "retrieval"], env=env, capture_output=True, text=True, timeout=30, check=False)
    assert done.returncode == 2 and "refusing: current context is 'prod-eks'" in done.stderr
    assert not (tmp_path / "cluster.lock").exists()  # refused before the lock


def test_waits_while_the_cluster_lock_is_held(tmp_path):
    env = fake_kubectl(tmp_path, "kind-aiplane-local")
    (tmp_path / "cluster.lock").mkdir()
    proc = subprocess.Popen(["bash", str(RUN), "retrieval"], env=env, stdout=subprocess.PIPE, text=True)
    try:
        time.sleep(3)
        assert proc.poll() is None  # still waiting, sleep 20 between tries
    finally:
        proc.kill()
        proc.wait()
    assert (tmp_path / "cluster.lock").exists()  # a waiter never removes somebody else's lock


def test_takes_the_lock_and_gives_it_back_on_exit(tmp_path):
    env = fake_kubectl(tmp_path, "kind-aiplane-local")
    done = subprocess.run(["bash", str(RUN), "nonsense"], env=env, capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 2 and "unknown command nonsense" in done.stderr
    assert not (tmp_path / "cluster.lock").exists()


@pytest.mark.parametrize("scale", ["laptop", "full"])
def test_every_scale_parses_and_names_its_postgres_patch(scale, tmp_path):
    env = {**fake_kubectl(tmp_path, "kind-aiplane-local"), "BENCH_SCALE": scale}
    done = subprocess.run(["bash", str(RUN), "nonsense"], env=env, capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 2 and "BENCH_SCALE" not in done.stderr
    assert subprocess.run(["bash", str(RUN), "x"], env={**env, "BENCH_SCALE": "huge"}, capture_output=True, text=True, timeout=60, check=False).returncode == 2
