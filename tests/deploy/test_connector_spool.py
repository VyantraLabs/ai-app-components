"""The connector outcome spool is durable only as its volume: the job API mounts one when connectors are on (T78).

Default is an emptyDir (survives a container restart, not a pod replacement); `connectorOutcomeSpool.existingClaim`
swaps in a PersistentVolumeClaim.
"""
from __future__ import annotations

import pytest
import yaml
from test_shapes import HELM, render

pytestmark = pytest.mark.skipif(not __import__("pathlib").Path(HELM).exists(), reason="helm is not installed")

MANIFESTS = ["--set-string", "files.connectorManifests.m\\.yaml=name: m"]
SPOOL = "/var/lib/aiplane/connector-outcomes"


def job_api_pod(extra: list[str]) -> dict:
    out = render("durable-jobs", extra=extra)
    assert out.returncode == 0, out.stderr
    [deployment] = [d for d in yaml.safe_load_all(out.stdout)
                    if d and d["kind"] == "Deployment" and d["metadata"]["name"] == "aiplane-job-api"]
    return deployment["spec"]["template"]["spec"]


def spool_parts(pod: dict) -> tuple[dict, list[dict], list[dict]]:
    [container] = pod["containers"]
    env = {e["name"]: e.get("value") for e in container["env"]}
    return env, container["volumeMounts"], pod["volumes"]


def test_connectors_on_gives_the_job_api_a_writable_spool_volume():
    env, mounts, volumes = spool_parts(job_api_pod(MANIFESTS))
    assert env["AIPLANE_CONNECTOR_OUTCOME_SPOOL_DIR"] == SPOOL
    assert any(m["mountPath"] == SPOOL and not m.get("readOnly") for m in mounts)
    [volume] = [v for v in volumes if v["name"] == "connector-outcome-spool"]
    assert volume == {"name": "connector-outcome-spool", "emptyDir": {}}


def test_an_existing_claim_replaces_the_emptydir():
    _, _, volumes = spool_parts(job_api_pod([*MANIFESTS, "--set", "connectorOutcomeSpool.existingClaim=spool-pvc"]))
    [volume] = [v for v in volumes if v["name"] == "connector-outcome-spool"]
    assert volume["persistentVolumeClaim"] == {"claimName": "spool-pvc"}


def test_connectors_off_adds_no_spool():
    env, mounts, volumes = spool_parts(job_api_pod([]))
    assert "AIPLANE_CONNECTOR_OUTCOME_SPOOL_DIR" not in env
    assert all(m["mountPath"] != SPOOL for m in mounts) and all(v["name"] != "connector-outcome-spool" for v in volumes)
