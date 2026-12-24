"""The job API gets a PostgreSQL URL and PostgreSQL egress together, or neither (T69).

An optional Secret is invisible to `helm template`, so the switch is `components.job-api.database`
(connector manifests imply it). A URL without egress left the pod running but never Ready.
"""
from __future__ import annotations

import pytest
import yaml
from test_shapes import HELM, render

pytestmark = pytest.mark.skipif(not __import__("pathlib").Path(HELM).exists(), reason="helm is not installed")

SHAPES = ["durable-jobs", "document-pipeline"]
DATABASE = ["--set", "components.job-api.database=true"]
MANIFESTS = ["--set-string", "files.connectorManifests.m\\.yaml=name: m"]


def job_api(shape: str, extra: list[str]) -> tuple[set[str], set[int]]:
    out = render(shape, extra=extra)
    assert out.returncode == 0, out.stderr
    found = [d for d in yaml.safe_load_all(out.stdout) if d]
    [deployment] = [d for d in found if d["kind"] == "Deployment" and d["metadata"]["name"] == "aiplane-job-api"]
    [policy] = [d for d in found if d["kind"] == "NetworkPolicy" and d["metadata"]["name"] == "aiplane-job-api"]
    env = {e["name"] for c in deployment["spec"]["template"]["spec"]["containers"] for e in c["env"]}
    return env, {p["port"] for rule in policy["spec"]["egress"] for p in rule["ports"]}


@pytest.mark.parametrize("shape", SHAPES)
def test_without_a_database_the_job_api_gets_no_url_and_no_egress(shape):
    env, ports = job_api(shape, [])
    assert "AIPLANE_PG_URL" not in env and 5432 not in ports


@pytest.mark.parametrize("shape", SHAPES)
def test_with_the_job_db_secret_the_job_api_gets_its_url_and_egress_without_connectors(shape):
    env, ports = job_api(shape, DATABASE)
    assert "AIPLANE_PG_URL" in env and 5432 in ports
    assert 443 not in ports  # the database does not open the connector rule


@pytest.mark.parametrize("shape", SHAPES)
def test_connector_manifests_bring_both_as_before(shape):
    env, ports = job_api(shape, MANIFESTS)
    assert "AIPLANE_PG_URL" in env and {443, 5432} <= ports

