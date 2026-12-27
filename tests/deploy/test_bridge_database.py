"""The bridge gets a PostgreSQL URL and PostgreSQL egress together, or neither (the job-watch fallback after a cache restart).
The default (shape C, no PostgreSQL) renders without either; `components.bridge.database=true` brings both."""
from __future__ import annotations

import pytest
import yaml
from test_deploy import build_lines
from test_shapes import HELM, render

pytestmark = pytest.mark.skipif(not __import__("pathlib").Path(HELM).exists(), reason="helm is not installed")


def bridge(extra: list[str]) -> tuple[dict, set[int]]:
    out = render("realtime", extra=extra)
    assert out.returncode == 0, out.stderr
    found = [d for d in yaml.safe_load_all(out.stdout) if d]
    [deployment] = [d for d in found if d["kind"] == "Deployment" and d["metadata"]["name"] == "aiplane-bridge"]
    [policy] = [d for d in found if d["kind"] == "NetworkPolicy" and d["metadata"]["name"] == "aiplane-bridge"]
    env = {e["name"]: e for c in deployment["spec"]["template"]["spec"]["containers"] for e in c["env"]}
    return env, {p["port"] for rule in policy["spec"]["egress"] for p in rule["ports"]}


def test_without_the_database_switch_the_bridge_gets_no_url_and_no_egress():
    env, ports = bridge([])
    assert "AIPLANE_PG_URL" not in env and 5432 not in ports


def test_connector_manifests_alone_do_not_open_the_bridges_database_egress():
    env, ports = bridge(["--set-string", "files.connectorManifests.m\\.yaml=name: m"])
    assert "AIPLANE_PG_URL" not in env and 5432 not in ports


def test_with_the_switch_the_bridge_reads_its_own_secret_and_may_reach_postgres():
    env, ports = bridge(["--set", "components.bridge.database=true"])
    ref = env["AIPLANE_PG_URL"]["valueFrom"]["secretKeyRef"]
    assert ref["name"] == "aiplane-bridge-db" and ref["key"] == "url" and 5432 in ports


def test_the_bridge_image_carries_a_postgres_client():
    assert "pg" in build_lines()["bridge"]
