"""Each deployment shape installs only the components and dependencies it needs (helm template, offline).

A shape is `-f values-onprem.yaml -f shapes/local.yaml -f shapes/<shape>.yaml`: local.yaml turns every
component off and points the chart at the in-cluster dependencies, a shape file turns its own on.
"""
from __future__ import annotations

import itertools
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy" / "helm" / "aiplane"
SHAPES = CHART / "shapes"
HELM = shutil.which("helm") or "/opt/homebrew/bin/helm"
pytestmark = pytest.mark.skipif(not Path(HELM).exists(), reason="helm is not installed")

ALL = {"retrieval-api", "job-api", "chat-api", "worker-interactive", "worker-bulk", "worker-ingest",
       "worker-parse", "bridge"}
JOBS = {"job-api", "worker-interactive", "worker-bulk"}
# shape -> (Deployments, migrate Job, dependencies it uses)
EXPECTED = {
    "retrieval-only": ({"retrieval-api"}, True, {"postgres"}),
    "durable-jobs": (JOBS, True, {"postgres", "redis", "temporal"}),
    "realtime": ({"bridge"}, False, {"redis", "nats", "centrifugo"}),
    "connectors-library": (set(), False, set()),
    "connectors": ({"job-api"}, True, {"postgres", "redis", "temporal"}),
    "chat": ({"chat-api", "retrieval-api", "bridge"}, True, {"postgres", "redis", "nats", "centrifugo"}),
    "document-pipeline": (
        JOBS | {"retrieval-api", "worker-ingest", "worker-parse"}, True,
        {"postgres", "redis", "temporal", "s3"}),
    "everything": (ALL, True, {"postgres", "redis", "temporal", "nats", "centrifugo", "s3"}),
}
ENV_PREFIX = {"postgres": "AIPLANE_PG", "redis": "AIPLANE_REDIS", "temporal": "AIPLANE_TEMPORAL",
              "nats": "AIPLANE_NATS", "centrifugo": "AIPLANE_CENTRIFUGO", "s3": "AIPLANE_STAGING_S3"}
SECRET = {"redis": "aiplane-redis", "nats": "aiplane-nats", "centrifugo": "aiplane-centrifugo",
          "s3": "aiplane-staging-s3"}
PORT = {"postgres": 5432, "redis": 6379, "temporal": 7233, "nats": 4222, "centrifugo": 8000, "s3": 9000}


def render(*shapes: str, extra: list[str] | None = None) -> subprocess.CompletedProcess:
    args = ["-f", str(CHART / "values-onprem.yaml"), "-f", str(SHAPES / "local.yaml"),
            *[a for s in shapes for a in ("-f", str(SHAPES / f"{s}.yaml"))],
            "--set-file", f"files.platformConfig={ROOT / 'config' / 'default.yaml'}", *(extra or [])]
    return subprocess.run([HELM, "template", "aiplane", str(CHART), "--namespace", "aiplane", *args],
                          capture_output=True, text=True, check=False)


def docs(*shapes: str) -> list[dict]:
    out = render(*shapes)
    assert out.returncode == 0, out.stderr
    return [d for d in yaml.safe_load_all(out.stdout) if d]


def names(found: list[dict], kind: str) -> set[str]:
    return {d["metadata"]["name"].removeprefix("aiplane-") for d in found if d["kind"] == kind}


def env_names(found: list[dict]) -> set[str]:
    out = set()
    for d in found:
        if d["kind"] in ("Deployment", "Job"):
            out |= {e["name"] for c in d["spec"]["template"]["spec"]["containers"] for e in c["env"]}
        if d["kind"] == "ConfigMap":
            out |= set(d["data"])
    return out


def secret_names(found: list[dict]) -> set[str]:
    out = set()
    for d in found:
        if d["kind"] in ("Deployment", "Job"):
            for c in d["spec"]["template"]["spec"]["containers"]:
                out |= {e["valueFrom"]["secretKeyRef"]["name"] for e in c["env"] if "secretKeyRef" in e.get("valueFrom", {})}
    return out


def egress_ports(found: list[dict]) -> set[int]:
    return {p["port"] for d in found if d["kind"] == "NetworkPolicy"
            for rule in d["spec"].get("egress", []) for p in rule.get("ports", [])}


@pytest.mark.parametrize("shape", EXPECTED)
def test_a_shape_renders_exactly_its_components(shape):
    deployments, migrate, _ = EXPECTED[shape]
    found = docs(shape)
    assert names(found, "Deployment") == deployments
    assert names(found, "Job") == ({"migrate"} if migrate else set())
    assert names(found, "PodDisruptionBudget") == names(found, "ServiceAccount") - {"migrate"} == deployments
    assert names(found, "Service") == {n for n in deployments if n.endswith("-api")}
    assert names(found, "NetworkPolicy") - {"migrate"} == deployments | {"default-deny"}


@pytest.mark.parametrize("shape", EXPECTED)
def test_a_shape_mentions_only_the_dependencies_it_uses(shape):
    _, _, uses = EXPECTED[shape]
    found = docs(shape)
    env, secrets, ports = env_names(found), secret_names(found), egress_ports(found)
    for dependency, port in PORT.items():
        if dependency in uses:
            continue
        assert not [e for e in env if e.startswith(ENV_PREFIX[dependency])], dependency
        assert SECRET.get(dependency) not in secrets, dependency
        assert port not in ports, dependency
    if "postgres" not in uses:
        assert not [s for s in secrets if s.endswith("-db")]


def test_a_shape_asks_for_the_secrets_of_what_it_runs():
    assert secret_names(docs("retrieval-only")) == {"aiplane-owner-db", "aiplane-retrieval-db", "aiplane-host-api", "aiplane-gateway"}
    assert secret_names(docs("realtime")) == {"aiplane-redis", "aiplane-nats", "aiplane-centrifugo", "aiplane-host-api"}


def test_the_connectors_library_shape_installs_no_workload():
    kinds = {d["kind"] for d in docs("connectors-library")}
    assert kinds == {"ConfigMap", "NetworkPolicy"}


def test_the_connectors_shape_mounts_manifests_and_opens_https_only_when_you_supply_them():
    bare = docs("connectors")
    assert 443 not in egress_ports(bare) and "AIPLANE_CONNECTOR_MANIFEST_DIR" not in env_names(bare)
    with_manifest = render("connectors", extra=["--set-file", f"files.connectorManifests.m\\.yaml={ROOT / 'config' / 'connectors' / 'm365.yaml'}"])
    assert with_manifest.returncode == 0, with_manifest.stderr
    found = [d for d in yaml.safe_load_all(with_manifest.stdout) if d]
    assert "AIPLANE_CONNECTOR_MANIFEST_DIR" in env_names(found) and 443 in egress_ports(found)
    assert names(found, "Deployment") == {"job-api"}


def test_everything_renders_what_the_onprem_values_render_by_default():
    default = subprocess.run(
        [HELM, "template", "aiplane", str(CHART), "-f", str(CHART / "values-onprem.yaml"),
         "--set", "image.repository=x", "--set", "migrate.embeddingDim=1536", "--set", "externalSecrets.enabled=false",
         "--set", "config.centrifugoApiUrl=http://c:8000", "--set", "config.temporalAddress=t:7233",
         "--set-file", f"files.platformConfig={ROOT / 'config' / 'default.yaml'}"],
        capture_output=True, text=True, check=False)
    assert default.returncode == 0, default.stderr

    def kinds(found):
        return {(d["kind"], d["metadata"]["name"]) for d in found}

    assert kinds(docs("everything")) == kinds(d for d in yaml.safe_load_all(default.stdout) if d)


@pytest.mark.parametrize("shape", EXPECTED)
def test_helm_lint_accepts_every_shape(shape):
    out = subprocess.run(
        [HELM, "lint", str(CHART), "-f", str(CHART / "values-onprem.yaml"), "-f", str(SHAPES / "local.yaml"),
         "-f", str(SHAPES / f"{shape}.yaml"), "--set-file", f"files.platformConfig={ROOT / 'config' / 'default.yaml'}"],
        capture_output=True, text=True, check=False)
    assert out.returncode == 0, out.stdout + out.stderr


@pytest.mark.parametrize("pair", list(itertools.combinations(EXPECTED, 2)), ids=lambda pair: "+".join(pair))
def test_any_two_shapes_merge_into_the_union(pair):
    found = docs(*pair)
    assert names(found, "Deployment") == EXPECTED[pair[0]][0] | EXPECTED[pair[1]][0]
    assert bool(names(found, "Job")) == (EXPECTED[pair[0]][1] or EXPECTED[pair[1]][1])


def test_images_are_the_local_build_names_and_never_pulled():
    found = docs("everything")
    images = {c["image"] for d in found if d["kind"] in ("Deployment", "Job") for c in d["spec"]["template"]["spec"]["containers"]}
    assert "docker.io/library/aiplane-worker-parse:dev" in images and "docker.io/library/aiplane-migrate:dev" in images
    pulls = {c["imagePullPolicy"] for d in found if d["kind"] in ("Deployment", "Job") for c in d["spec"]["template"]["spec"]["containers"]}
    assert pulls == {"Never"}


def test_the_stub_host_is_addressed_in_the_release_namespace():
    [files] = [d for d in docs("retrieval-only") if d["metadata"]["name"] == "aiplane-files"]
    assert "http://stubhost.aiplane.svc:8080" in files["data"]["host-ports.yaml"]


def test_workers_without_a_parse_worker_need_the_explicit_opt_out():
    refused = render("durable-jobs", extra=["--set", "allowWorkersWithoutParse=false"])
    assert refused.returncode != 0 and "allowWorkersWithoutParse" in refused.stderr


@pytest.mark.parametrize("shape", ["local", *EXPECTED])
def test_shape_files_only_set_keys_that_values_yaml_has(shape):
    base = yaml.safe_load((CHART / "values.yaml").read_text())
    free_form = {("components", c, "autoscaling") for c in ALL}

    def check(override, known, path):
        for key, value in override.items():
            assert key in known, ".".join((*path, key))
            if isinstance(value, dict) and path + (key,) not in free_form and isinstance(known[key], dict):
                check(value, known[key], (*path, key))

    check(yaml.safe_load((SHAPES / f"{shape}.yaml").read_text()) or {}, base, ())


@pytest.mark.parametrize("shape", ["durable-jobs", "document-pipeline"])
def test_job_shapes_without_a_bridge_switch_job_events_off(shape):
    found = docs(shape)
    [env] = [d["data"] for d in found if d["metadata"]["name"] == "aiplane-env"]
    assert env["AIPLANE_EVENTS"] == "off"


@pytest.mark.parametrize("other", ["realtime", "chat", "everything"])
def test_a_bridge_keeps_the_bus_wired_whatever_the_job_shape_says(other):
    found = docs("durable-jobs", other)
    [env] = [d["data"] for d in found if d["metadata"]["name"] == "aiplane-env"]
    assert "AIPLANE_EVENTS" not in env
    workers = [d for d in found if d["kind"] == "Deployment" and "worker" in d["metadata"]["name"]]
    for w in workers:
        assert "AIPLANE_NATS_URL" in {e["name"] for e in w["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert 4222 in egress_ports(found)


def test_every_host_port_points_at_the_stub_host_root():
    """The HTTP adapters call `{base}/verify`, `{base}/principals/...`; the stub serves them at its root."""
    [files] = [d for d in docs("retrieval-only") if d["metadata"]["name"] == "aiplane-files"]
    ports = yaml.safe_load(files["data"]["host-ports.yaml"])
    assert {p["base_url"] for p in ports.values()} == {"http://stubhost.aiplane.svc:8080"}


def test_a_parse_pool_installed_first_gets_the_gateway_url_the_worker_requires():
    """STAGING-RUNBOOK order: worker-parse goes first, alone. Every worker pool needs AIPLANE_GATEWAY_URL at start-up
    (services/worker.py REQUIRED), but only components with gateway egress used to bring it into the ConfigMap."""
    out = render(extra=["--set", "components.worker-parse.enabled=true"])
    assert out.returncode == 0, out.stderr
    found = [d for d in yaml.safe_load_all(out.stdout) if d]
    assert "AIPLANE_GATEWAY_URL" in env_names(found)
