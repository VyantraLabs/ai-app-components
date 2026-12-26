"""Chart values for telemetry: OTLP endpoint, log format, audit sinks and what a bus sink adds to the API pods."""
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy" / "helm" / "aiplane"
BASE = [
    str(CHART), "-f", str(CHART / "values-onprem.yaml"),
    "--set", "image.repository=registry.test/aiplane", "--set", "migrate.embeddingDim=1536",
    "--set", "config.centrifugoApiUrl=http://centrifugo.test:8000", "--set", "config.temporalAddress=temporal.test:7233",
    "--set-file", f"files.platformConfig={ROOT / 'config' / 'default.yaml'}",
]
pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")


def render(*sets: str) -> list[dict]:
    done = subprocess.run(
        ["helm", "template", "aiplane", *BASE, *(a for s in sets for a in ("--set", s))],
        capture_output=True, text=True, check=False,
    )
    assert done.returncode == 0, done.stderr
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def render_fails(*sets: str) -> str:
    done = subprocess.run(
        ["helm", "template", "aiplane", *BASE, *(a for s in sets for a in ("--set", s))],
        capture_output=True, text=True, check=False,
    )
    assert done.returncode != 0
    return done.stderr


def named(docs, kind, name):
    return next(d for d in docs if d["kind"] == kind and d["metadata"]["name"] == name)


def env_of(docs, component):
    container = named(docs, "Deployment", f"aiplane-{component}")["spec"]["template"]["spec"]["containers"][0]
    return {e["name"]: e for e in container["env"]}


def egress_ports(docs, component):
    policy = named(docs, "NetworkPolicy", f"aiplane-{component}")
    return {p["port"] for rule in policy["spec"]["egress"] for p in rule.get("ports", [])}


def test_telemetry_is_off_by_default():
    docs = render()
    data = named(docs, "ConfigMap", "aiplane-env")["data"]
    assert "OTEL_EXPORTER_OTLP_ENDPOINT" not in data and "AIPLANE_LOG_FORMAT" not in data
    assert "OTEL_EXPORTER_OTLP_HEADERS" not in env_of(docs, "chat-api")
    assert "audit" not in yaml.safe_load(named(docs, "ConfigMap", "aiplane-files")["data"]["host-ports.yaml"])
    assert 4222 not in egress_ports(docs, "chat-api") and "AIPLANE_NATS_URL" not in env_of(docs, "chat-api")


def test_endpoint_format_and_headers_secret_reach_every_pod():
    docs = render(
        "observability.otlpEndpoint=http://collector.obs:4318", "observability.logFormat=text",
        "observability.otlpHeadersSecret.name=otlp-auth",
    )
    data = named(docs, "ConfigMap", "aiplane-env")["data"]
    assert (data["OTEL_EXPORTER_OTLP_ENDPOINT"], data["AIPLANE_LOG_FORMAT"]) == ("http://collector.obs:4318", "text")
    for component in ("chat-api", "worker-bulk", "bridge"):
        header = env_of(docs, component)["OTEL_EXPORTER_OTLP_HEADERS"]
        assert header["valueFrom"]["secretKeyRef"] == {"name": "otlp-auth", "key": "headers"}


def test_audit_sinks_become_the_audit_list_of_the_host_ports_file():
    docs = render("audit.sinks[0].adapter=log")
    ports = yaml.safe_load(named(docs, "ConfigMap", "aiplane-files")["data"]["host-ports.yaml"])
    assert ports["audit"] == [{"adapter": "log"}] and "token_verifier" in ports


def test_a_bus_sink_gives_api_pods_nats_and_nothing_else_does_change():
    docs = render("audit.sinks[0].adapter=bus")
    for component in ("chat-api", "retrieval-api", "job-api"):
        secret = env_of(docs, component)["AIPLANE_NATS_URL"]["valueFrom"]["secretKeyRef"]
        assert secret == {"name": "aiplane-nats", "key": "url"} and 4222 in egress_ports(docs, component)
    assert egress_ports(docs, "bridge") == egress_ports(render(), "bridge")


def test_a_bus_sink_without_a_bus_is_refused():
    error = render_fails("audit.sinks[0].adapter=bus", "config.events=off", "components.bridge.enabled=false")
    assert "bus sink" in error
