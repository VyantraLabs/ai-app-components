"""Offline checks for the Dockerfile and the Helm chart.

Nothing here needs a Docker daemon: most tests compare
the deploy files against the service entrypoint table in docs/DECISIONS.md and against
pyproject.toml. Rendering tests skip themselves when `helm` is missing.
"""

import inspect
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
DOCKER = ROOT / "deploy" / "docker"
CHART = ROOT / "deploy" / "helm" / "aiplane"
TEMPLATES = sorted((CHART / "templates").glob("*.yaml")) + [CHART / "templates" / "_helpers.tpl"]
VALUES = yaml.safe_load((CHART / "values.yaml").read_text())
PLATFORM_FILES = ["values-azure.yaml", "values-aws.yaml", "values-onprem.yaml"]


def entrypoint_rows() -> list[dict[str, str]]:
    """Rows of the "Entrypoints" table in the last decision: command and extras per process."""
    text = (ROOT / "docs" / "DECISIONS.md").read_text()
    section = text.split("### 3. Entrypoints", 1)[1].split("\n\n")[1]
    rows = []
    for line in section.splitlines()[2:]:
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        command = re.search(r"`(python -m [^`]+)`", cells[2]).group(1)
        extras = re.findall(r"[a-z]+", cells[3].split("(")[0])
        rows.append({"process": cells[0], "command": command, "extras": set(extras)})
    return rows


def pyproject_extras() -> set[str]:
    return set(tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["optional-dependencies"])


def build_lines() -> dict[str, set[str]]:
    lines = re.findall(r"^build (\S+) (\S+)$", (DOCKER / "build.sh").read_text(), re.MULTILINE)
    return {name: set(extras.split(",")) for name, extras in lines}


def test_entrypoint_table_is_parsed():
    commands = [row["command"] for row in entrypoint_rows()]
    assert "python -m aiplane.services.worker interactive" in commands
    assert len(commands) == 9


def test_every_extra_used_in_the_build_exists_in_pyproject():
    used = set().union(*build_lines().values())
    assert used <= pyproject_extras(), used - pyproject_extras()


def test_image_extras_match_the_decision_table():
    by_process = {row["process"]: row["extras"] for row in entrypoint_rows()}
    expected = {
        "retrieval-api": by_process["retrieval API"],
        "job-api": by_process["job API"],
        "chat-api": by_process["chat API"],
        # "Parse worker pool" decision: only the parsing pools' image carries the parsing extra
        "worker": by_process["interactive worker"] - {"parsing"},
        "worker-parse": by_process["interactive worker"],  # ingest and parse
        "bridge": by_process["bus-to-realtime bridge"] | {"pg"},  # + the job-watch store client; DECISIONS table pending the coordinator
        "migrate": by_process["schema migration"],
    }
    assert build_lines() == expected


def test_every_image_carries_the_otel_extra_and_the_apis_the_bus_extra():
    """DECISIONS 2026-12-26: the chart sets OTEL_EXPORTER_OTLP_ENDPOINT and the audit bus sink for every API pod."""
    lines = build_lines()
    assert all("otel" in extras for extras in lines.values())
    assert {"bus"} <= lines["retrieval-api"] and {"bus"} <= lines["chat-api"]


IMAGE_MODULES = {
    "retrieval-api": "aiplane.services.retrieval_api",
    "job-api": "aiplane.services.job_api",
    "chat-api": "aiplane.services.chat_api",
    "worker": "aiplane.services.worker",
    "worker-parse": "aiplane.services.worker",
    "bridge": "aiplane.services.bridge",
    "migrate": "aiplane.services.migrate",
}
# Requirement names whose import name differs, and packages that an extra's requirement installs
# without listing them (pgvector depends on numpy).
IMPORT_NAMES = {
    "pyjwt": "jwt", "pyyaml": "yaml", "python-pptx": "pptx", "python-docx": "docx", "nats-py": "nats",
    "azure-keyvault-secrets": "azure", "azure-identity": "azure",
}
TRANSITIVE = {"pgvector": {"numpy"}}
BLOCKER = """
import importlib, sys
blocked = set(sys.argv[2].split(","))
class Blocker:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in blocked:
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
sys.meta_path.insert(0, Blocker())
module = importlib.import_module(sys.argv[1])
# The migrate entrypoint imports each component's schema module only when it runs.
for step in getattr(module, "STEPS", ()):
    importlib.import_module(step.module)
"""


def top_level_names(requirements: list[str]) -> set[str]:
    names = set()
    for requirement in requirements:
        project = re.match(r"[A-Za-z0-9_.-]+", requirement).group(0).lower()
        names.add(IMPORT_NAMES.get(project, project.replace("-", "_")))
        names |= TRANSITIVE.get(project, set())
    return names


def import_with_only(
    module: str, extras: set[str], then: str = "", args: list[str] | None = None
) -> subprocess.CompletedProcess:
    """Imports `module` in a fresh interpreter where packages outside `extras` cannot be imported."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    groups = {k: v for k, v in project["optional-dependencies"].items() if k != "dev"}
    allowed = top_level_names(project["dependencies"] + [r for e in extras for r in groups[e]])
    blocked = top_level_names([r for group in groups.values() for r in group]) - allowed
    return subprocess.run(
        # the blocker stays installed while `then` runs, with `args` as its own argv
        [sys.executable, "-c", BLOCKER + "sys.argv[1:] = sys.argv[3:]\n" + then,
         module, ",".join(sorted(blocked)), *(args or [])],
        capture_output=True, text=True, check=False,
    )


@pytest.mark.parametrize("image", IMAGE_MODULES)
def test_entrypoint_imports_with_only_its_image_extras(image):
    result = import_with_only(IMAGE_MODULES[image], build_lines()[image])
    assert result.returncode == 0, result.stderr[-600:]


@pytest.mark.parametrize("image", [i for i in IMAGE_MODULES if i != "migrate"])
def test_host_port_registry_imports_with_only_its_image_extras(image):
    """Every service builds its host ports at start-up (`compose.build_host_ports` imports the registry);
    the bridge image has no psycopg and the realtime shape has no PostgreSQL, so the registry must not need it
    unless a `sqlmap` port is configured."""
    result = import_with_only(IMAGE_MODULES[image], build_lines()[image], then="importlib.import_module('aiplane.core.adapters.registry')")
    assert result.returncode == 0, result.stderr[-600:]


START_POOL = """
import asyncio, sys
from aiplane.services import worker
from aiplane.services.settings import Settings

async def main():
    # workers are not constructed: that needs a Temporal server; everything they are built from is
    worker.build_workers = lambda *args: []
    settings = Settings(mode="dev", config_path=sys.argv[1], host_ports_path=sys.argv[2],
                        packs="aiplane_packs.meetings", temporal_address="temporal.invalid:7233")
    _, res = await worker.build(settings, sys.argv[3], temporal=object())
    await res.aclose()

asyncio.run(main())
"""


@pytest.mark.parametrize("pool", ["interactive", "bulk"])
def test_pools_that_do_not_parse_start_without_the_parsing_extra(pool, tmp_path):
    ports = tmp_path / "ports.yaml"
    ports.write_text("".join(
        f'{name}: {{adapter: http, base_url: "http://host.invalid/ai"}}\n'
        for name in ("token_verifier", "principal_resolver", "document_source", "result_sink", "notification_sink")
    ))
    result = import_with_only(
        "aiplane.services.worker", build_lines()["worker"], then=START_POOL,
        args=[str(ROOT / "config" / "default.yaml"), str(ports), pool],
    )
    assert result.returncode == 0, result.stderr[-1200:]


def test_the_parsing_image_is_used_by_exactly_the_pools_that_parse():
    images = {name: c["image"] for name, c in VALUES["components"].items() if c["module"] == "aiplane.services.worker"}
    assert images == {
        "worker-interactive": "aiplane-worker", "worker-bulk": "aiplane-worker",
        "worker-ingest": "aiplane-worker", "worker-parse": "aiplane-worker-parse",
    }
    assert "parsing" not in build_lines()["worker"] and "parsing" in build_lines()["worker-parse"]


def test_parsing_images_carry_the_docling_models():
    build, final = (DOCKER / "Dockerfile").read_text().rsplit("\nFROM ", 1)
    assert re.search(r"\*,parsing,\*\).*?docling-tools models download -o /opt/docling-models", build, re.DOTALL)
    assert "COPY --from=build /opt/docling-models /opt/docling-models" in final
    assert "DOCLING_ARTIFACTS_PATH=/opt/docling-models" in final


def test_migrate_needs_more_than_retrieval_and_genflow():
    result = import_with_only(IMAGE_MODULES["migrate"], {"retrieval", "genflow"})
    assert result.returncode != 0
    assert "ModuleNotFoundError" in result.stderr


def test_the_shipped_deployment_loads_the_meetings_pack_everywhere():
    assert VALUES["config"]["packs"] == "aiplane_packs.meetings"
    for template in ("configmaps.yaml", "migrate.yaml"):
        text = (CHART / "templates" / template).read_text()
        assert "AIPLANE_PACKS" in text and ".Values.config.packs" in text, template
    assert "src/aiplane_packs" in (ROOT / "pyproject.toml").read_text()


def python_m_commands(text: str) -> set[str]:
    return set(re.findall(r"python -m (aiplane[\w.]*)", text))


def test_modules_referenced_in_deploy_files_are_in_the_decision_table():
    table_modules = {row["command"].split()[2] for row in entrypoint_rows()}
    deploy_text = "\n".join(
        p.read_text() for p in (ROOT / "deploy").rglob("*") if p.is_file() and "compose" not in p.parts and "__pycache__" not in p.parts
    )
    values_modules = {c["module"] for c in VALUES["components"].values()} | {"aiplane.services.migrate"}
    referenced = python_m_commands(deploy_text) | values_modules
    assert referenced <= table_modules, referenced - table_modules


def test_each_component_runs_a_command_from_the_decision_table():
    table = {row["command"] for row in entrypoint_rows()}
    for name, component in VALUES["components"].items():
        command = " ".join(["python", "-m", component["module"], *component["args"]])
        assert command in table, f"{name}: {command}"
    assert len(VALUES["components"]) == len(table) - 1  # every row except migrate


def test_dockerfile_is_multistage_non_root_and_bakes_nothing():
    text = (DOCKER / "Dockerfile").read_text()
    assert len(re.findall(r"^FROM ", text, re.MULTILINE)) == 2
    assert re.search(r"^USER 10001:10001$", text, re.MULTILINE)
    assert "PYTHONDONTWRITEBYTECODE=1" in text and "PYTHONUNBUFFERED=1" in text
    final = text.rsplit("\nFROM ", 1)[1]
    assert "apt-get" not in final and "gcc" not in final and "uv " not in final
    assert "COPY config" not in text
    assert not re.search(r"^(ENV|ARG)\s+\w*(KEY|TOKEN|PASSWORD|SECRET|URL)\w*", text, re.MULTILINE | re.IGNORECASE)
    assert (ROOT / ".dockerignore").read_text().startswith("#")


def test_platform_values_only_override_keys_that_exist():
    free_form = {("serviceAccount", "annotations"), ("podLabels",), ("ingress", "annotations")}

    def check(override: dict, base: dict, path: tuple[str, ...]) -> None:
        for key, value in override.items():
            assert key in base, f"{'.'.join(path + (key,))} is not in values.yaml"
            if isinstance(value, dict) and path + (key,) not in free_form:
                check(value, base[key], path + (key,))

    for name in PLATFORM_FILES:
        check(yaml.safe_load((CHART / name).read_text()), VALUES, ())


def lookup(path: str):
    node = VALUES
    for part in path.split("."):
        assert isinstance(node, dict) and part in node, f".Values.{path} is not in values.yaml"
        node = node[part]


def test_every_values_path_used_in_templates_exists():
    for template in TEMPLATES:
        for path in re.findall(r"\.Values\.([A-Za-z][\w.]*)", template.read_text()):
            lookup(path.rstrip("."))


def test_every_component_field_used_in_templates_exists():
    per_kind = {"autoscaling": "api", "keda": "worker"}
    for template in TEMPLATES:
        for field in set(re.findall(r"\$c\.(\w+)", template.read_text())):
            for name, component in VALUES["components"].items():
                if field in per_kind and component["kind"] != per_kind[field]:
                    continue
                assert field in component, f"{template.name}: {name} lacks {field}"


def test_component_egress_and_mounts_use_known_names():
    egress = set(VALUES["network"]["egress"])
    for name, component in VALUES["components"].items():
        assert set(component["egress"]) <= egress, name
        assert set(component["mounts"]) <= {"platformConfig", "hostPorts", "rateLimits", "connectors"}, name


def test_job_api_has_what_the_source_routes_need():
    job = VALUES["components"]["job-api"]
    assert {"platformConfig", "connectors"} <= set(job["mounts"])
    assert {"postgres", "connectors"} <= set(job["egress"])
    assert job["secretEnv"]["AIPLANE_PG_URL"]["name"] == "aiplane-job-db"
    assert "connectors" in build_lines()["job-api"]


def test_connector_hosts_are_reachable_only_from_chat_the_workers_and_the_source_routes():
    allowed = {n for n, c in VALUES["components"].items() if "connectors" in c["egress"]}
    assert allowed == {"chat-api", "job-api", "worker-interactive", "worker-bulk", "worker-ingest"}  # never parse
    # A component that may reach connector hosts also gets the manifests, and nothing else does.
    assert allowed == {n for n, c in VALUES["components"].items() if "connectors" in c["mounts"]}


def test_connector_only_egress_is_skipped_while_connectors_are_off():
    policies = (CHART / "templates" / "networkpolicies.yaml").read_text()
    assert 'or (eq . "connectors") (and (eq $name "job-api") (eq . "postgres"))' in policies
    # A vault secret store is reached through the connector rule, so it keeps that one open.
    assert 'or $.Values.files.connectorManifests (and (eq . "connectors") $.Values.config.secretStore)' in policies
    assert "if or (and (not $forConnectors) (not $forBucket)) $inUse (and $forBucket $.Values.config.stagingS3Bucket)" in policies


def test_secrets_are_references_never_values():
    refs = [c["secretEnv"] for c in VALUES["components"].values()] + [VALUES["migrate"]["secretEnv"]]
    for secret_env in refs:
        for variable, ref in secret_env.items():
            assert variable.startswith(("AIPLANE_", "AWS_")), variable
            assert set(ref) <= {"name", "key", "optional"} and {"name", "key"} <= set(ref), variable
    literal_env = re.findall(r"- name: (\S+)\n\s+value:", (CHART / "templates" / "deployments.yaml").read_text())
    secret_names = {v for c in VALUES["components"].values() for v in c["secretEnv"]}
    assert secret_names.isdisjoint(literal_env)


def test_mode_is_pinned_to_production_in_templates_and_not_a_value():
    assert "mode" not in {k.lower() for k in VALUES["config"]}
    assert "AIPLANE_MODE" not in (CHART / "templates" / "configmaps.yaml").read_text()
    for template in ("deployments.yaml", "migrate.yaml"):
        text = (CHART / "templates" / template).read_text()
        assert re.search(r"name: AIPLANE_MODE\n\s+value: production\n", text), template
    assert not re.search(r"AIPLANE_MODE", (CHART / "values.yaml").read_text().replace("AIPLANE_MODE is not here", ""))


def test_worker_scaling_floors():
    workers = VALUES["components"]
    assert workers["worker-bulk"]["keda"]["minReplicaCount"] == 0
    assert workers["worker-interactive"]["keda"]["minReplicaCount"] >= 1
    names = ("worker-interactive", "worker-bulk", "worker-ingest", "worker-parse")
    queues = {n: workers[n]["keda"]["taskQueue"] for n in names}
    assert queues == {
        "worker-parse": "aiplane-parse",
        "worker-interactive": "aiplane-interactive",
        "worker-bulk": "aiplane-bulk",
        "worker-ingest": "aiplane-ingest",
    }


def test_keda_is_off_by_default_and_uses_documented_trigger_fields():
    # Field names from https://keda.sh/docs/latest/scalers/temporal/ (read 2026-12-18).
    documented = {
        "endpoint", "taskQueue", "endpointFromEnv", "namespace", "activationTargetQueueSize",
        "targetQueueSize", "queueTypes", "workerDeploymentName", "workerDeploymentBuildId",
        "includeRunningWorkflowCount", "workflowTaskQueueForCount", "apiKeyFromEnv",
        "minConnectTimeout", "unsafeSsl", "tlsServerName", "enableTLS",
    }
    assert VALUES["keda"]["enabled"] is False
    text = (CHART / "templates" / "keda.yaml").read_text()
    assert "type: temporal" in text
    metadata = text.split("metadata:\n        ", 1)[1].split("{{- with")[0]
    used = set(re.findall(r"^\s*(\w+):", metadata, re.MULTILINE))
    assert used <= documented, used - documented


def test_template_blocks_are_balanced():
    opens = re.compile(r"{{-?\s*(if|range|with|define)\b")
    ends = re.compile(r"{{-?\s*end\s*-?}}")
    for template in TEMPLATES:
        text = re.sub(r"{{-?\s*/\*.*?\*/\s*-?}}", "", template.read_text(), flags=re.DOTALL)
        assert len(opens.findall(text)) == len(ends.findall(text)), template.name


def test_pod_hardening_is_in_the_workload_templates():
    for template in ("deployments.yaml", "migrate.yaml"):
        text = (CHART / "templates" / template).read_text()
        for required in ("runAsNonRoot: true", "readOnlyRootFilesystem: true", "drop: [ALL]",
                         "type: RuntimeDefault", "allowPrivilegeEscalation: false"):
            assert required in text, f"{template}: {required}"


def test_probes_use_the_decision_endpoints():
    text = (CHART / "templates" / "deployments.yaml").read_text()
    assert "path: /healthz" in text and "path: /readyz" in text


def merged_platform_values(values_file: str) -> dict:
    """values.yaml with a platform file applied the way Helm does: maps merge, lists replace."""
    def merge(base, override):
        if isinstance(base, dict) and isinstance(override, dict):
            return {k: merge(base.get(k), v) if k in base else v for k, v in override.items()} | {
                k: v for k, v in base.items() if k not in override
            }
        return override

    return merge(VALUES, yaml.safe_load((CHART / values_file).read_text()))


@pytest.mark.parametrize("values_file", PLATFORM_FILES)
def test_platform_files_satisfy_the_network_guards(values_file):
    values = merged_platform_values(values_file)
    network = values["network"]
    assert network["apiIngressFrom"] or network["allowAnyIngress"]
    targets = {t for c in values["components"].values() if c["enabled"] for t in c["egress"]} | {"postgres"}
    for target in targets:
        egress = network["egress"][target]
        assert egress["to"] or egress["allowAnyDestination"], target


def test_defaults_do_not_allow_any_address():
    assert VALUES["network"]["apiIngressFrom"] == [] and VALUES["network"]["allowAnyIngress"] is False
    for name, target in VALUES["network"]["egress"].items():
        assert target["allowAnyDestination"] is False, name
        assert name == "connectors" or target["to"] == [], name


def test_templates_refuse_to_render_open_network_policies():
    helpers = (CHART / "templates" / "_helpers.tpl").read_text()
    assert re.search(r"not \.target\.to\) \(not \.target\.allowAnyDestination.*?fail", helpers, re.DOTALL)
    policies = (CHART / "templates" / "networkpolicies.yaml").read_text()
    assert 'include "aiplane.requireDestination"' in policies
    assert re.search(r"not \(or \$\.Values\.network\.apiIngressFrom \$\.Values\.network\.allowAnyIngress\).*?fail", policies, re.DOTALL)
    assert 'include "aiplane.requireDestination"' in (CHART / "templates" / "migrate.yaml").read_text()


def test_connector_egress_excludes_private_shared_and_link_local_ranges():
    peers = [peer["ipBlock"] for peer in VALUES["network"]["egress"]["connectors"]["to"]]
    excluded = {cidr: block["cidr"] for block in peers for cidr in block["except"]}
    for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10", "169.254.0.0/16"):
        assert excluded[cidr] == "0.0.0.0/0", cidr
    for cidr in ("fc00::/7", "fe80::/10"):
        assert excluded[cidr] == "::/0", cidr


def test_mode_cannot_be_overridden_through_secret_env():
    helpers = (CHART / "templates" / "_helpers.tpl").read_text()
    assert re.search(r'hasKey \.secretEnv "AIPLANE_MODE".*?fail', helpers, re.DOTALL)
    for template in ("deployments.yaml", "migrate.yaml"):
        assert 'include "aiplane.forbidModeOverride"' in (CHART / "templates" / template).read_text(), template
    for secret_env in [c["secretEnv"] for c in VALUES["components"].values()] + [VALUES["migrate"]["secretEnv"]]:
        assert "AIPLANE_MODE" not in secret_env


def test_external_secrets_for_the_migrate_job_are_hooks_that_run_first():
    text = (CHART / "templates" / "externalsecrets.yaml").read_text()
    weight = int(re.search(r'helm.sh/hook-weight: "(-?\d+)"', text).group(1))
    job_weight = int(re.search(r'helm.sh/hook-weight: "(-?\d+)"', (CHART / "templates" / "migrate.yaml").read_text().split("kind: Job")[1]).group(1))
    assert weight < job_weight
    assert "helm.sh/hook: pre-install,pre-upgrade" in text
    assert "helm.sh/hook-delete-policy: before-hook-creation" in text
    assert "has .secretName $migrateSecrets" in text


def test_bridge_requires_the_centrifugo_api_url():
    text = (CHART / "templates" / "configmaps.yaml").read_text()
    assert re.search(r"components\.bridge\.enabled.*?required \"config\.centrifugoApiUrl", text, re.DOTALL)


def test_api_pods_sleep_before_stopping_and_ingress_can_carry_tls():
    deployments = (CHART / "templates" / "deployments.yaml").read_text()
    assert re.search(r'if \$isApi.*?preStop:.*?command: \["sleep"', deployments, re.DOTALL)
    assert VALUES["apiPreStopSleepS"] < min(
        c["terminationGracePeriodSeconds"] for c in VALUES["components"].values() if c["kind"] == "api"
    )
    assert VALUES["ingress"]["tls"] == []
    assert ".Values.ingress.tls" in (CHART / "templates" / "ingress.yaml").read_text()


def test_encodings_baked_into_the_image_are_the_ones_the_default_config_uses():
    text = (DOCKER / "Dockerfile").read_text()
    default = re.search(r"^ARG ENCODINGS=(.+)$", text, re.MULTILINE).group(1).split()
    config = yaml.safe_load((ROOT / "config" / "default.yaml").read_text())
    assert set(default) == {m["tokenizer"] for m in config["models"].values() if m.get("tokenizer")}
    final = text.rsplit("\nFROM ", 1)[1]
    assert "TIKTOKEN_CACHE_DIR=/opt/tiktoken-cache" in final
    assert "COPY --from=build /opt/tiktoken-cache /opt/tiktoken-cache" in final
    assert "ctxbuild" in text.split("AS build", 1)[1].split("\nFROM ", 1)[0]


def test_tiktoken_reads_its_cache_directory_from_the_variable_the_image_sets():
    load = pytest.importorskip("tiktoken.load")
    source = inspect.getsource(load.read_file_cached)
    assert 'os.environ["TIKTOKEN_CACHE_DIR"]' in source
    assert "hashlib.sha1(blobpath.encode())" in source


def mib(quantity: str) -> int:
    return int(quantity[:-2]) * {"Mi": 1, "Gi": 1024}[quantity[-2:]]


def test_the_parse_worker_holds_only_what_parsing_needs():
    parse = VALUES["components"]["worker-parse"]
    assert parse["args"] == ["parse"]
    assert parse["egress"] == ["postgres", "redis", "temporal", "nats", "hostApi", "s3"]  # it reads the staged bytes
    assert parse["mounts"] == ["platformConfig", "hostPorts"]  # no rateLimits (T53); hostPorts: see the next test
    bridge = VALUES["components"]["bridge"]
    assert "hostPorts" in bridge["mounts"] and "hostApi" in bridge["egress"]
    assert bridge["secretEnv"]["AIPLANE_SECRET_HOST_API_TOKEN"] == {"name": "aiplane-host-api", "key": "token"}
    assert set(parse["secretEnv"]) == {
        "AIPLANE_PG_URL", "AIPLANE_REDIS_URL", "AIPLANE_NATS_URL", "AIPLANE_SECRET_HOST_API_TOKEN",
        "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
    }
    assert parse["resources"]["requests"] == {"cpu": 2, "memory": "4Gi"}
    assert parse["resources"]["limits"] == {"cpu": 2, "memory": "4Gi"}
    assert parse["keda"] == {
        "minReplicaCount": 1, "maxReplicaCount": 20, "taskQueue": "aiplane-parse",
        "targetQueueSize": 2, "activationTargetQueueSize": 0,
    }
    assert parse["terminationGracePeriodSeconds"] == 240 > VALUES["config"]["parseTimeoutS"] + 20


def test_parse_memory_fits_the_pod_that_parses():
    config = VALUES["config"]
    component = VALUES["components"]["worker-parse"]
    needed = config["parseMemoryMib"] * config["parseSlots"] + 1024
    assert needed <= mib(component["resources"]["limits"]["memory"])
    assert component["resources"]["requests"]["memory"] == "4Gi"


def test_the_ingest_pod_parses_nothing_so_it_is_small():
    resources = VALUES["components"]["worker-ingest"]["resources"]
    assert mib(resources["limits"]["memory"]) <= 1536 < mib(VALUES["components"]["worker-parse"]["resources"]["limits"]["memory"])
    assert resources["requests"]["memory"] == resources["limits"]["memory"]
    assert resources["requests"]["cpu"] == "500m" and resources["limits"]["cpu"] == 1


def test_parsing_uses_as_many_threads_as_its_pod_has_cpus():
    resources = VALUES["components"]["worker-parse"]["resources"]
    assert VALUES["config"]["parseThreads"] == resources["requests"]["cpu"] == resources["limits"]["cpu"] == 2
    text = (CHART / "templates" / "configmaps.yaml").read_text()
    block = text.split(".Values.config.parseThreads }}", 1)[1].split("{{- end }}")[0]
    assert "OMP_NUM_THREADS:" in block and "DOCLING_NUM_THREADS:" in block


def test_parsing_images_never_call_the_model_hub():
    final = (DOCKER / "Dockerfile").read_text().rsplit("\nFROM ", 1)[1]
    assert "HF_HUB_OFFLINE=1" in final


def test_parse_limits_reach_every_pod_as_the_code_defaults():
    from aiplane.services.settings import Settings

    config, defaults = VALUES["config"], Settings()
    assert (config["parseTimeoutS"], config["parseMemoryMib"], config["parseSlots"]) == (
        defaults.parse_timeout_s, defaults.parse_memory_mib, defaults.parse_slots)
    text = (CHART / "templates" / "configmaps.yaml").read_text()
    for name, value in (("AIPLANE_PARSE_TIMEOUT_S", "parseTimeoutS"), ("AIPLANE_PARSE_MEMORY_MIB", "parseMemoryMib"),
                        ("AIPLANE_PARSE_SLOTS", "parseSlots")):
        assert re.search(rf"\.Values\.config\.{value} \}}\}}\s+{name}: ", text), name


HELM = shutil.which("helm")
HELM_SETS = [
    "--set", "image.repository=registry.test/aiplane",
    "--set", "migrate.embeddingDim=1536",
    "--set", "config.centrifugoApiUrl=http://centrifugo.test:8000",
    "--set", "config.temporalAddress=temporal.test:7233",
    "--set", "keda.enabled=true",
    "--set-file", f"files.platformConfig={ROOT / 'config' / 'default.yaml'}",
]


def helm(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["helm", *args], capture_output=True, text=True, check=False)


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
@pytest.mark.parametrize("values_file", PLATFORM_FILES)
def test_helm_lint_and_template_are_clean(values_file):
    args = [str(CHART), "-f", str(CHART / values_file), *HELM_SETS]
    assert helm("lint", *args).returncode == 0
    rendered = helm("template", "aiplane", *args)
    assert rendered.returncode == 0, rendered.stderr
    docs = [d for d in yaml.safe_load_all(rendered.stdout) if d]
    kinds = [d["kind"] for d in docs]
    assert kinds.count("Deployment") == 8
    assert kinds.count("HorizontalPodAutoscaler") == 3
    assert kinds.count("ScaledObject") == 4
    assert kinds.count("PodDisruptionBudget") == 8
    assert kinds.count("Job") == 1
    for deployment in (d for d in docs if d["kind"] == "Deployment"):
        container = deployment["spec"]["template"]["spec"]["containers"][0]
        modes = [e["value"] for e in container["env"] if e["name"] == "AIPLANE_MODE"]
        assert modes == ["production"]


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_parse_limits_are_rendered():
    args = [str(CHART), "-f", str(CHART / "values-onprem.yaml"), *HELM_SETS]
    docs = [d for d in yaml.safe_load_all(helm("template", "aiplane", *args).stdout) if d]
    [env] = [d["data"] for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "aiplane-env"]
    assert (env["AIPLANE_PARSE_TIMEOUT_S"], env["AIPLANE_PARSE_MEMORY_MIB"], env["AIPLANE_PARSE_SLOTS"]) == (
        "180", "3072", "1")
    assert (env["OMP_NUM_THREADS"], env["DOCLING_NUM_THREADS"]) == ("2", "2")


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_the_chart_refuses_workers_without_a_parse_worker():
    base = [str(CHART), "-f", str(CHART / "values-onprem.yaml"), *HELM_SETS,
            "--set", "components.worker-parse.enabled=false"]
    refused = helm("template", "aiplane", *base)
    assert refused.returncode != 0 and "worker-parse" in refused.stderr
    others = [f"components.worker-{pool}.enabled=false" for pool in ("interactive", "bulk", "ingest")]
    without_workers = helm("template", "aiplane", *base, *[a for s in others for a in ("--set", s)])
    assert without_workers.returncode == 0, without_workers.stderr


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_a_disabled_component_renders_nothing():
    args = [str(CHART), *HELM_SETS, "--set", "components.bridge.enabled=false"]
    docs = [d for d in yaml.safe_load_all(helm("template", "aiplane", *args).stdout) if d]
    assert not [d for d in docs if d["metadata"]["name"] == "aiplane-bridge"]


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_chart_refuses_open_network_policies_and_mode_overrides():
    base = [str(CHART), *HELM_SETS]
    open_network = helm("template", "aiplane", *base)
    assert open_network.returncode != 0 and "allowAnyDestination" in open_network.stderr
    platform = [*base, "-f", str(CHART / "values-onprem.yaml")]
    override = helm("template", "aiplane", *platform, "--set", "components.chat-api.secretEnv.AIPLANE_MODE.name=x")
    assert override.returncode != 0 and "AIPLANE_MODE" in override.stderr
    no_bridge_url = helm("template", "aiplane", *platform, "--set", "config.centrifugoApiUrl=")
    assert no_bridge_url.returncode != 0 and "centrifugoApiUrl" in no_bridge_url.stderr


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_connector_egress_is_rendered_only_with_manifests():
    def job_and_chat_ports(*extra: str) -> list[set[int]]:
        args = [str(CHART), "-f", str(CHART / "values-onprem.yaml"), *HELM_SETS, *extra]
        rendered = helm("template", "aiplane", *args)
        assert rendered.returncode == 0, rendered.stderr
        policies = {
            d["metadata"]["name"]: d
            for d in yaml.safe_load_all(rendered.stdout)
            if d and d["kind"] == "NetworkPolicy"
        }
        return [
            {p["port"] for rule in policies[f"aiplane-{name}"]["spec"]["egress"] for p in rule["ports"]}
            for name in ("job-api", "chat-api")
        ]

    job, chat = job_and_chat_ports()
    assert not {443, 5432} & job
    assert 5432 in chat
    job, _ = job_and_chat_ports("--set-string", "files.connectorManifests.m\\.yaml=name: m")
    assert {443, 5432} <= job


def test_images_install_cpu_torch():
    # docling depends on torch, and the PyPI Linux wheel brings gigabytes of CUDA libraries.
    text = (DOCKER / "Dockerfile").read_text()
    assert re.search(r"uv pip install --torch-backend=cpu ", text)


def test_final_stage_removes_the_base_image_pip():
    final = (DOCKER / "Dockerfile").read_text().rsplit("\nFROM ", 1)[1]
    assert "/usr/local/bin/python -m pip uninstall -y setuptools wheel pip" in final


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_temporal_tls_reaches_pods_as_environment_variables_and_no_secret_is_mounted():
    args = [str(CHART), "-f", str(CHART / "values-onprem.yaml"), *HELM_SETS, "--set", "temporalTlsSecret=temporal-client"]
    rendered = helm("template", "aiplane", *args)
    assert rendered.returncode == 0, rendered.stderr
    pods = {d["metadata"]["name"].removeprefix("aiplane-"): d["spec"]["template"]["spec"]
            for d in yaml.safe_load_all(rendered.stdout) if d and d["kind"] == "Deployment"}
    for name in ("worker-parse", "worker-ingest", "worker-interactive", "worker-bulk", "job-api"):
        volumes = pods[name]["volumes"]
        assert not [v for v in volumes if "secret" in v or "projected" in v], name
        env = {e["name"]: e.get("valueFrom", {}).get("secretKeyRef") for e in pods[name]["containers"][0]["env"]}
        for variable, key in (("CERT", "tls.crt"), ("KEY", "tls.key"), ("CA", "ca.crt")):
            ref = env[f"AIPLANE_TEMPORAL_TLS_{variable}"]
            assert (ref["name"], ref["key"]) == ("temporal-client", key), name
        assert env["AIPLANE_TEMPORAL_TLS_CA"]["optional"] is True
        assert not [e for e in env if e.startswith("AIPLANE_TEMPORAL_TLS_") and e.endswith("_PATH")]
    assert "AIPLANE_TEMPORAL_TLS_KEY" not in str(pods["chat-api"])


AZURE_LABEL = "azure.workload.identity/use"
IDENTITY = [
    "--set-string", r"podLabels.azure\.workload\.identity/use=true", "--set-string", "podLabels.team=ai",
    "--set", r"serviceAccount.annotations.azure\.workload\.identity/client-id=shared-client",
    "--set", r"serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::1:role/shared",
    "--set", "config.secretStore=aws_secrets_manager",
]


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
@pytest.mark.parametrize("values_file", PLATFORM_FILES)
def test_the_parse_worker_gets_no_cloud_identity(values_file):
    rendered = helm("template", "aiplane", str(CHART), "-f", str(CHART / values_file), *HELM_SETS, *IDENTITY)
    assert rendered.returncode == 0, rendered.stderr
    docs = [d for d in yaml.safe_load_all(rendered.stdout) if d]
    pods = {d["metadata"]["name"]: d["spec"]["template"] for d in docs if d["kind"] == "Deployment"}
    accounts = {d["metadata"]["name"]: d["metadata"] for d in docs if d["kind"] == "ServiceAccount"}

    parse = pods["aiplane-worker-parse"]
    assert AZURE_LABEL not in parse["metadata"]["labels"] and parse["metadata"]["labels"]["team"] == "ai"
    assert parse["spec"]["serviceAccountName"] == "aiplane-worker-parse"
    assert "annotations" not in accounts["aiplane-worker-parse"]
    # the token it would need a vault for already arrives as a variable
    env = {e["name"]: e.get("value") for e in parse["spec"]["containers"][0]["env"]}
    assert env["AIPLANE_SECRET_STORE"] == "env" and "AIPLANE_SECRET_HOST_API_TOKEN" in env

    other = pods["aiplane-worker-ingest"]
    assert other["metadata"]["labels"][AZURE_LABEL] == "true"
    assert len(accounts["aiplane-worker-ingest"]["annotations"]) == 2
    assert "AIPLANE_SECRET_STORE" not in {e["name"] for e in other["spec"]["containers"][0]["env"]}


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_the_chart_refuses_an_identity_for_the_parse_worker():
    refused = helm("template", "aiplane", str(CHART), "-f", str(CHART / "values-aws.yaml"), *HELM_SETS,
                   "--set", r"components.worker-parse.serviceAccountAnnotations.eks\.amazonaws\.com/role-arn=x")
    assert refused.returncode != 0 and "worker-parse gets no cloud identity" in refused.stderr


STAGING = ["--set", "config.stagingS3Bucket=stage-bucket", "--set", "config.stagingS3Endpoint=http://minio.test:9000"]
S3_USERS = {"aiplane-job-api", "aiplane-worker-ingest", "aiplane-worker-parse"}


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
@pytest.mark.parametrize("values_file", PLATFORM_FILES)
def test_the_staging_bucket_reaches_the_pods_that_sync_sources_and_only_they_get_its_egress(values_file):
    s3_peers = yaml.safe_load((CHART / values_file).read_text())["network"]["egress"]["s3"]["to"]

    def render(*extra: str) -> list[dict]:
        rendered = helm("template", "aiplane", str(CHART), "-f", str(CHART / values_file), *HELM_SETS, *extra)
        assert rendered.returncode == 0, rendered.stderr
        return [d for d in yaml.safe_load_all(rendered.stdout) if d]

    def s3_users(docs: list[dict]) -> set[str]:
        return {d["metadata"]["name"] for d in docs if d["kind"] == "NetworkPolicy"
                and any(rule.get("to") == s3_peers for rule in d["spec"].get("egress", []))}

    docs = render(*STAGING)
    [env] = [d["data"] for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "aiplane-env"]
    assert (env["AIPLANE_STAGING_S3_BUCKET"], env["AIPLANE_STAGING_S3_ENDPOINT"]) == (
        "stage-bucket", "http://minio.test:9000")
    assert s3_users(docs) == S3_USERS
    pods = {d["metadata"]["name"]: d["spec"]["template"]["spec"]["containers"][0]
            for d in docs if d["kind"] == "Deployment"}
    for name in S3_USERS:
        variables = {e["name"]: e for e in pods[name]["env"]}
        for variable in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):  # references, never values
            assert "value" not in variables[variable] and variables[variable]["valueFrom"]["secretKeyRef"]["optional"]
    assert "AWS_ACCESS_KEY_ID" not in {e["name"] for e in pods["aiplane-chat-api"]["env"]}

    off = render()
    [env] = [d["data"] for d in off if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "aiplane-env"]
    assert "AIPLANE_STAGING_S3_BUCKET" not in env and not s3_users(off)


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_the_chart_refuses_the_staging_bucket_without_an_s3_destination():
    open_elsewhere = [a for t in ("postgres", "redis", "temporal", "nats", "gateway", "hostApi", "centrifugo")
                      for a in ("--set", f"network.egress.{t}.allowAnyDestination=true")]
    args = [str(CHART), *HELM_SETS, "--set", "network.allowAnyIngress=true", *open_elsewhere]
    assert helm("template", "aiplane", *args).returncode == 0
    refused = helm("template", "aiplane", *args, *STAGING)
    assert refused.returncode != 0 and "network.egress.s3.to is empty" in refused.stderr


# ---- T53 database role of the parse worker

def rendered_docs(*extra: str, values_file: str = "values-onprem.yaml") -> list[dict]:
    rendered = helm("template", "aiplane", str(CHART), "-f", str(CHART / values_file), *HELM_SETS, *extra)
    assert rendered.returncode == 0, rendered.stderr
    return [d for d in yaml.safe_load_all(rendered.stdout) if d]


def deployments(docs: list[dict]) -> dict[str, dict]:
    return {d["metadata"]["name"].removeprefix("aiplane-"): d["spec"]["template"]["spec"] for d in docs if d["kind"] == "Deployment"}


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_only_the_parse_worker_uses_the_parse_database_role():
    pods = deployments(rendered_docs())
    secrets = {name: {e["valueFrom"]["secretKeyRef"]["name"]: e["valueFrom"]["secretKeyRef"] for e in pod["containers"][0]["env"]
                      if "valueFrom" in e and "secretKeyRef" in e["valueFrom"]} for name, pod in pods.items()}
    assert [n for n, s in secrets.items() if "aiplane-parse-db" in s] == ["worker-parse"]
    assert "aiplane-worker-db" not in secrets["worker-parse"]
    pg = secrets["worker-parse"]["aiplane-parse-db"]
    assert pg["key"] == "url" and not pg.get("optional")
    env = {e["name"]: e for e in pods["worker-parse"]["containers"][0]["env"]}
    assert env["AIPLANE_PG_URL"]["valueFrom"]["secretKeyRef"]["name"] == "aiplane-parse-db"
    assert "AIPLANE_RATE_LIMITS_PATH" not in env
    items = [i["key"] for v in pods["worker-parse"]["volumes"] if "configMap" in v for i in v["configMap"].get("items", [])]
    assert "rate-limits.yaml" not in items
    assert "AIPLANE_RATE_LIMITS_PATH" in {e["name"] for e in pods["worker-ingest"]["containers"][0]["env"]}


# ---- Redis or Valkey wording (the key names stay)

def test_overlays_name_valkey_for_onprem_and_aws_and_redis_for_azure():
    text = {f: (CHART / f).read_text() for f in PLATFORM_FILES}
    assert "Valkey" in text["values-onprem.yaml"] and "Valkey" in text["values-aws.yaml"]
    assert "Valkey" not in text["values-azure.yaml"] and "Redis" in text["values-azure.yaml"]
    assert "Redis or Valkey" in (CHART / "values.yaml").read_text()
    assert "redis" in VALUES["network"]["egress"]
    readme = (ROOT / "deploy" / "README.md").read_text()
    assert "redis://valkey.data.svc:6379" in readme and "redis://redis.data.svc" not in readme


# ---- image digests

DIGEST = "sha256:" + "ab" * 32
OTHER = "sha256:" + "cd" * 32


def images(docs: list[dict]) -> dict[str, str]:
    out = {n: p["containers"][0]["image"] for n, p in deployments(docs).items()}
    [job] = [d for d in docs if d["kind"] == "Job"]
    out["migrate"] = job["spec"]["template"]["spec"]["containers"][0]["image"]
    return out


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_images_fall_back_to_the_tag_without_a_digest():
    found = images(rendered_docs("--set", "image.tag=1.2.3"))
    assert found["job-api"] == "registry.test/aiplane/aiplane-job-api:1.2.3"
    assert found["migrate"] == "registry.test/aiplane/aiplane-migrate:1.2.3"


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_a_digest_replaces_the_tag_per_image_and_a_component_digest_wins():
    found = images(rendered_docs(
        "--set", "image.tag=1.2.3",
        "--set", f"image.digests.aiplane-worker={DIGEST}",
        "--set", f"image.digests.aiplane-migrate={DIGEST}",
        "--set", f"components.worker-bulk.digest={OTHER}",
        "--set", f"migrate.digest={OTHER}"))
    assert found["worker-interactive"] == f"registry.test/aiplane/aiplane-worker@{DIGEST}"
    assert found["worker-ingest"] == f"registry.test/aiplane/aiplane-worker@{DIGEST}"
    assert found["worker-bulk"] == f"registry.test/aiplane/aiplane-worker@{OTHER}"
    assert found["migrate"] == f"registry.test/aiplane/aiplane-migrate@{OTHER}"
    assert found["job-api"].endswith("aiplane-job-api:1.2.3")  # other images keep the tag


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
@pytest.mark.parametrize("bad", ["sha256:abc", "sha1:" + "ab" * 32, "sha256:" + "AB" * 32, "ab" * 32, "sha256:" + "ab" * 32 + "0"])
@pytest.mark.parametrize("where", ["image.digests.aiplane-job-api", "components.job-api.digest", "migrate.digest"])
def test_a_malformed_digest_fails_the_render(where, bad):
    refused = helm("template", "aiplane", str(CHART), "-f", str(CHART / "values-onprem.yaml"), *HELM_SETS, "--set", f"{where}={bad}")
    assert refused.returncode != 0 and "is not of the form sha256" in refused.stderr


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_require_digest_refuses_any_image_without_one():
    base = [str(CHART), "-f", str(CHART / "values-onprem.yaml"), *HELM_SETS, "--set", "image.requireDigest=true"]
    refused = helm("template", "aiplane", *base)
    assert refused.returncode != 0 and "image.requireDigest is true" in refused.stderr
    digests = [a for n in ("retrieval-api", "job-api", "chat-api", "worker", "worker-parse", "bridge", "migrate")
               for a in ("--set", f"image.digests.aiplane-{n}={DIGEST}")]
    ok = helm("template", "aiplane", *base, *digests)
    assert ok.returncode == 0, ok.stderr
    assert all("@sha256:" in i for i in images([d for d in yaml.safe_load_all(ok.stdout) if d]).values())
    # the migrate Job counts, and so does a component that is the only one lacking a digest
    one_short = helm("template", "aiplane", *base, *digests[:-2])
    assert one_short.returncode != 0 and "aiplane-migrate has no digest" in one_short.stderr
    # a disabled component needs none
    off = helm("template", "aiplane", *base, *digests[:-4], "--set", "components.bridge.enabled=false", "--set", f"image.digests.aiplane-migrate={DIGEST}")
    assert off.returncode == 0, off.stderr


def test_require_digest_defaults_to_false_and_values_name_no_digest():
    assert VALUES["image"]["requireDigest"] is False and VALUES["image"]["digests"] == {}


# ---- node placement

SELECTOR = {"aiplane/landlock": "true"}
TOLERATION = {"key": "dedicated", "operator": "Equal", "value": "parse", "effect": "NoSchedule"}
AFFINITY = {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
    {"matchExpressions": [{"key": "aiplane/landlock", "operator": "In", "values": ["true"]}]}]}}}


def pod_specs(docs: list[dict]) -> dict[str, dict]:
    specs = deployments(docs)
    [job] = [d for d in docs if d["kind"] == "Job"]
    specs["migrate"] = job["spec"]["template"]["spec"]
    return specs


def placement(spec: dict) -> tuple:
    return spec.get("nodeSelector"), spec.get("tolerations"), spec.get("affinity")


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_placement_is_absent_by_default():
    for name, spec in pod_specs(rendered_docs()).items():
        assert placement(spec) == (None, None, None), name


def test_the_chart_renders_every_workload_through_one_placement_helper():
    assert not (CHART / "templates" / "cronjob.yaml").exists()
    for template in ("deployments.yaml", "migrate.yaml"):
        assert 'include "aiplane.scheduling"' in (CHART / "templates" / template).read_text(), template
    for template in TEMPLATES:
        assert not re.search(r"^kind: CronJob", template.read_text(), re.MULTILINE), "a CronJob needs the placement helper too"
    for component in [*VALUES["components"].values(), VALUES["migrate"]]:
        assert (component["nodeSelector"], component["tolerations"], component["affinity"]) == ({}, [], {})
    assert VALUES["scheduling"] == {"nodeSelector": {}, "tolerations": [], "affinity": {}}


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_the_global_placement_reaches_every_pod_including_the_migrate_job():
    specs = pod_specs(rendered_docs(
        "--set", "scheduling.nodeSelector.pool=aiplane", "--set", "scheduling.tolerations[0].key=dedicated",
        "--set", "scheduling.tolerations[0].operator=Exists",
        "--set", "scheduling.affinity.podAntiAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].weight=1"))
    assert len(specs) == 9
    for name, spec in specs.items():
        assert spec["nodeSelector"] == {"pool": "aiplane"}, name
        assert spec["tolerations"] == [{"key": "dedicated", "operator": "Exists"}], name
        assert spec["affinity"]["podAntiAffinity"], name


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_a_component_placement_applies_to_that_pod_only_and_overrides_the_global_one():
    values = yaml.safe_dump({
        "scheduling": {"nodeSelector": {"pool": "general", "tier": "x"}, "tolerations": [{"key": "global", "operator": "Exists"}]},
        "components": {"worker-parse": {"nodeSelector": SELECTOR | {"pool": "parse"}, "tolerations": [TOLERATION], "affinity": AFFINITY}},
        "migrate": {"nodeSelector": {"pool": "migrate"}},
    })
    specs = pod_specs(rendered_with_values(values))
    parse = specs["worker-parse"]
    assert parse["nodeSelector"] == {"aiplane/landlock": "true", "pool": "parse", "tier": "x"}  # merged, component wins
    assert parse["tolerations"] == [TOLERATION]                                                    # replaced
    assert parse["affinity"] == AFFINITY
    assert specs["migrate"]["nodeSelector"] == {"pool": "migrate", "tier": "x"}
    assert specs["migrate"]["tolerations"] == [{"key": "global", "operator": "Exists"}]
    for name in set(specs) - {"worker-parse", "migrate"}:
        assert placement(specs[name]) == ({"pool": "general", "tier": "x"}, [{"key": "global", "operator": "Exists"}], None), name


def rendered_with_values(text: str) -> list[dict]:
    import tempfile
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as handle:
        handle.write(text)
        handle.flush()
        return rendered_docs("-f", handle.name)


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
@pytest.mark.parametrize("component", [*VALUES["components"], "migrate"])
def test_each_component_can_be_placed_alone(component):
    path = "migrate" if component == "migrate" else f"components.{component}"
    specs = pod_specs(rendered_docs("--set", f"{path}.nodeSelector.only=me"))
    assert {n for n, s in specs.items() if s.get("nodeSelector")} == {component}


def test_the_docs_show_the_landlock_placement_for_the_parse_worker():
    for doc in ("deploy/README.md", "docs/dev/STAGING-RUNBOOK.md"):
        text = (ROOT / doc).read_text()
        assert "aiplane/landlock" in text and "5.13" in text, doc
    assert 'nodeSelector: {aiplane/landlock: "true"}' in (ROOT / "docs" / "dev" / "STAGING-RUNBOOK.md").read_text()


# ---- upgrade order

def upgrade_section() -> str:
    return (ROOT / "deploy" / "README.md").read_text().split("### Upgrade order", 1)[1].split("\n### ", 1)[0]


def test_the_documented_upgrade_sequence_names_the_charts_components_in_a_safe_order():
    section = upgrade_section()
    rolled = re.findall(r"rollout status deployment/\"\$RELEASE\"-([a-z-]+)", section)
    components = VALUES["components"]
    assert sorted(rolled) == sorted(components), "the documented sequence must cover every component exactly once"
    kinds = {name: c["kind"] for name, c in components.items()}
    # worker-parse, then the other workers, then the APIs and the bridge
    assert rolled[0] == "worker-parse"
    assert {kinds[n] for n in rolled[1:4]} == {"worker"} and {kinds[n] for n in rolled[4:]} == {"api", "bridge"}
    # every name in a hold list or a --set is a real component
    for names in re.findall(r"^hold ([a-z -]+) >", section, re.MULTILINE):
        assert set(names.split()) <= set(components), names
    first, second = (set(n.split()) for n in re.findall(r"^hold ([a-z -]+) >", section, re.MULTILINE))
    assert first == set(components) - {"worker-parse"}                       # step 1 moves only worker-parse
    assert second == {n for n, c in components.items() if c["kind"] in ("api", "bridge")}  # step 2 moves the workers
    assert "aiplane_parse" in section and "aiplane-parse-db" in section      # the DBA prerequisite
    assert "rollback" in section.lower()


def test_hold_files_are_values_the_chart_accepts():
    # `hold` writes {components: {<name>: {digest: ...}}}: the keys must exist in values.yaml
    assert all("digest" in c for c in VALUES["components"].values())


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_a_staged_upgrade_step_renders_old_digests_for_held_components():
    held = {"components": {n: {"digest": OTHER} for n in ("worker-ingest", "worker-bulk", "worker-interactive", "retrieval-api", "chat-api", "job-api", "bridge")}}
    docs = rendered_with_values(yaml.safe_dump({"image": {"digests": {f"aiplane-{n}": DIGEST for n in ("retrieval-api", "job-api", "chat-api", "worker", "worker-parse", "bridge", "migrate")}}, **held}))
    found = images(docs)
    assert found["worker-parse"].endswith(f"@{DIGEST}") and found["migrate"].endswith(f"@{DIGEST}")
    assert all(found[n].endswith(f"@{OTHER}") for n in held["components"])


@pytest.mark.skipif(HELM is None, reason="helm is not installed")
def test_the_migrate_job_is_a_pre_hook_that_runs_before_everything_else():
    docs = rendered_docs()
    hooked = [d for d in docs if "helm.sh/hook" in d["metadata"].get("annotations", {})]
    assert {d["kind"] for d in hooked} == {"ServiceAccount", "NetworkPolicy", "Job"}
    for d in hooked:
        assert set(d["metadata"]["annotations"]["helm.sh/hook"].split(",")) == {"pre-install", "pre-upgrade"}, d["kind"]
    weights = {d["kind"]: int(d["metadata"]["annotations"]["helm.sh/hook-weight"]) for d in hooked}
    assert weights["Job"] > weights["ServiceAccount"] and weights["Job"] > weights["NetworkPolicy"]  # its account and policy exist first
    # nothing else is a hook, so every Deployment waits until the Job has succeeded
    rest = [d for d in docs if d not in hooked]
    assert not [d for d in rest if "helm.sh/hook" in d["metadata"].get("annotations", {})]
    assert "hook-succeeded" in next(d for d in hooked if d["kind"] == "Job")["metadata"]["annotations"]["helm.sh/hook-delete-policy"]


def test_the_parse_worker_needs_hostPorts_because_fetch_and_parse_calls_the_host():
    """worker-parse polls aiplane-parse, where the workflows run fetch_and_parse; that activity fetches the
    document from the host's DocumentSource, which is built from hostPorts at start-up. Drop the mount only
    if this changes."""
    from aiplane.genflow import activities, policies

    assert policies.parse_opts()["task_queue"] == policies.PARSE_QUEUE
    body = inspect.getsource(activities.GenflowActivities._fetch_and_parse)
    assert "self.deps.documents.fetch(" in body
    from aiplane.services import worker

    assert "host_ports_path" in worker.REQUIRED


def test_job_api_image_has_boto3_for_staged_bytes():
    """With config.stagingS3Bucket the job API opens the staging bucket (compose.with_staged_bytes_in_s3 imports boto3
    at start-up, only where connectors give it source routes); its image used to crash-loop without it."""
    result = import_with_only(IMAGE_MODULES["job-api"], build_lines()["job-api"], then="importlib.import_module('boto3')")
    assert result.returncode == 0, result.stderr[-600:]


def test_certification_chaos_targets_in_aiplane_deps_name_the_kind_the_manifest_declares():
    """NATS is a StatefulSet: `scale deployment/nats` exits 1 and the bus-outage check never runs (T119)."""
    kinds = {}
    for manifest in (ROOT / "deploy" / "local" / "deps").glob("*.yaml"):
        for doc in yaml.safe_load_all(manifest.read_text()):
            if doc and doc.get("kind") in ("Deployment", "StatefulSet"):
                kinds[doc["metadata"]["name"]] = doc["kind"].lower()
    checked = 0
    for config in (ROOT / "deploy" / "local" / "certify").glob("*.local.yaml"):
        for target in yaml.safe_load(config.read_text().replace("@", "_")).get("chaos", {}).get("targets", {}).values():
            if target.get("namespace") == "aiplane-deps" and "workload" in target:
                kind, name = target["workload"].split("/")
                assert kinds[name] == kind, f"{config.name}: {target['workload']} is a {kinds[name]}"
                checked += 1
    assert checked
