"""Every entrypoint as a real process, in production mode, against the compose stack.

The only fakes are one local HTTP server standing in for the LLM gateway and the host's ports.
A throwaway database is migrated as a non-superuser owner and each service connects as its own role
(deploy/README.md). Opt-in: skips unless AIPLANE_TEST_STACK=1, because it alters cluster-wide roles and
consumes from the shared Temporal and NATS; skips too when the stack is absent. Addresses: AIPLANE_TEST_PG_URL (superuser),
AIPLANE_TEST_REDIS_URL, AIPLANE_TEST_TEMPORAL_ADDRESS, AIPLANE_TEST_NATS_URL and the
AIPLANE_TEST_CENTRIFUGO_* variables of test_compose_stack.py.

Loopback only: it sets the passwords of the cluster-wide aiplane_* roles. Stop any other aiplane
worker or bridge attached to the same Temporal and NATS first; they would take this run's work.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar
from urllib.parse import urlsplit

import httpx
import pytest
from test_compose_stack import API_KEY, URL, connected, subscribe

from aiplane.core.llm import _object_from_schema
from aiplane.core.models import Identity

ROOT = Path(__file__).resolve().parents[2]
PG_URL = os.environ.get("AIPLANE_TEST_PG_URL", "postgresql://aiplane:aiplane-dev@127.0.0.1:5432/aiplane")
REDIS_URL = os.environ.get("AIPLANE_TEST_REDIS_URL", "redis://127.0.0.1:6379/0")
TEMPORAL = os.environ.get("AIPLANE_TEST_TEMPORAL_ADDRESS", "127.0.0.1:7233")
NATS_URL = os.environ.get("AIPLANE_TEST_NATS_URL", "nats://127.0.0.1:4222")
LOOPBACK = {"127.0.0.1", "localhost", "::1"}
ROLES = ("owner", "retrieval", "chat", "job", "worker", "parse")
# The admin's own dev password, so that other tests connecting as these roles keep working.
ROLE_PASSWORD = urlsplit(PG_URL).password or "aiplane-test-only"
HOST_TOKEN = "Bearer host-api-test-token"
EMBED_DIM = 8

TENANT = f"t-{uuid.uuid4().hex[:12]}"
USER = "u1"
TOKEN = "user-token"
DOCS = {
    "budget": ("# Budget\n\nThe marketing budget for next year is 40 thousand.\n", []),
    "secret": ("# Salaries\n\nThe marketing salaries budget is confidential.\n", ["group:hr"]),
}

pytestmark = pytest.mark.integration


class Fake(BaseHTTPRequestHandler):
    """LLM gateway under /v1 and the five host ports under /host."""

    artifacts: ClassVar[list[dict]] = []
    notifications: ClassVar[list[dict]] = []
    refused: ClassVar[list[str]] = []

    def log_message(self, *args):
        pass

    def _reply(self, status, body, content_type="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _host_call(self) -> bool:
        if self.headers.get("authorization") == HOST_TOKEN:
            return True
        self.refused.append(self.path)
        self._reply(403, {})
        return False

    def do_GET(self):
        if not self._host_call():
            return
        parts = self.path.strip("/").split("/")
        if parts[1] == "principals":
            return self._reply(200, {"principals": [f"user:{parts[3]}"]})
        if parts[1] == "documents" and parts[3] in DOCS:
            return self._reply(200, {
                "filename": f"{parts[3]}.md", "media_type": "text/markdown", "collection_id": None,
                "acl_principals": DOCS[parts[3]][1], "download_url": f"/host/files/{parts[3]}",
            })
        if parts[1] == "files" and parts[2] in DOCS:
            return self._reply(200, DOCS[parts[2]][0].encode(), "text/markdown")
        self._reply(404, {})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        if self.path == "/v1/embeddings":
            vectors = [{"index": i, "embedding": [1.0] * EMBED_DIM} for i in range(len(body["input"]))]
            return self._reply(200, {"data": vectors})
        if self.path == "/v1/chat/completions" and body.get("stream"):
            events = [{"choices": [{"delta": {"content": _answer(body)}}]},
                      {"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 10}}]
            sse = "".join(f"data: {json.dumps(e)}\n\n" for e in events) + "data: [DONE]\n\n"
            return self._reply(200, sse.encode(), "text/event-stream")
        if self.path == "/v1/chat/completions":
            return self._reply(200, {
                "choices": [{"message": {"content": _answer(body)}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 10}, "model": body["model"],
            })
        if not self._host_call():
            return
        if self.path == "/host/verify":
            if body["token"] != TOKEN:
                return self._reply(401, {})
            return self._reply(200, {"tenant_id": TENANT, "user_id": USER, "roles": ["member"]})
        {"/host/artifacts": self.artifacts, "/host/notifications": self.notifications}[self.path].append(body)
        self._reply(200, {})


def _answer(body: dict) -> str:
    text = "\n".join(m["content"] for m in body["messages"])
    schema = body.get("response_format", {}).get("json_schema", {}).get("schema")
    if found := re.search(r"JSON list of exactly (\d+)", text):
        return json.dumps({"text": json.dumps(["translated"] * int(found[1]))})
    if schema is None:
        return "The marketing budget is 40 thousand [E1]."
    reply = _object_from_schema(schema)
    if "items" in reply:
        reply["items"] = [{"title": "Budget", "page": None, "presenter": None, "citation_ids": ["E1"]}]
    return json.dumps(reply)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def reachable(address: str) -> bool:
    parts = urlsplit(address if "://" in address else f"tcp://{address}")
    try:
        socket.create_connection((parts.hostname, parts.port), 1).close()
    except OSError:
        return False
    return True


def until(probe, what: str, timeout_s: float = 60.0):
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            if value := probe():
                return value
        except httpx.TransportError:
            pass
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.2)


class Stack:
    def __init__(self, tmp: Path, database: str, fake_url: str):
        self.tmp = tmp
        self.processes: dict[str, subprocess.Popen] = {}
        self.ports: dict[str, int] = {}
        pg = urlsplit(PG_URL)
        self.pg = {
            role: f"postgresql://aiplane_{role}:{ROLE_PASSWORD}@{pg.hostname}:{pg.port}/{database}"
            for role in ROLES
        }
        host = {"adapter": "http", "base_url": f"{fake_url}/host", "auth_header": ["authorization", {"secret_ref": "host-api/token"}]}
        ports = ("token_verifier", "principal_resolver", "document_source", "result_sink", "notification_sink")
        context = {"adapter": "plugin", "class": "aiplane.agents:StaticSessionContext",
                   "options": {"context": None, "audience": [USER]}}
        spec = {**{port: host for port in ports}, "session_context": context}
        (tmp / "host_ports.yaml").write_text(json.dumps(spec))  # JSON is YAML
        manifests = tmp / "manifests"
        manifests.mkdir()
        shutil.copy(ROOT / "config" / "connectors" / "google_workspace_app.yaml", manifests)
        self.env = {
            "PATH": os.environ["PATH"],
            "AIPLANE_MODE": "production",
            "AIPLANE_CONFIG_PATH": str(ROOT / "config" / "default.yaml"),
            "AIPLANE_PACKS": "aiplane_packs.meetings",
            "AIPLANE_HOST_PORTS_PATH": str(tmp / "host_ports.yaml"),
            "AIPLANE_CONNECTOR_MANIFEST_DIR": str(manifests),
            "AIPLANE_SECRET_HOST_API_TOKEN": HOST_TOKEN,
            "AIPLANE_REDIS_URL": REDIS_URL,
            "AIPLANE_TEMPORAL_ADDRESS": TEMPORAL,
            "AIPLANE_NATS_URL": NATS_URL,
            "AIPLANE_GATEWAY_URL": fake_url,
            "AIPLANE_CENTRIFUGO_API_URL": URL,
            "AIPLANE_CENTRIFUGO_API_KEY": API_KEY,
        }

    def run(self, module: str, *args: str, **env: str) -> str:
        done = subprocess.run(
            [sys.executable, "-m", f"aiplane.services.{module}", *args],
            env={**self.env, **env}, cwd=ROOT, capture_output=True, text=True, timeout=120, check=False,
        )
        assert done.returncode == 0, done.stderr
        return done.stdout + done.stderr

    def start(self, name: str, module: str, *args: str, role: str | None = None, **env: str | None) -> str:
        port = self.ports[name] = free_port()
        extra = {"AIPLANE_HTTP_PORT": str(port), "AIPLANE_HEALTH_PORT": str(port)}
        if role:
            extra["AIPLANE_PG_URL"] = self.pg[role]
        with (self.tmp / f"{name}.log").open("w") as log:
            self.processes[name] = subprocess.Popen(
                [sys.executable, "-m", f"aiplane.services.{module}", *args],
                env={k: v for k, v in {**self.env, **extra, **env}.items() if v is not None},  # None removes a variable
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
            )
        return f"http://127.0.0.1:{port}"

    def url(self, name: str) -> str:
        return f"http://127.0.0.1:{self.ports[name]}"

    def log(self, name: str) -> str:
        return (self.tmp / f"{name}.log").read_text()

    def healthy(self, name: str) -> None:
        def up():
            assert self.processes[name].poll() is None, f"{name} exited:\n{self.log(name)}"
            return httpx.get(f"{self.url(name)}/healthz", timeout=5).status_code == 200

        until(up, f"{name} /healthz\n{self.log(name)}")

    def ready(self, name: str) -> dict:
        self.healthy(name)

        def all_ok():
            response = httpx.get(f"{self.url(name)}/readyz", timeout=10)
            return response.json() if response.status_code == 200 else None

        return until(all_ok, f"{name} /readyz\n{self.log(name)}")

    def stop(self) -> dict[str, int]:
        for process in self.processes.values():
            process.send_signal(signal.SIGTERM)
        codes = {}
        for name, process in self.processes.items():
            try:
                codes[name] = process.wait(30)
            except subprocess.TimeoutExpired:
                process.kill()
                codes[name] = process.wait()
        return codes


@pytest.fixture(scope="module")
def database():
    if os.environ.get("AIPLANE_TEST_STACK") != "1":
        pytest.skip("set AIPLANE_TEST_STACK=1 to run: it alters cluster-wide roles and uses the shared stack")
    psycopg = pytest.importorskip("psycopg")
    if urlsplit(PG_URL).hostname not in LOOPBACK:
        pytest.skip("the stack test changes role passwords and only runs against a loopback PostgreSQL")
    for address in (REDIS_URL, TEMPORAL, NATS_URL, URL):
        if not reachable(address):
            pytest.skip(f"compose stack absent: nothing listens at {address}")
    try:
        admin = psycopg.connect(PG_URL, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("compose stack absent: cannot connect to PostgreSQL")
    name = f"aiplane_stack_{uuid.uuid4().hex[:10]}"
    with admin:
        for role in ROLES:
            if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (f"aiplane_{role}",)).fetchone():
                admin.execute(f"CREATE ROLE aiplane_{role}")
            admin.execute(
                psycopg.sql.SQL("ALTER ROLE {} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD {}").format(
                    psycopg.sql.Identifier(f"aiplane_{role}"), psycopg.sql.Literal(ROLE_PASSWORD)
                )
            )
        admin.execute(f"CREATE DATABASE {name} OWNER aiplane_owner")
        try:
            # pgvector is not a trusted extension: an administrator creates it, the owner cannot.
            with psycopg.connect(PG_URL, dbname=name, autocommit=True) as conn:
                conn.execute("CREATE EXTENSION vector")
            yield name
        finally:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


@pytest.fixture(scope="module")
def stack(database, tmp_path_factory):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    s = Stack(tmp_path_factory.mktemp("stack"), database, f"http://127.0.0.1:{server.server_port}")
    try:
        migrate = {"AIPLANE_PG_MIGRATE_URL": s.pg["owner"], "AIPLANE_EMBEDDING_DIM": str(EMBED_DIM)}
        s.run("migrate", **migrate)
        s.run("migrate", **migrate)  # a second rollout must be a no-op, not an error
        s.run("approve", str(s.tmp / "manifests" / "google_workspace_app.yaml"), "--approved-by", "stack-test", **migrate)
        s.start("retrieval-api", "retrieval_api", role="retrieval")
        s.start("job-api", "job_api", role="job")
        s.start("chat-api", "chat_api", role="chat")
        # The parse sandbox is Linux only; development on another OS must opt out explicitly.
        unsafe = {} if sys.platform == "linux" else {"AIPLANE_PARSE_SANDBOX_UNSAFE_NON_LINUX": "1"}
        for pool in ("interactive", "bulk", "ingest", "parse"):
            # worker-parse has its own role and no connectors (the chart mounts none): the role cannot read approvals
            parse = {"role": "parse", "AIPLANE_CONNECTOR_MANIFEST_DIR": None} if pool == "parse" else {"role": "worker"}
            s.start(f"worker-{pool}", "worker", pool, **parse, **unsafe)
        s.start("bridge", "bridge")
        yield s
    finally:
        codes = s.stop()
        server.shutdown()
    assert set(codes.values()) <= {0}, f"a service did not stop cleanly: {codes}"


AUTH = {"authorization": f"Bearer {TOKEN}"}

CHECKS = {
    "retrieval-api": {"pg"},
    "job-api": {"pg", "redis", "temporal"},
    "chat-api": {"pg", "redis"},
    "worker-interactive": {"pg", "redis", "temporal", "nats"},
    "worker-bulk": {"pg", "redis", "temporal", "nats"},
    "worker-ingest": {"pg", "redis", "temporal", "nats"},
    "worker-parse": {"pg", "redis", "temporal", "nats"},
    "bridge": {"redis", "nats"},
}


@pytest.mark.parametrize("name", CHECKS)
def test_health_and_readiness(stack, name):
    body = stack.ready(name)
    assert body == {
        "status": "ready", "checks": dict.fromkeys(CHECKS[name], "ok"), "mode": "production", "in_memory": [],
        "events_durability": "jetstream",
    }


@pytest.mark.parametrize(("name", "module", "env", "down"), [
    ("retrieval-no-pg", "retrieval_api", {"AIPLANE_PG_URL": "postgresql://x:y@127.0.0.1:1/x"}, {"pg"}),
    ("job-no-deps", "job_api",
     {"AIPLANE_REDIS_URL": "redis://127.0.0.1:1/0", "AIPLANE_TEMPORAL_ADDRESS": "127.0.0.1:1",
      "AIPLANE_CONNECTOR_MANIFEST_DIR": ""}, {"redis", "temporal"}),
])
def test_readiness_fails_when_a_dependency_is_down(stack, name, module, env, down):
    url = stack.start(name, module, **{"AIPLANE_PG_URL": stack.pg["job"], **env})
    stack.healthy(name)
    response = httpx.get(f"{url}/readyz", timeout=10)
    assert response.status_code == 503
    checks = response.json()["checks"]
    assert {k for k, v in checks.items() if v != "ok"} == down


def run_job(stack, job_type: str, **inputs) -> dict:
    api = stack.url("job-api")
    body = {"type": job_type, "idempotency_key": uuid.uuid4().hex, "inputs": inputs}
    created = httpx.post(f"{api}/v1/jobs", json=body, headers=AUTH, timeout=30)
    assert created.status_code == 202, created.text

    def finished():
        status = httpx.get(f"{api}{created.json()['status_url']}", headers=AUTH, timeout=30).json()
        return status if status.get("state") in ("completed", "completed_with_gaps", "failed") else None

    status = until(finished, f"{job_type} to finish")
    assert status["state"] == "completed", status
    return {**status, "job_id": created.json()["job_id"]}


async def test_jobs_retrieval_and_chat(stack):
    for name in CHECKS:
        stack.ready(name)
    identity = Identity(tenant_id=TENANT, user_id=USER, roles=["member"])
    channel = f"durable:{TENANT}.user.{USER}"
    async with connected(identity) as client:
        await subscribe(client, identity, channel)

        ingest = run_job(stack, "pack_ingest", doc_ids=list(DOCS))  # ingest queue
        found = httpx.post(  # noqa: ASYNC210
            f"{stack.url('retrieval-api')}/v1/search", json={"query": "marketing budget"}, headers=AUTH, timeout=30
        )
        assert found.status_code == 200, found.text
        assert {p["citation"]["doc_id"] for p in found.json()} == {"budget"}  # "secret" is for group:hr

        # job events: worker -> NATS -> bridge -> real Centrifugo
        while (message := await client.publication())["type"] != "job.completed":
            pass
        assert message["payload"]["job_id"] == ingest["job_id"]

    run_job(stack, "agenda", doc_ids=["budget"])  # interactive queue
    agenda = Fake.artifacts[-1]
    assert agenda["tenant_id"] == TENANT and agenda["type"] == "agenda"
    run_job(stack, "translation", artifacts=[agenda], language="ar")  # bulk queue
    assert Fake.artifacts[-1]["language"] == "ar"
    assert TENANT in {n["tenant_id"] for n in Fake.notifications}

    turn = {
        "conversation_id": "c1", "session_id": "s1", "message": "What is the marketing budget?",
        "scope": {"doc_ids": ["budget"]},
    }
    async with connected(identity) as client:
        await subscribe(client, identity, channel)
        answer = httpx.post(f"{stack.url('chat-api')}/v1/chat/turns", json=turn, headers=AUTH, timeout=30)  # noqa: ASYNC210
        assert answer.status_code == 200, answer.text
        assert answer.json()["grounded"] and answer.json()["citations"][0]["doc_id"] == "budget", answer.json()
        assert (await client.publication())["type"].startswith("chat.")  # chat API -> Centrifugo

    # the job API's own database role reaches the source table: not found, rather than a 500
    missing = httpx.get(f"{stack.url('job-api')}/v1/sources/none", headers=AUTH, timeout=30)  # noqa: ASYNC210
    assert missing.status_code == 404, missing.text

    assert Fake.refused == []  # every host call carried the resolved secret_ref
