"""Every host port twice: in-memory, then the HTTP adapters against a tiny host app served in process."""
import asyncio

import httpx
from fastapi import FastAPI, HTTPException, Response

from aiplane.agents import StaticSessionContext
from aiplane.connectors.secrets import InMemorySecretStore
from aiplane.core.adapters.registry import build_ports
from aiplane.core.models import Artifact, DocumentBlob, Identity, JobEvent, Passage
from aiplane.core.ports import Tool


# ---- 1. in-memory: one spec dict, one adapter per port ("memory" is for tests, demos and one process)
async def search_wiki(args):
    return [Passage(chunk_id="w1", text="wiki hit", score=1.0, citation={"doc_id": "wiki"})]

MEMORY = {
    "token_verifier": {"adapter": "memory", "tokens": {"t-alice": {"tenant_id": "acme", "user_id": "alice"}}},
    "principal_resolver": {"adapter": "memory", "mapping": {("acme", "alice"): {"user:alice", "group:finance"}}},
    "document_source": {"adapter": "memory"},
    "result_sink": {"adapter": "memory"},
    "notification_sink": {"adapter": "memory"},
    "tool_provider": {"adapter": "memory", "tools": [Tool("wiki", "search the wiki", search_wiki)]},
}

# ---- 2. the host side of the HTTP contract (docs/HOST-INTEGRATION.md)
host = FastAPI()

@host.post("/ai/auth/verify")
def verify(body: dict):
    if body["token"] != "t-alice":
        raise HTTPException(401)
    return {"tenant_id": "acme", "user_id": "alice"}

@host.get("/ai/principals/{tenant}/{user}")
def principals(tenant: str, user: str):
    return {"principals": ["user:alice", "group:finance"]}

@host.get("/ai/documents/{tenant}/{doc}")
def document(tenant: str, doc: str):
    return {"filename": "a.md", "media_type": "text/markdown", "collection_id": None, "acl_principals": ["group:finance"],
            "metadata": {}, "download_url": f"/ai/blobs/{doc}"}

@host.get("/ai/blobs/{doc}")
def blob(doc: str):
    return Response(content=b"# A\n\nhello\n")

RECEIVED = []

@host.post("/ai/artifacts")
def artifacts(body: dict):
    RECEIVED.append(("artifact", body["tenant_id"]))

@host.post("/ai/notifications")
def notifications(body: dict):
    RECEIVED.append(("event", body["tenant_id"]))

# ---- 3. the same ports as YAML-shaped config (what files.hostPorts holds in the chart); transport= only here, to stay in process
transport = httpx.ASGITransport(app=host)
BASE = "http://host.test/ai"
HTTP = {
    "token_verifier": {"adapter": "http", "base_url": f"{BASE}/auth", "transport": transport},
    "principal_resolver": {"adapter": "http", "base_url": BASE, "transport": transport},
    "document_source": {"adapter": "http", "base_url": BASE, "transport": transport},
    "result_sink": {"adapter": "http", "base_url": BASE, "transport": transport},
    "notification_sink": {"adapter": "http", "base_url": BASE, "transport": transport},
}


async def exercise(ports):
    who = await ports.token_verifier.verify("t-alice")
    print(" identity:", who.tenant_id, who.user_id)
    print(" principals:", sorted(await ports.principal_resolver.principals("acme", "alice")))
    return who


async def main():
    print("memory")
    ports = build_ports(MEMORY)
    await exercise(ports)
    ports.document_source.add(DocumentBlob(tenant_id="acme", doc_id="d1", filename="a.md", media_type="text/markdown", data=b"hi"))
    print(" document:", (await ports.document_source.fetch("acme", "d1")).filename)
    await ports.result_sink.store(Artifact(artifact_id="a1", tenant_id="acme", type="note", content={}))
    await ports.notification_sink.notify(JobEvent(tenant_id="acme", job_id="j1", kind="completed"))
    print(" stored:", len(ports.result_sink.artifacts), "events:", len(ports.notification_sink.events))
    print(" tools:", [t.name for t in await ports.tool_provider.tools(Identity(tenant_id="acme", user_id="alice"))])
    try:
        await ports.token_verifier.verify("wrong")
    except PermissionError as e:
        print(" bad token ->", type(e).__name__)

    print("http")
    ports = build_ports({**HTTP, "tool_provider": {"adapter": "memory"}})
    await exercise(ports)
    blob_ = await ports.document_source.fetch("acme", "d1")
    print(" document:", blob_.filename, blob_.acl_principals, blob_.data)
    await ports.result_sink.store(Artifact(artifact_id="a1", tenant_id="acme", type="note", content={}))
    await ports.notification_sink.notify(JobEvent(tenant_id="acme", job_id="j1", kind="completed"))
    print(" host received:", RECEIVED)
    try:
        await ports.token_verifier.verify("wrong")
    except PermissionError as e:
        print(" bad token ->", type(e).__name__)

    print("session audience + secret store")
    sessions = StaticSessionContext(None, audience=["alice", "bob"])
    print(" audience:", await sessions.audience("acme", "s1"))
    secrets = InMemorySecretStore({"wiki/key": "demo"})
    print(" secret store:", secrets, await secrets.get("missing"))


asyncio.run(main())
