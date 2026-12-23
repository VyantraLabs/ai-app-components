"""One call through the connector harness to an in-process fake service, with the audit record it writes."""
import asyncio

import httpx

from aiplane.connectors.contracts import Connection, ConnectorManifest, OperationSpec
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.core.models import Identity

MANIFEST = ConnectorManifest(
    name="wiki", version="1", binding="rest", base_url="https://wiki.example.com/api",
    allowed_hosts=["wiki.example.com"], auth_mode="api_key",
    operations=[OperationSpec(
        name="search", kind="search", timeout_s=2.0, max_response_bytes=10_000,
        input_schema={"type": "object", "required": ["q"], "additionalProperties": False, "properties": {"q": {"type": "string"}}},
        binding_config={"method": "GET", "path": "/search", "query": {"q": "{q}"},
                        "response": {"items": "hits", "passage": {"text": "text", "title": "title", "id": "id"}}},
    )],
)


class FakeWiki:  # stands in for the external service; no network
    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.host == "wiki.example.com" and request.headers["authorization"] == "Bearer demo-key"
        return httpx.Response(200, json={"hits": [{"id": "p1", "title": "Onboarding", "text": f"result for {request.url.params['q']}"}]})


class DemoBroker:  # the credential lives here, never in the call arguments, audit or result
    async def access_token(self, manifest, connection, identity, *, user_token=None) -> str:
        return "demo-key"


async def public(_host: str) -> list[str]:  # egress guard: resolve every host to a public address
    return ["93.184.216.34"]


async def search(query: str):
    registry = ManifestRegistry()
    registry.approve(MANIFEST, "example-admin")
    connection = Connection(connection_id="c1", tenant_id="acme", connector="wiki", version="1", allowed_roles=["member"])
    audit = InMemoryAuditSink()
    harness = DefaultConnectorHarness(registry, InMemoryConnectionStore([connection]), DemoBroker(), audit,
                                      transport=httpx.MockTransport(FakeWiki()), resolver=public)
    result = await harness.invoke(Identity(tenant_id="acme", user_id="alice", roles=["member"]), "c1", "search", {"q": query})
    return result, audit.records


if __name__ == "__main__":
    result, records = asyncio.run(search("onboarding"))
    print(result.passages[0].text, records[0].outcome)
