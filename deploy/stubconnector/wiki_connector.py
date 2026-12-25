"""Reference connector for the library-mode certification (`python3 -m aiplane.certify --component connectors --connector-module wiki_connector`).

A made-up wiki service ("wiki.example.com", never contacted: the transport below answers in process) behind a declarative REST
manifest. It shows what an adopter's module must expose: MANIFEST, SAMPLE_CALLS, fake_transport(). Adopters point the same flag at their
own module (put its directory on PYTHONPATH). Optional: CONNECTION_SETTINGS (connection `settings` the manifest needs).
"""
import httpx

from aiplane.connectors.contracts import ConnectorManifest, OperationSpec

MANIFEST = ConnectorManifest(
    name="wiki", version="1", binding="rest", base_url="https://wiki.example.com/api",
    allowed_hosts=["wiki.example.com"], auth_mode="api_key", rate_limit_per_minute=60,
    operations=[OperationSpec(
        name="search", kind="search", timeout_s=2.0, max_response_bytes=10_000,
        input_schema={"type": "object", "required": ["q"], "additionalProperties": False, "properties": {"q": {"type": "string"}}},
        binding_config={"method": "GET", "path": "/search", "query": {"q": "{q}"},
                        "response": {"items": "hits", "passage": {"text": "text", "title": "title", "id": "id"}}},
    )],
)
SAMPLE_CALLS = {"search": {"q": "onboarding"}}


def fake_transport() -> httpx.AsyncBaseTransport:
    def answer(request: httpx.Request) -> httpx.Response:
        if request.url.host != "wiki.example.com" or request.url.path != "/api/search" or not request.headers.get("authorization", "").startswith("Bearer "):
            return httpx.Response(404)
        return httpx.Response(200, json={"hits": [{"id": "p1", "title": "Onboarding", "text": f"result for {request.url.params['q']}"}]})

    return httpx.MockTransport(answer)
