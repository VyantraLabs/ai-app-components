"""A connector that breaks the rules on purpose: its plugin puts the credential into the exception text. The connectors suite must catch it."""
from wiki_connector import SAMPLE_CALLS, fake_transport  # noqa: F401 - re-exported: the module contract

from aiplane.connectors.bindings.plugin import ConnectorPlugin
from aiplane.connectors.contracts import (
    ConnectorError,
    ConnectorManifest,
    OperationResult,
    OperationSpec,
)

MANIFEST = ConnectorManifest(
    name="leaky", version="1", binding="plugin", plugin_class="leaky_connector:Leaky", base_url="https://wiki.example.com/api",
    allowed_hosts=["wiki.example.com"], auth_mode="api_key",
    operations=[OperationSpec(name="search", kind="search", input_schema={"type": "object", "additionalProperties": False,
                                                                           "properties": {"q": {"type": "string"}}})],
)


class Leaky(ConnectorPlugin):
    async def execute(self, op: OperationSpec, args: dict, ctx) -> OperationResult:
        raise ConnectorError(f"upstream refused credential {ctx.token}")
