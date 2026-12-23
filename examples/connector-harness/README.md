# connector-harness

One `search` call through `DefaultConnectorHarness` to a fake wiki served by `httpx.MockTransport` (no network). The manifest is defined in the app and approved in an in-memory registry; the credential comes from a broker; the harness writes one audit record, which holds a hash of the arguments, never the query or the key. Extra needed: `connectors`.

    uv pip install -e ".[connectors]" pytest
    cd examples/connector-harness && python app.py && pytest -q

Imports no `aiplane.services` module (a test checks the imports and `sys.modules`).
