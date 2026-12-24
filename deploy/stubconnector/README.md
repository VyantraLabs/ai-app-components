# Reference connector for library-mode certification

`wiki_connector.py` is a made-up connector plus an in-process fake of its upstream. It is the module the offline tests run the
connectors suite against, and the model for an adopter's own module:

```
PYTHONPATH=deploy/stubconnector python3 -m aiplane.certify --component connectors --connector-module wiki_connector
```

A module must expose `MANIFEST` (a `ConnectorManifest`), `SAMPLE_CALLS` (valid arguments for every operation) and
`fake_transport()` (an `httpx.AsyncBaseTransport` that answers the sample calls like the real upstream, with no network). Optional:
`CONNECTION_SETTINGS`. The suite builds its own harness, connections and credentials around it; it never contacts a real service.
Nothing here is deployed: the deployed checks use the job API and the manifests in `deploy/local/certify/`.
