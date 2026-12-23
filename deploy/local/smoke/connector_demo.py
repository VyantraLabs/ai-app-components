"""Runs INSIDE the cluster (aiplane-worker image, which has the connectors extra): the connector-harness example
(examples/connector-harness/app.py, mounted next to this file) makes one call through DefaultConnectorHarness to a fake
external service (httpx.MockTransport, no network) and we print the audit record it wrote."""
import asyncio

from app import search

result, records = asyncio.run(search("onboarding"))
print("RESULT passage:", result.passages[0].text)
print("AUDIT:", records[0].model_dump_json())
assert len(records) == 1 and records[0].outcome == "ok", records
assert "demo-key" not in records[0].model_dump_json(), "the credential must not be in the audit record"
print("CONNECTOR DEMO PASS: one call, one audit record, no credential in it")
