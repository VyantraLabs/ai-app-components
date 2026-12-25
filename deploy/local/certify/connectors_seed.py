"""Runs INSIDE the cluster (aiplane-migrate image): the supported seed path for the connectors suite.

1. Approve the connector manifest with the documented admin command (the aiplane.services.approve module, docs/CONNECTORS.md), as an operator would.
2. Put one connection per tenant (acme and globex) into PostgreSQL through PostgresConnectionStore, the adapter the services read.
Credentials are not seeded here: they reach the job API as environment variables from a Secret (the `env` secret store).
Env: AIPLANE_PG_MIGRATE_URL (owner DSN). The manifest is mounted next to this file as m365.yaml."""
import asyncio
import os
import subprocess
import sys

from aiplane.connectors.contracts import Connection
from aiplane.connectors.pgstores import PostgresConnectionStore

done = subprocess.run([sys.executable, "-m", "aiplane.services.approve", "/smoke/m365.yaml", "--approved-by", "certify"],
                      capture_output=True, text=True, check=False)
print(done.stdout.strip() or done.stderr.strip()[:200])
if done.returncode:
    raise SystemExit("approval failed")


async def main() -> None:
    store = PostgresConnectionStore(os.environ["AIPLANE_PG_MIGRATE_URL"])
    for tenant in ("acme", "globex"):
        await store.put(Connection(
            connection_id=f"{tenant}-m365", tenant_id=tenant, connector="m365", version="1", allowed_roles=["member"],
            secret_ref=f"{tenant}-m365", settings={"entra_tenant": f"{tenant}.example.com"}))
    print("connections:", [c.connection_id for t in ("acme", "globex") for c in await store.list(t)])


asyncio.run(main())
