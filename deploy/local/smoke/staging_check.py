"""Portability 2 and 3 (sync path): staged document bytes in MinIO, and a hostile document in the sandbox, with the REAL deployed
SourceSyncWorkflow (ingest pool stages, worker-parse parses, commit indexes).
The job API cannot register an `upload` source (422) and a link or connector source needs https plus public IPs
(connectors/egress.py), so the source rows are written straight into PostgreSQL as the owner role; the workflow, activities, staging store
(PostgreSQL rows + S3StagingBlobs) and the host `document_source` port are the deployed ones.
Usage: staging_check.py <namespace> <database> [cases, default 123]      Needs the stub's gateway delay (set here through kubectl) to hold the item in flight."""
import asyncio
import subprocess
import sys
import time

import boto3
from psycopg_pool import AsyncConnectionPool
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from aiplane.genflow.source_sync import SourceSyncInput, SourceSyncWorkflow
from aiplane.retrieval.sources.models import RegisteredSource, SourceRef
from aiplane.retrieval.sources.pgstore import PostgresSourceStore

from _jobs import search
from _k8s import CTX, check, kubectl, port_forward

NS, DB = sys.argv[1], sys.argv[2]
CASES = sys.argv[3] if len(sys.argv) > 3 else "123"   # which cases to run; case 3 takes about 5 minutes (connect timeouts)
PREFIX = "staging/acme/"


def keys(s3) -> list[str]:
    return [o["Key"] for o in s3.list_objects_v2(Bucket="aiplane-staging", Prefix=PREFIX).get("Contents", [])]


def rows() -> str:
    out = subprocess.run(["kubectl", "--context", CTX, "-n", "aiplane-deps", "exec", "postgres-0", "--", "psql", "-U", "aiplane", "-d", DB, "-tA", "-c",
                          "SELECT count(*) || ' rows, data not null: ' || count(data) || ', data_key not null: ' || count(data_key) FROM ai_source_staging"],
                         capture_output=True, text=True, check=False)
    return out.stdout.strip() or out.stderr.strip()[:120]


async def register(pg_port: int, doc: str) -> str:
    pool = AsyncConnectionPool(f"postgresql://aiplane_owner:aiplane_owner-dev@127.0.0.1:{pg_port}/{DB}", min_size=1, max_size=2, open=False)
    await pool.open(wait=True, timeout=20)
    sid = f"smoke-{doc}-{int(time.time())}"
    ref = SourceRef(kind="upload", uri=doc, access_mode="assigned", assigned_principals=["group:eng"])
    await PostgresSourceStore(connection_factory=pool.connection).put_source(
        RegisteredSource(source_id=sid, tenant_id="acme", ref=ref, registered_by="alice", schedule_assigned=True))
    await pool.close()
    return sid


async def sync(temporal: Client, s3, source_id: str, during=None) -> tuple[object, list[tuple[float, list[str]]]]:
    """Start the sync workflow, sample the bucket every 0.5 s until it ends, return (result, samples)."""
    handle = await temporal.start_workflow(SourceSyncWorkflow.run, SourceSyncInput(tenant_id="acme", source_id=source_id),
                                           id=f"smoke-sync-{source_id}", task_queue="aiplane-ingest")
    t0, samples, hook_done = time.time(), [], False
    result = asyncio.ensure_future(handle.result())
    while not result.done():
        now = await asyncio.to_thread(keys, s3)
        if not samples or samples[-1][1] != now:
            samples.append((round(time.time() - t0, 1), now))
            print(f"    t+{samples[-1][0]:>5}s bucket objects: {[k.rsplit('/', 1)[-1][:12] for k in now] or 'none'}   {rows()}")
        if during and now and not hook_done:
            hook_done = True
            await asyncio.to_thread(during)
        await asyncio.sleep(0.5)
    out = await result
    st = await handle.query(SourceSyncWorkflow.status)
    print("  JobStatus items:", [(i.item_id[:40], i.state, i.error) for i in st.items])
    return out, samples


async def main() -> None:
    kubectl("-n", NS, "set", "env", "deploy/stubhost", "STUBHOST_GATEWAY_DELAY_S=20")
    kubectl("-n", NS, "rollout", "status", "deploy/stubhost", "--timeout=90s")
    with port_forward("aiplane-deps", "svc/minio", 9000) as mport, port_forward("aiplane-deps", "svc/postgres", 5432) as pport, \
            port_forward("aiplane-deps", "svc/temporal", 7233) as tport, port_forward(NS, "svc/aiplane-retrieval-api", 8080) as rport:
        s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{mport}", aws_access_key_id="aiplane", aws_secret_access_key="aiplane-dev-secret", region_name="us-east-1")
        temporal = await Client.connect(f"127.0.0.1:{tport}", data_converter=pydantic_data_converter)
        check(keys(s3) == [], f"bucket aiplane-staging has no object under {PREFIX} before the run")

        if "1" in CASES:
            print("-- case 1: report.docx, committed (the gateway delay holds the commit step, so the bytes are in flight for ~20 s)")
            sid = await register(pport, "report")
            result, samples = await sync(temporal, s3, sid)
            print("  workflow result:", result.state, result.outcome.counts if result.outcome else result.error)
            seen = [k for _, ks in samples for k in ks]
            check(bool(seen), f"while the item was in flight the bucket held {len(set(seen))} staged object(s) under {PREFIX}<source>/<owner>/<hash>")
            check(keys(s3) == [] and result.state == "completed", "after the commit the bucket is empty again and the sync completed")
            print("  ai_source_staging after commit:", rows())
            check("src_" in " ".join(await asyncio.to_thread(search, rport, "dev-alice", "Revenue grew third quarter")), "the document is searchable by alice (doc id src_...)")

        if "2" in CASES:
            print("-- case 2: hostile.pptx (zip of 17000 x 60 empty cells): parse limit -> item rejected")
            sid = await register(pport, "hostile")
            result, samples = await sync(temporal, s3, sid)
            print("  workflow result:", result.state, result.outcome.counts if result.outcome else result.error)
            print("  samples:", [(t, len(ks)) for t, ks in samples])
            check(keys(s3) == [], "after the rejected item the bucket is empty (a rejected item's bytes are deleted)")
            print("  ai_source_staging after rejection:", rows())
            print(f"  worker-parse pods: {kubectl('-n', NS, 'get', 'pods', '-l', 'app.kubernetes.io/component=worker-parse', '--no-headers').strip()}")

        if "3" in CASES:
            print("-- case 3: roadmap.pptx, the gateway disappears while the item is staged: the commit fails after its retries")
            sid = await register(pport, "roadmap")
            def down() -> None:   # PID 1 ignores SIGTERM: scale to 0 AND kill the pod at once, so the in-flight embedding call fails
                kubectl("-n", NS, "scale", "deploy/stubhost", "--replicas=0")
                kubectl("-n", NS, "delete", "pod", "-l", "app=stubhost", "--grace-period=0", "--force", "--wait=false")


            result, samples = await sync(temporal, s3, sid, during=down)
            print("  workflow result:", result.state, (result.outcome.counts if result.outcome else None), "error:", result.error)
            print("  samples:", [(t, len(ks)) for t, ks in samples])
            print("  bucket objects after the failed run:", [k.rsplit('/', 1)[-1][:12] for k in keys(s3)] or "none", "|", rows())
            kubectl("-n", NS, "scale", "deploy/stubhost", "--replicas=1")
    kubectl("-n", NS, "set", "env", "deploy/stubhost", "STUBHOST_GATEWAY_DELAY_S=0")
    kubectl("-n", NS, "rollout", "status", "deploy/stubhost", "--timeout=90s")
    print("STAGING CHECK DONE")


asyncio.run(main())
