"""Staged document bytes live in object storage; the staging row keeps only metadata and the key."""
import os
import uuid

import pytest
from src_world import ALICE
from test_src_sync_steps import LOCKED_PDF, drive, library, make_world, parse, register

from aiplane.retrieval.sources.staging import InMemoryStagingStore, StagingRow
from aiplane.retrieval.sources.staging_blobs import (
    BlobStagingStore,
    InMemoryStagingBlobs,
    source_prefix,
    staging_key,
)
from aiplane.retrieval.sources.staging_s3 import S3StagingBlobs

pytest_plugins = ["support.pg"]


@pytest.fixture(autouse=True)
def parse_in_process(monkeypatch):
    async def parse_here(parser, blob, limits=None):
        return parser.parse(blob)

    monkeypatch.setattr("aiplane.retrieval.service.parse_isolated", parse_here)


@pytest.fixture
async def world():
    w = await make_world()
    w.inner, w.blobs = w.staging, InMemoryStagingBlobs()
    w.staging = BlobStagingStore(w.inner, w.blobs)
    w.service._staging = w.staging
    return w


def row(key="k1", **kw):
    return StagingRow(item_key=key, action="index", doc_id=f"doc-{key}", updated_at=1.0, **kw)


async def test_staged_bytes_go_to_the_blob_store_and_the_row_keeps_only_the_key(world):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run", full=True)
    assert (await world.service.stage(src.source_id, ALICE, "run", "d1:f000")).status == "staged"
    stored = await world.inner.get("t1", src.source_id, "run", "d1:f000")
    assert stored.data is None and stored.data_key.startswith(source_prefix("t1", src.source_id))
    assert list(world.blobs.objects) == [stored.data_key]
    assert b"Topic number 000" in world.blobs.objects[stored.data_key]
    seen = await world.staging.get("t1", src.source_id, "run", "d1:f000")  # the parse step still reads bytes
    assert seen.data == world.blobs.objects[stored.data_key]


async def test_commit_deletes_the_object_and_a_whole_run_leaves_none(world):
    library(world, 5)
    src = await register(world)
    _, results, done = await drive(world, src, "run")
    assert [r.status for r in results] == ["ingested"] * 5 and done.status == "done"
    assert world.blobs.objects == {}


async def test_a_rejected_item_deletes_its_object(world):
    library(world, 1)
    world.harness.add("m365", "locked", "locked.pdf", LOCKED_PDF, parent="root")
    src = await register(world)
    _, results, _ = await drive(world, src, "run")
    assert sorted(r.status for r in results) == ["ingested", "rejected"]
    assert world.blobs.objects == {}


async def test_an_abandoned_item_loses_its_object_when_the_run_finishes(world):
    library(world, 2)
    src = await register(world)
    svc = world.service
    await svc.plan(src.source_id, ALICE, "run", full=True)
    await svc.stage(src.source_id, ALICE, "run", "d1:f000")
    await svc.stage(src.source_id, ALICE, "run", "d1:f001")
    await parse(world, src, "run", "d1:f000")
    await svc.commit(src.source_id, ALICE, "run", "d1:f000")
    assert len(world.blobs.objects) == 1  # f001 is staged and never finished
    await svc.finish(src.source_id, ALICE, "run")
    assert world.blobs.objects == {}


async def test_a_new_plan_and_a_dropped_source_delete_the_old_runs_objects(world):
    library(world, 2)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "old", full=True)
    await world.service.stage(src.source_id, ALICE, "old", "d1:f000")
    await world.service.plan(src.source_id, ALICE, "new", full=True)
    assert world.blobs.objects == {}
    await world.service.stage(src.source_id, ALICE, "new", "d1:f001")
    assert len(world.blobs.objects) == 1
    await world.staging.drop("t1", src.source_id)
    assert world.blobs.objects == {}


async def test_a_write_by_a_run_that_lost_the_source_leaves_no_object():
    inner, blobs = InMemoryStagingStore(), InMemoryStagingBlobs()
    store = BlobStagingStore(inner, blobs)
    await store.begin("t1", "s1", "new", None, [row()], 1.0)
    assert not await store.put("t1", "s1", "old", row(status="staged", data=b"late"))
    assert blobs.objects == {}


async def test_a_retried_stage_overwrites_the_same_object():
    inner, blobs = InMemoryStagingStore(), InMemoryStagingBlobs()
    store = BlobStagingStore(inner, blobs)
    await store.begin("t1", "s1", "run", None, [row()], 1.0)
    await store.put("t1", "s1", "run", row(status="staged", data=b"one"))
    await store.put("t1", "s1", "run", row(status="staged", data=b"two"))
    assert list(blobs.objects.values()) == [b"two"]


async def test_keys_are_tenant_prefixed_and_a_tenant_cannot_touch_anothers_objects():
    inner, blobs = InMemoryStagingStore(), InMemoryStagingBlobs()
    store = BlobStagingStore(inner, blobs)
    for t in ("ta", "tb"):
        await store.begin(t, "s1", "run", None, [row()], 1.0)
        await store.put(t, "s1", "run", row(status="staged", data=t.encode()))
    ka, kb = sorted(blobs.objects)
    assert ka.startswith(source_prefix("ta", "s1")) and kb.startswith(source_prefix("tb", "s1"))
    await store.clear("tb", "s1", "run")
    assert list(blobs.objects) == [ka]
    # a row whose key names another tenant is refused, not read
    await inner.put("ta", "s1", "run", row(status="staged", data_key=kb))
    with pytest.raises(ValueError):
        await store.get("ta", "s1", "run", "k1")


async def test_tenant_and_source_ids_with_slashes_cannot_share_a_prefix():
    assert not source_prefix("a/b", "c").startswith(source_prefix("a", "b/c"))
    assert not source_prefix("t", "s").startswith(source_prefix("t", "s1")[:-1] + "x")


async def test_a_row_written_before_the_move_still_reads_and_settles():
    inner, blobs = InMemoryStagingStore(), InMemoryStagingBlobs()
    store = BlobStagingStore(inner, blobs)
    await store.begin("t1", "s1", "run", None, [row(status="staged", data=b"inline")], 1.0)
    assert (await store.get("t1", "s1", "run", "k1")).data == b"inline"
    assert await store.put("t1", "s1", "run", row(status="done", data=None))
    assert (await store.get("t1", "s1", "run", "k1")).data is None and blobs.objects == {}


# ---- the S3 implementation over a client with the boto3 calls it uses

class FakeS3:
    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def put_object(self, *, Bucket, Key, Body):
        self.objects[Bucket + "/" + Key] = Body

    def get_object(self, *, Bucket, Key):
        import io
        return {"Body": io.BytesIO(self.objects[Bucket + "/" + Key])}

    def delete_object(self, *, Bucket, Key):
        self.objects.pop(Bucket + "/" + Key, None)

    def list_objects_v2(self, *, Bucket, Prefix, **_):
        keys = [k.split("/", 1)[1] for k in self.objects if k.startswith(Bucket + "/" + Prefix)]
        return {"Contents": [{"Key": k} for k in keys], "IsTruncated": False}

    def delete_objects(self, *, Bucket, Delete):
        for o in Delete["Objects"]:
            self.objects.pop(Bucket + "/" + o["Key"], None)
        return {"Deleted": Delete["Objects"]}


async def test_the_s3_blobs_put_get_delete_and_delete_a_prefix_inside_the_bucket():
    client = FakeS3()
    blobs = S3StagingBlobs(client, "bkt")
    await blobs.put("staging/t/s/a", b"1")
    await blobs.put("staging/t/s/b", b"2")
    await blobs.put("staging/t/other/c", b"3")
    assert await blobs.get("staging/t/s/a") == b"1"
    await blobs.delete("staging/t/s/a")
    await blobs.delete_prefix("staging/t/s/")
    assert list(client.objects) == ["bkt/staging/t/other/c"]


async def test_the_s3_blobs_refuse_a_key_outside_the_staging_prefix():
    blobs = S3StagingBlobs(FakeS3(), "bkt")
    with pytest.raises(ValueError):
        await blobs.put("other/x", b"1")


@pytest.mark.integration
async def test_the_s3_blobs_against_a_real_bucket():
    endpoint, bucket = os.environ.get("AIPLANE_TEST_S3_ENDPOINT"), os.environ.get("AIPLANE_TEST_S3_BUCKET")
    if not (endpoint and bucket):
        pytest.skip("AIPLANE_TEST_S3_ENDPOINT / AIPLANE_TEST_S3_BUCKET not set (credentials: AWS_* variables)")
    import boto3

    blobs = S3StagingBlobs(boto3.client("s3", endpoint_url=endpoint), bucket)
    prefix = source_prefix("t-" + uuid.uuid4().hex[:8], "s1")
    await blobs.put(prefix + "a", b"hello")
    assert await blobs.get(prefix + "a") == b"hello"
    await blobs.delete_prefix(prefix)
    with pytest.raises(blobs._client.exceptions.NoSuchKey):
        await blobs.get(prefix + "a")



# ---- review findings

async def test_a_run_that_lost_the_source_clears_only_its_own_folder():
    class Racing(InMemoryStagingStore):
        async def owns(self, *args):  # the answer a concurrent takeover can make stale
            return True

    inner, blobs = Racing(), InMemoryStagingBlobs()
    store = BlobStagingStore(inner, blobs)
    await store.begin("t1", "s1", "a", None, [row()], 1.0)
    await store.begin("t1", "s1", "b", None, [row()], 2.0)  # b takes the source over
    await store.put("t1", "s1", "b", row(status="staged", data=b"b's"))
    await store.clear("t1", "s1", "a")
    assert list(blobs.objects.values()) == [b"b's"]


async def test_settling_a_row_never_deletes_a_key_outside_its_source():
    inner, blobs = InMemoryStagingStore(), InMemoryStagingBlobs()
    store = BlobStagingStore(inner, blobs)
    other = staging_key("tb", "s1", "run", "k1")
    await blobs.put(other, b"theirs")
    await store.begin("ta", "s1", "run", None, [row()], 1.0)
    await inner.put("ta", "s1", "run", row(status="staged", data_key=other))
    assert await store.put("ta", "s1", "run", row(status="done"))
    assert blobs.objects == {other: b"theirs"}


@pytest.mark.parametrize("dotted", [".", ".."])
async def test_ids_that_are_dots_stay_one_path_segment(dotted):
    prefix = source_prefix(dotted, dotted)
    assert ".." not in prefix.split("/") and "." not in prefix.split("/")
    key = staging_key(dotted, dotted, dotted, "k")
    blobs = S3StagingBlobs(FakeS3(), "bkt")
    await blobs.put(key, b"1")
    assert await blobs.get(key) == b"1"


async def test_delete_prefix_follows_every_page():
    class Paged(FakeS3):
        def list_objects_v2(self, *, Bucket, Prefix, ContinuationToken=None, **_):
            page = self.pages[ContinuationToken or ""]
            return page

    client = Paged()
    client.pages = {
        "": {"Contents": [{"Key": "staging/t/s/a"}], "IsTruncated": True, "NextContinuationToken": "n1"},
        "n1": {"Contents": [{"Key": "staging/t/s/b"}], "IsTruncated": False},
    }
    client.objects = {"bkt/staging/t/s/a": b"1", "bkt/staging/t/s/b": b"2", "bkt/staging/t/x/c": b"3"}
    await S3StagingBlobs(client, "bkt").delete_prefix("staging/t/s/")
    assert list(client.objects) == ["bkt/staging/t/x/c"]


async def test_a_refused_delete_is_an_error_without_the_key_in_it():
    class Refusing(FakeS3):
        def delete_objects(self, *, Bucket, Delete):
            return {"Errors": [{"Key": "staging/t/s/secret-name", "Code": "AccessDenied"}]}

    client = Refusing()
    client.objects = {"bkt/staging/t/s/a": b"1"}
    with pytest.raises(RuntimeError) as err:
        await S3StagingBlobs(client, "bkt").delete_prefix("staging/t/s/")
    assert "secret-name" not in str(err.value) and "AccessDenied" in str(err.value)


def test_an_empty_bucket_setting_means_unset():
    from aiplane.services.compose import Resources, with_staged_bytes_in_s3
    from aiplane.services.settings import Settings, load_settings

    assert load_settings({"AIPLANE_MODE": "dev", "AIPLANE_STAGING_S3_BUCKET": ""}).staging_s3_bucket is None
    store = InMemoryStagingStore()
    assert with_staged_bytes_in_s3(Resources(Settings(mode="dev", staging_s3_bucket="")), store) is store
    assert with_staged_bytes_in_s3(Resources(Settings(mode="dev")), store) is store


def test_a_configured_bucket_wraps_the_store(monkeypatch):
    import boto3

    from aiplane.services.compose import Resources, with_staged_bytes_in_s3
    from aiplane.services.settings import Settings

    made = {}
    monkeypatch.setattr(boto3, "client", lambda name, **kw: made.update(name=name, **kw) or object())
    store = InMemoryStagingStore()
    wrapped = with_staged_bytes_in_s3(
        Resources(Settings(mode="dev", staging_s3_bucket="b", staging_s3_endpoint="http://minio:9000")), store)
    assert isinstance(wrapped, BlobStagingStore) and wrapped._inner is store
    assert made == {"name": "s3", "endpoint_url": "http://minio:9000"}
