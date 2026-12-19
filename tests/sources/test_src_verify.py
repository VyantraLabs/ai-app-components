from src_world import (
    ALICE,
    BOB,
    FOLDER_URL,
    world_fixture,  # noqa: F401
)

from aiplane.connectors.contracts import AccessEntry
from aiplane.core.models import DocumentBlob, SearchRequest
from aiplane.retrieval.sources import (
    LiveAccessVerifier,
    SourceRef,
    VerifyingRetriever,
)

FIN = AccessEntry(principal_type="group", principal_id="grp-fin")


class Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


async def setup(world, mode="verify_at_query", ttl=30.0):
    world.folder([FIN])
    ref = SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365", access_mode=mode)
    src = await world.service.register(ref, ALICE)
    await world.service.ingest(src.source_id, ALICE)
    clock = Clock()
    verifier = LiveAccessVerifier(world.store, world.adapters, world.map, ttl_s=ttl, clock=clock)
    seen_tokens: list = []

    async def token_lookup(tenant_id, user_id):
        seen_tokens.append((tenant_id, user_id))
        return f"tok-{user_id}"

    retriever = VerifyingRetriever(world.retrieval, verifier, world.resolver, token_lookup)

    async def has(who, needle):
        hits = await retriever.search(
            SearchRequest(tenant_id=who.tenant_id, user_id=who.user_id, query=needle, k=5))
        return any(needle in p.text.lower() for p in hits)

    return clock, has, seen_tokens


async def test_revoked_between_sync_and_query_is_dropped_after_ttl(world):
    clock, has, tokens = await setup(world)
    assert await has(ALICE, "revenue grew")
    world.harness.perms["f1"] = []  # revoked at the source; no sync has run, index still says allowed
    assert await world.has(ALICE, "revenue grew")  # the raw index would still serve it
    assert await has(ALICE, "revenue grew")  # cached verdict inside the TTL
    assert world.harness.op_count("permissions") == 4  # 2 at ingest + 1 live check per document, once
    clock.now = 31
    assert not await has(ALICE, "revenue grew")
    assert await has(ALICE, "cyber risk")  # the other document is still allowed
    assert tokens and tokens[0] == ("t1", "alice")


async def test_cache_is_per_user_and_ttl_bound(world):
    clock, has, _ = await setup(world, ttl=10)
    world.resolver._mapping[("t1", "bob")] = {"g:finance"}
    world.retrieval._principals.clear()
    await has(ALICE, "revenue grew")
    n = world.harness.op_count("permissions")
    await has(ALICE, "revenue grew")
    assert world.harness.op_count("permissions") == n  # served from cache
    await has(BOB, "revenue grew")
    assert world.harness.op_count("permissions") > n  # other user, own check
    n = world.harness.op_count("permissions")
    clock.now = 11
    await has(ALICE, "revenue grew")
    assert world.harness.op_count("permissions") > n


async def test_live_check_error_fails_closed_and_is_not_cached(world):
    _clock, has, _ = await setup(world)
    world.harness.fail_items["f1"] = RuntimeError("permissions api down")
    assert not await has(ALICE, "revenue grew")
    assert await has(ALICE, "cyber risk")
    del world.harness.fail_items["f1"]
    assert await has(ALICE, "revenue grew")  # recovered immediately: failures are not cached


async def test_user_outside_live_acl_is_dropped(world):
    _, has, _ = await setup(world)
    world.harness.perms["f1"] = [AccessEntry(principal_type="user", principal_id="bob@x.com")]
    world.retrieval._principals.clear()
    assert not await has(ALICE, "revenue grew")  # alice no longer in the live list


async def test_mirror_sources_and_plain_documents_are_not_checked(world):
    _, has, _ = await setup(world, mode="mirror")
    world.harness.perms["f1"] = []
    assert await has(ALICE, "revenue grew")  # mirror: trusts the index until the next sync
    assert world.harness.op_count("permissions") == 2  # only the two from ingest

    await world.retrieval.ingest(DocumentBlob(
        tenant_id="t1", doc_id="plain", filename="p.md", media_type="text/markdown",
        data=b"# P\n\nPlain host document.\n", acl_principals=["g:finance"]))
    assert await has(ALICE, "plain host document")


async def test_anyone_in_live_acl_needs_opt_in(world):
    clock, has, _ = await setup(world)
    world.harness.perms["f1"] = [AccessEntry(principal_type="anyone", principal_id="")]
    clock.now = 100
    assert not await has(ALICE, "revenue grew")  # not widened, and no mapped principal


async def test_audience_requests_drop_verified_documents_without_using_a_user_token(world):
    _, _, tokens = await setup(world)
    await world.retrieval.ingest(DocumentBlob(
        tenant_id="t1", doc_id="plain", filename="p.md", media_type="text/markdown",
        data=b"# P\n\nPlain host document.\n", acl_principals=[]))
    verifier = LiveAccessVerifier(world.store, world.adapters, world.map)

    async def token_lookup(tenant_id, user_id):
        tokens.append((tenant_id, user_id))
        return "tok"

    retriever = VerifyingRetriever(world.retrieval, verifier, world.resolver, token_lookup)
    hits = await retriever.search(SearchRequest(
        tenant_id="t1", user_id="alice", query="revenue grew", audience=["alice"], k=10))
    assert {p.citation.doc_id for p in hits} == {"plain"} and tokens == []
