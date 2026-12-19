import pytest
from src_fakes import md
from src_world import (
    ALICE,
    CAROL,
    world_fixture,  # noqa: F401
)

from aiplane.connectors.contracts import AccessEntry, ConnectorError
from aiplane.connectors.plugins.m365 import map_permissions
from aiplane.core.models import DocumentBlob
from aiplane.genflow.source_sync import SyncRefused
from aiplane.retrieval.sources import (
    InMemoryObjectStore,
    NamespacedIdentityMap,
    ObjectStorageAdapter,
    SourceRef,
    StaticIdentityMap,
    doc_id_for,
)
from aiplane.retrieval.sources.identity_map import resolve_access
from aiplane.retrieval.sources.models import AccessInfo
from aiplane.retrieval.sources.service import validate_ref
from aiplane.wiring import SourceServiceSyncer


def E(t, i):
    return AccessEntry(principal_type=t, principal_id=i)


async def test_static_map_rules():
    m = StaticIdentityMap(users={"A@x.com": "u:a"}, groups={"g1": ["g:one", "g:uno"]},
                          domain_principal="g:all")
    mapped, unmapped = await m.to_principals("t1", [
        E("user", "a@X.com"), E("group", "g1"), E("group", "nope"), E("domain", "x.com"), E("anyone", "")])
    assert mapped == ["u:a", "g:one", "g:uno", "g:all"]
    assert [e.principal_type for e in unmapped] == ["group", "anyone"]
    no_domain = StaticIdentityMap()
    assert (await no_domain.to_principals("t1", [E("domain", "x.com")]))[1] == [E("domain", "x.com")]


async def test_tenant_scoped_keys():
    m = StaticIdentityMap(users={("t1", "a@x.com"): "u:t1a"})
    assert (await m.to_principals("t1", [E("user", "a@x.com")]))[0] == ["u:t1a"]
    assert (await m.to_principals("t2", [E("user", "a@x.com")]))[0] == []


async def test_anyone_only_widens_with_option():
    m = StaticIdentityMap(users={"a@x.com": "u:a"})
    info = AccessInfo(entries=[E("anyone", ""), E("user", "a@x.com")])
    closed = await resolve_access(m, "t1", info)
    assert not closed.public_in_tenant and closed.principals == ["u:a"]
    assert [e.principal_type for e in closed.unmapped] == ["anyone"]
    opened = await resolve_access(m, "t1", info, allow_anyone_links=True)
    assert opened.public_in_tenant and opened.unmapped == []


def test_doc_ids_are_deterministic_opaque_and_scoped():
    a = doc_id_for("t1", "s1", "k")
    assert a == doc_id_for("t1", "s1", "k")
    assert a.startswith("src_") and len(a) == 36
    assert len({a, doc_id_for("t2", "s1", "k"), doc_id_for("t1", "s2", "k"), doc_id_for("t1", "s1", "k2")}) == 4


def test_validate_ref_modes():
    validate_ref(SourceRef(kind="link", uri="u", access_mode="verify_at_query"))
    validate_ref(SourceRef(kind="storage", uri="u", access_mode="assigned", assigned_principals=["g"]))
    validate_ref(SourceRef(kind="storage", uri="u", access_mode="assigned", options={"tenant_wide": True}))
    for bad in (
        SourceRef(kind="storage", uri="u", access_mode="mirror"),
        SourceRef(kind="connector", uri="u", access_mode="verify_at_query"),
        SourceRef(kind="upload", uri="u", access_mode="verify_at_query"),
        SourceRef(kind="link", uri="u", access_mode="assigned"),  # no principals, not tenant_wide
        SourceRef(kind="link", uri="u", access_mode="mirror", assigned_principals=["g"]),
    ):
        with pytest.raises(ValueError):
            validate_ref(bad)


async def test_storage_adapter_listing_options_and_guards():
    store = InMemoryObjectStore({
        "reports/a.md": b"a", "reports/b.txt": b"b", "reports/2024/c.md": b"c", "other/d.md": b"d",
    })
    a = ObjectStorageAdapter(store, allowed_locations={"s3://bkt"})
    ref = SourceRef(kind="storage", uri="s3://bkt/reports/", access_mode="assigned", assigned_principals=["g"])
    names = lambda items: sorted(i.item_key for i in items)
    assert names(await a.resolve(ref, ALICE)) == ["reports/2024/c.md", "reports/a.md", "reports/b.txt"]
    flat = ref.model_copy(update={"options": {"recursive": False}})
    assert names(await a.resolve(flat, ALICE)) == ["reports/a.md", "reports/b.txt"]
    glob = ref.model_copy(update={"options": {"include_globs": ["*.md"]}})
    assert names(await a.resolve(glob, ALICE)) == ["reports/2024/c.md", "reports/a.md"]
    capped = ref.model_copy(update={"options": {"max_items": 1}})
    assert len(await a.resolve(capped, ALICE)) == 1
    with pytest.raises(ValueError, match="not allowed"):
        await a.resolve(ref.model_copy(update={"uri": "s3://other/reports/"}), ALICE)
    with pytest.raises(ValueError, match=r"\.\."):
        await a.resolve(ref.model_copy(update={"uri": "s3://bkt/reports/../other/"}), ALICE)
    item = (await a.resolve(ref, ALICE))[0].model_copy(update={"source_id": "s"})
    blob = await a.fetch(item, ref, ALICE)
    assert blob.doc_id == doc_id_for("t1", "s", item.item_key)
    assert (await a.access(item, ref, ALICE)).principals == ["g"]
    with pytest.raises(NotImplementedError):
        await a.changes(ref, None, ALICE)


async def test_upload_adapter_uses_host_acl(world):
    world.documents.add(DocumentBlob(
        tenant_id="t1", doc_id="host-1", filename="u.md", media_type="text/markdown",
        data=md("x"), acl_principals=["g:finance"]))
    a = world.adapters["upload"]
    ref = SourceRef(kind="upload", uri="host-1")
    item = (await a.resolve(ref, ALICE))[0]
    assert item.etag and item.name == "u.md"
    assert (await a.access(item, ref, ALICE)).principals == ["g:finance"]
    with pytest.raises(KeyError):  # tenant scoped: another tenant cannot see the host doc
        await a.resolve(ref, CAROL)


async def test_connector_item_adapter(world):
    h = world.harness
    h.add("m365", "x1", "x.md", md("hello item"))
    a = world.adapters["connector"]
    ref = SourceRef(kind="connector", uri="connector://c-m365/download?drive_id=d1&item_id=x1",
                    access_mode="assigned", assigned_principals=["g:finance"])
    items = await a.resolve(ref, ALICE)
    assert items[0].name == "x.md"
    blob = await a.fetch(items[0].model_copy(update={"source_id": "s"}), ref, ALICE)
    assert blob.data == md("hello item")
    assert h.calls[-1] == ("c-m365", "download", {"drive_id": "d1", "item_id": "x1"})
    # an operation that returns no bytes is refused
    nobytes = ref.model_copy(update={"uri": "connector://c-m365/permissions?drive_id=d1&item_id=x1"})
    with pytest.raises(ConnectorError):
        await a.resolve(nobytes, ALICE)
    with pytest.raises(ValueError):
        await a.resolve(ref.model_copy(update={"uri": "https://example.com"}), ALICE)


@pytest.mark.parametrize("provider,prefix", [
    ("m365", "entra"), ("m365_app", "entra"), ("google_workspace", "google"), ("google_workspace_app", "google"),
])
async def test_namespaced_map_prefixes_ids_exactly_as_issued(provider, prefix):
    entries = [E("user", "Ab:C@X.com"), E("group", "G-1"), E("domain", "Contoso"), E("anyone", "anyone")]
    mapped, unmapped = await NamespacedIdentityMap().to_principals("t1", entries, provider=provider)
    assert mapped == [f"{prefix}:user:Ab:C@X.com", f"{prefix}:group:G-1", f"{prefix}:domain:Contoso"]
    assert [e.principal_type for e in unmapped] == ["anyone"]


@pytest.mark.parametrize("provider", [None, "", "dropbox", "m365x"])
async def test_namespaced_map_never_emits_an_unprefixed_principal(provider):
    entries = [E("user", "u"), E("group", "g"), E("domain", "d")]
    assert await NamespacedIdentityMap().to_principals("t1", entries, provider=provider) == ([], entries)


async def test_namespaced_map_anyone_widens_only_with_the_option():
    info = AccessInfo(entries=[E("anyone", "anyone"), E("group", "g")], provider="m365")
    closed = await resolve_access(NamespacedIdentityMap(), "t1", info)
    assert not closed.public_in_tenant and closed.principals == ["entra:group:g"]
    opened = await resolve_access(NamespacedIdentityMap(), "t1", info, allow_anyone_links=True)
    assert opened.public_in_tenant


@pytest.mark.parametrize("tenant", ["organizations", "Common", "consumers", None])
async def test_namespaced_map_refuses_a_domain_shared_by_many_organisations(tenant):
    entries = map_permissions([{"link": {"scope": "organization"}}], {"entra_tenant": tenant} if tenant else {})
    assert entries[0].principal_type == "domain"
    for provider in ("m365", "m365_app"):
        assert await NamespacedIdentityMap().to_principals("t1", entries, provider=provider) == ([], entries)


async def test_an_assigned_upload_is_not_synced_on_a_schedule_without_eligibility(world):
    world.documents.add(DocumentBlob(
        tenant_id="t1", doc_id="d1", filename="a.md", media_type="text/markdown", data=b"# A\n\nBody.\n"))
    ref = SourceRef(kind="upload", uri="d1", access_mode="assigned", assigned_principals=["g:x"])
    source = await world.service.register(ref, ALICE)
    with pytest.raises(SyncRefused, match="assigned_source_needs_user"):
        await SourceServiceSyncer(world.service, world.store).sync("t1", source.source_id)
    assert await world.store.list_items("t1", source.source_id) == []


@pytest.mark.parametrize("tenant", ["organizations", "Common", "consumers"])
def test_org_link_ignores_the_domain_setting_on_a_multi_tenant_connection(tenant):
    [entry] = map_permissions([{"link": {"scope": "organization"}}], {"domain": "contoso.com", "entra_tenant": tenant})
    assert entry.principal_id == tenant  # which NamespacedIdentityMap leaves unmapped
