# Ingestion sources (`aiplane.retrieval.sources`)

A document enters the index through a source adapter. An uploaded file, a SharePoint or Google
Drive link, an object-storage prefix and a connector item all follow the same path after the first
step: fetch, sniff the type from the bytes, intake checks, resolve access, then
`RetrievalService.ingest` (parse, outline, chunk, embed, index). Access rules travel with the content.

```python
svc = SourceService(retrieval, {"upload": UploadSourceAdapter(docs), "link": ConnectorLinkAdapter(harness),
                                "storage": ObjectStorageAdapter(store), "connector": ConnectorItemAdapter(harness)},
                    InMemorySourceStore(), StaticIdentityMap(users=..., groups=..., domain_principal=...), IntakePolicy())
src = await svc.register(SourceRef(kind="link", uri="https://tenant.sharepoint.com/...", connection_id="conn-1"), identity, user_token)
await svc.ingest(src.source_id, identity, user_token)      # first load
await svc.sync(src.source_id, identity, user_token)        # later; full=True forces a re-resolve
await svc.freeze(src.source_id, identity)                  # point-in-time snapshot, later syncs are no-ops
```

Document ids are `"src_" + sha256(tenant_id, source_id, item_key)[:32]`: deterministic (re-ingest
replaces), opaque and tenant-scoped.

## Source reference

| field | meaning |
|---|---|
| `kind` | `upload` (uri = host doc id), `link` (https share link), `storage` (`scheme://bucket/prefix`, opaque config), `connector` (`connector://{connection_id}/{operation}?{args}`) |
| `connection_id` | required for `link`; must belong to the connector the link's host routes to |
| `options` | `recursive` (default true), `max_items` (default 500), `include_globs` (file names, case-insensitive), `allow_anyone_links`, `tenant_wide` |
| `access_mode` | `mirror` (default), `verify_at_query`, `assigned` |
| `assigned_principals` | platform principals for `assigned`; non-empty unless `options.tenant_wide=True` |
| `collection_id`, `frozen` | collection for retrieval scoping; register already frozen |

Allowed modes: upload = mirror or assigned; link = all three; storage and connector = assigned only
(rejected at registration otherwise). A scheduled sync serves an assigned source only when server code registered it with
`register(..., schedule_assigned=True)` after checking the registrar's roles (`AIPLANE_SOURCE_ADMIN_ROLES`).

Link routing uses the parsed hostname and exact-suffix matching: `*.sharepoint.com`, `onedrive.live.com`,
`1drv.ms` go to `m365`; `docs.google.com`, `drive.google.com` to `google_workspace`. Only https, default
port, no userinfo. `sharepoint.com.evil.example` and the bare apex `sharepoint.com` do not match.

## Access modes

| mode | indexed ACL | refreshed | cost | exposure after a revocation at the source |
|---|---|---|---|---|
| `mirror` | source grants mapped through `IdentityMap` (the services use `NamespacedIdentityMap`) | every `sync` (even when content is unchanged) | one `permissions` call per item per sync | until the next sync |
| `verify_at_query` | same as mirror | every sync, plus a live check on each returned document (TTL cache, default 30 s) | adds source calls on the query path | the cache TTL; any error drops the passage |
| `assigned` | `assigned_principals` | never changes | none | n/a (the host owns the rule) |

Rules that apply to the mirror modes:
- An empty mapped list is indexed as `["__nobody__"]`. In this code base an EMPTY ACL means tenant-wide,
  so an unmapped source must produce an invisible document, never a visible one.
- `anyone` grants are never mapped to tenant-wide automatically; they are reported (`anyone_link_not_widened`
  warning) and give nobody access. `options.allow_anyone_links=True` makes them tenant-wide (never cross-tenant).
- `NamespacedIdentityMap` prefixes each id with its provider (`entra:group:<id>`, `google:domain:<domain>`; see
  `docs/HOST-INTEGRATION.md`). With `StaticIdentityMap`, `domain` maps to `domain_principal` if set, otherwise it is unmapped.
- Unmapped users and groups are reported, not guessed.
- If reading access fails during sync, the previous ACL is kept and the item is reported `failed`: a
  transient error neither widens nor blanks access.

`verify_at_query` is used by wrapping the retriever: `VerifyingRetriever(retrieval, LiveAccessVerifier(store, adapters, identity_map), principal_resolver, token_lookup)`.
It over-fetches (default x2) because filtering happens after retrieval, so a result page can still come back short.

## Intake

The file name and the source's media type are hints. `sniff_media_type` decides from magic bytes (PDF,
OOXML split into pptx/docx/xlsx by the zip's content, legacy OLE, text). Rejection reasons: `empty`,
`too_large` (50 MB default), `password_protected` (PDF with `/Encrypt`, OLE with an `EncryptedPackage`
stream), `zip_bomb` (uncompressed size, compression ratio or entry count), `unsupported_type`
(only what the parsers read: pdf, pptx, docx, xlsx, markdown, text), `malware_scan_failed` (a `scan` hook
returning false or raising). An item that was indexed and later fails intake is removed from the index.

The parsers are stricter than intake. Every document is parsed in a child process with a 60 s wall-clock
and 1 GB memory limit (`ParseLimits`, passed to `RetrievalService`), and office files over 50,000,000
bytes uncompressed or 1,000,000 XML elements are refused. A breach reports `rejected` with
`parse_limit_exceeded` and removes a previously indexed version. A heavily formatted real file, or a
deck or document with large embedded images or media, can hit these caps even though intake (50 MB
compressed, 500 MB uncompressed) lets it through. The docling PDF pipeline needs more than 1 GB (its
models alone take about 0.9 to 1 GB; two text pages peaked at 1.3 to 2 GB), so at the default every
PDF is rejected.

## Sync and freeze

- `ingest`: resolve, skip items whose etag is unchanged, index the rest. One failing item never stops the others;
  the report lists per item `ingested / unchanged / rejected(reason) / failed(error class) / deleted / access_updated`.
- `sync`: with a stored cursor and an adapter change feed (`changes`), only changed and deleted items are
  processed; otherwise it re-resolves, diffs etags and deletes what disappeared. Deletions are skipped when the
  enumeration hit `max_items` (reported as a warning), since the missing items may simply be beyond the cap.
- In mirror modes access is re-read for every known item not processed in the run; if it changed the document
  is fetched and re-indexed so the new ACL is stored (embeddings are reused by content hash).
- The cursor is stored only when no item failed. A baseline cursor is read before the first ingest.
- `freeze`: sets `frozen_at`; `sync` and `ingest` return `frozen=True` and touch nothing. The index keeps the
  last state (including its ACL), so a frozen source no longer reflects revocations: use it for snapshots.
  Freezing is permanent: the stores never clear it. A sync already running stops changing the index
  (its remaining items report `unchanged` with detail `frozen`), except that an item being indexed or
  deleted at the moment of the freeze is still completed.
- `remove`: marks the source `removing` first, so a running sync cannot write it back or leave documents
  indexed. It then makes every document of the source unreadable (ACL `__nobody__`: committed, pending and
  those named by a run's rows) and deletes them. If a deletion fails the source stays `removing` (sync and
  ingest do nothing) and nothing of it is searchable; call `remove` again, or `sweep`.
- **Orphans (T44).** Committing an item writes a *pending* item row first (`ai_source_items.pending_at`, the
  document id, no etag; `get_item`, `list_items` and `find_by_doc` skip such rows), then indexes the document
  readable by nobody, then commits the row without its etag, then sets the real ACL, then records the etag. A
  crash or a failed call between any two steps leaves the document unreadable, or readable and backed by a
  committed item; a missing etag makes the next sync index the item again. Every sync, delta or full, plans an index for each pending row and each committed item without an etag, whatever the change feed says (a pending item gone from the source is deleted instead). A rejected item's old document is
  made pending and unreadable before it is deleted. `SourceService.sweep(identity)` (tenant-scoped, idempotent)
  finishes removals and deletes the document and row of every pending item older than `STALE_AFTER` (7 days, the
  lease of a run). It first restamps the row, so a run still alive past the lease cannot commit it, deletes the
  row only while the stamp is unchanged and the document only if the row went. Limits:
  - **Nothing schedules `sweep` yet (T66).** Until something does, orphaned documents are unreadable but stay in
    the index. It needs a tenant listing, an `Identity` per tenant, and a Temporal schedule or activity, or a
    worker-start loop beside `mcp.sweep` in `services/worker.py`. It takes any `Identity` and checks no role.
  - **Tenant listing.** `ai_source_tenants` (tenant ids only, no row-level security) is written by
    `put_source` (role `aiplane_job`: INSERT only) and `update_source` (role `aiplane_worker`: SELECT and INSERT; only
    the worker lists it). The migrate step backfills it from `ai_sources`: `schema.sql` lifts forced row-level
    security on `ai_sources` for one `INSERT ... SELECT DISTINCT` and forces it again in the same transaction, so
    no other session sees it unforced (tested, `tests/services/test_svc_migrate_backfill.py`). Rows are never deleted,
    so a tenant stays listed after its last source goes (the sweep then finds nothing to do).
  - A document is readable for one store call between setting the ACL and recording the etag; a crash exactly
    there leaves it readable (backed by a committed row) until the next sync.
  - An item's old version is not served while its replacement is being indexed, and a re-index that fails leaves
    the item pending; on a frozen source nothing syncs again, so that item stays unreadable (and is swept after
    7 days) until the source is thawed. Freezing is permanent in this code, so such an item is lost.
- Every method checks the tenant and raises `KeyError` for another tenant's source id, same as not found.

## Not verified / not done

- Nothing ran against real SharePoint, OneDrive or Google Drive. The connector operation names and result shapes
  come from the brief; tests use a scripted fake harness. In particular unverified: whether a reader's token
  may call `permissions` (Graph and Drive often restrict it to owners or editors, in which case mirror refresh
  and `verify_at_query` fail and the document stays at its previous ACL, or is dropped at query time),
  how a delta feed signals its final page (the adapter makes one `delta` call per sync and stores its `next_cursor`),
  and Google's account-wide delta (changes are filtered to files this source has seen, so NEW files in a Google
  folder appear only on `sync(..., full=True)`).
- Encrypted-OOXML and encrypted-PDF detection are byte heuristics tested on synthetic samples, not on files
  produced by Office or a PDF library. A PDF with an empty user password is rejected too (conservative).
- Zip-bomb checks trust the central directory's declared sizes; the parsers still read the real data.
- `ConnectorItemAdapter` cannot check that an operation is `fetch`-kind (the harness protocol exposes no manifest);
  it relies on the harness refusing unconfirmed `action` calls and on the result carrying `content`.
- `ObjectStorageAdapter` cannot enforce tenant layout: the supplied `ObjectStore` must be scoped to the tenant,
  and who may register storage sources is the host's decision. No real S3/GCS/Azure store is included.
- The in-process `SourceService.ingest` and `sync` process items one after another. The scheduled
  `SourceSyncWorkflow` runs up to `AIPLANE_SOURCE_SYNC_CONCURRENCY` items at once (default 4; stage, parse on
  `aiplane-parse`, commit, per item). Every `ConnectorLinkAdapter` call re-reads `connections()`, and changing
  only an ACL re-fetches the file (a store-level `set_acl` would avoid that). Follow-ups.
- The source store is PostgreSQL (`PostgresSourceStore`, `PostgresStagingStore`) when a pool is configured and
  in memory otherwise (dev). Periodic sync has a scheduler (Temporal Schedules, `docs/GENFLOW.md`). There is no
  transactional guarantee between the index and the source state (a crash between indexing and saving state
  re-ingests the item next time, which is idempotent).
- **Staged bytes (T62).** With `AIPLANE_STAGING_S3_BUCKET` set (and `AIPLANE_STAGING_S3_ENDPOINT` for MinIO; credentials
  from the standard `AWS_*` variables), per-item sync keeps document bytes in that bucket under
  `staging/{tenant}/{source}/{owner}/{hash of item key}`, not in `ai_source_staging`. The row keeps metadata and the key
  (`data_key`); `data` stays NULL. The object is deleted when the item commits, is rejected or held, is overwritten by a
  retry (same key), when a new plan replaces the run, when `finish` ends it and when the source is dropped. A write by a
  run that lost the source deletes its own object at once. `BlobStagingStore` (`staging_blobs.py`) wraps any staging
  store; `S3StagingBlobs` (`staging_s3.py`) is the boto3 implementation, confined to `staging/`; bytes are never in
  workflow payloads or logs. The port is `StagingBlobStore` (`staging.py`), not `ObjectStore`, which is read-only.
  - **Orphans.** A run that crashes or is cancelled before `finish` leaves objects until its source is planned or
    dropped again; objects of other sources swept by a plan are not listed. There is no sweeper: put a lifecycle rule
    on the bucket that expires `staging/` after 8 days (longer than the 7 days `STALE_AFTER` after which a run is swept, shorter than any retention
    concern). Example: `aws s3api put-bucket-lifecycle-configuration` with `Filter.Prefix = staging/`, `Expiration.Days = 8`
    (MinIO: `mc ilm rule add --prefix staging/ --expire-days 8`). The Helm chart passes both settings (`config.stagingS3Bucket`, `config.stagingS3Endpoint`; `deploy/README.md`) to `job-api`, `worker-ingest` and `worker-parse`, opens their `s3` egress and takes the keys from
    Secret `aiplane-staging-s3`; it does not create the lifecycle rule.
  - **Rollout.** Set the bucket on every pod at once and only after every pod runs T62 code: a pod that does not know the
    setting keeps writing inline bytes, and a pod that does read rows written either way, but a T62 pod
    that stages to the bucket while an older parse pod is still running leaves that parse pod unable to read the
    bytes (it sees `data_key` and no `data`). Deploy the code, then set the bucket in one release.
  - **Migration.** `data_key` is a new column (`schema.sql`, idempotent). Rows written before it, or with no bucket
    configured, keep inline `data` and are read as before; settling such a row just clears it. Rows live at most one run
    (7 days at the outside, the staging sweep), so once every deployment has the bucket set and one release has passed,
    drop `data` in a later release (`ALTER TABLE ai_source_staging DROP COLUMN data`) and the fallback in `staging_blobs.py`.
- Not in the parsers' reach yet, so rejected as `unsupported_type`: legacy doc/ppt/xls, images.
