"""Activities: every side effect and every model call of the generation workflows.

Why: workflows stay deterministic and only replay recorded results; all I/O lives here.
Each model-calling activity goes through `structured_call`, so a finished call is read from
the ActivityCache on retry or re-run and never repeated. Activities hold no state beyond
their dependencies, so one instance serves a whole worker.
"""
from __future__ import annotations

import asyncio
import copy
import json
import logging
import re
import time
from collections.abc import Awaitable
from datetime import timedelta
from typing import Any, TypeVar

from pydantic import ValidationError
from temporalio import activity
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import ApplicationError, ApplicationErrorCategory
from temporalio.service import RPCError, RPCStatusCode

from ..core import telemetry
from ..core.access import NOBODY, audience_key, common_principals
from ..core.events import job_subject
from ..core.models import (
    Artifact,
    Citation,
    DocumentTree,
    Identity,
    JobEvent,
    Passage,
    Section,
    content_hash,
)
from ..core.ports import Tool
from ..ctxbuild import Slot, TokenCounter, evidence_slot
from .audit import audit
from .deps import GenflowDeps
from .evidence import RetrievalEvidence, TranscriptEvidence
from .modelcall import CallResult, resolve_item, structured_call, union_citations
from .policies import HEARTBEAT_INTERVAL_S, event_job_id
from .ports import EvidenceRequest, EvidenceSource, StructureItem, WorkItem
from .recipes import RecipeSpec
from .types import ParsedRef, SectionSummaryRef

log = logging.getLogger(__name__)
T = TypeVar("T")

SEVERITY_RANK = {"low": 0, "medium": 1, "high": 2}
# Keys whose values are identifiers or enums, never prose: translation must leave them alone.
NON_TRANSLATABLE_KEYS = frozenset(
    {"citation_ids", "citations", "severity", "page", "due", "owner", "item_id", "persona_id", "source", "id", "tool_errors"}
)
TRANSLATE_BATCH_CHARS = 12_000
TOOL_LISTING_TIMEOUT_S = 5.0
SLOT_RETRY_DELAY = timedelta(seconds=30)  # how often a queued job asks again; well under the waiter TTL
DESCRIBE_TIMEOUT = timedelta(seconds=5)
# by class name: genflow does not import the retrieval component that defines these
PARSE_REJECTIONS = {"ParseLimitExceeded": "parse_limit_exceeded", "ParseSandboxUnavailable": "sandbox_unavailable"}


def _artifact_id(*parts: Any) -> str:
    return "art_" + content_hash(*parts)[:32]


def _shared(session_id: str | None, audience: list[str] | None) -> list[str] | None:
    """The audience of a session's output, or None for a personal one. A session without an
    audience is refused: falling back to the requester's access would leak to the others."""
    if not session_id:
        return None
    if not audience:
        raise _non_retryable("no_audience", "NoAudience")
    return audience


def _owner(audience: list[str] | None, user_id: str = "") -> tuple[str, ...]:
    """The part of an artifact id that keeps differently filtered content apart."""
    if audience is not None:
        return (audience_key(audience),)
    return (user_id,)


def _job_type(tenant_id: str, job_id: str) -> str:
    """The job type from a `{tenant}:{type}:{key}` workflow id; empty for any other id."""
    rest = job_id.removeprefix(f"{tenant_id}:") if job_id.startswith(f"{tenant_id}:") else ""
    return rest.split(":")[0] if rest.count(":") == 1 else ""


def _norm_title(title: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", title.lower())).strip()


def _section_passages(tree: DocumentTree, section: Section) -> list[Passage]:
    path = section.heading_path or [section.title]
    return [
        Passage(
            chunk_id=b.block_id,
            text=b.text,
            score=1.0,
            citation=Citation(
                doc_id=tree.doc_id,
                page=b.page if b.page is not None else section.page_start,
                block_id=b.block_id,
                section_id=section.section_id,
                heading_path=path,
            ),
        )
        for b in section.blocks
        if b.text.strip()
    ]


def _section_citation(tree: DocumentTree, section: Section) -> Citation:
    return Citation(
        doc_id=tree.doc_id,
        page=section.page_start,
        section_id=section.section_id,
        heading_path=section.heading_path or [section.title],
    )


def _leaves(node: Any, path: tuple, out: list[tuple[tuple, str]]) -> None:
    if isinstance(node, dict):
        for k, v in node.items():
            if k not in NON_TRANSLATABLE_KEYS:
                _leaves(v, path + (k,), out)
    elif isinstance(node, list):
        for i, v in enumerate(node):
            _leaves(v, path + (i,), out)
    elif isinstance(node, str) and node.strip():
        out.append((path, node))


def _set_path(root: Any, path: tuple, value: str) -> None:
    for p in path[:-1]:
        root = root[p]
    root[path[-1]] = value


def _task(template: str, item: WorkItem) -> str:
    return template.replace("{title}", item.title).replace("{description}", item.description).strip()


def _query(profile: dict[str, Any], item: WorkItem) -> str:
    return " ".join(f"{profile.get('query_prefix', '')} {item.title} {item.description}".split())


def _batches(texts: list[str]) -> list[list[int]]:
    batches: list[list[int]] = []
    cur: list[int] = []
    size = 0
    for i, t in enumerate(texts):
        if cur and size + len(t) > TRANSLATE_BATCH_CHARS:
            batches.append(cur)
            cur, size = [], 0
        cur.append(i)
        size += len(t)
    if cur:
        batches.append(cur)
    return batches


async def _heartbeating(work: Awaitable[T], detail: str) -> T:
    """Await `work` while heartbeating; cancelling the activity cancels it."""
    task = asyncio.ensure_future(work)
    try:
        while not task.done():
            activity.heartbeat(detail)
            await asyncio.wait({task}, timeout=HEARTBEAT_INTERVAL_S)
    except BaseException:
        task.cancel()
        raise
    return task.result()


async def _model_call(*args: Any, **kwargs: Any) -> CallResult:
    """A model call can wait a long time on a slow gateway; heartbeating tells Temporal the worker is alive,
    so a killed one is noticed at once. The detail carries no prompt or reply."""
    return await _heartbeating(structured_call(*args, **kwargs), "model_call")


def _non_retryable(msg: str, type_: str) -> ApplicationError:
    return ApplicationError(msg, type=type_, non_retryable=True)


async def _ended(client: Client, workflow_id: str) -> bool:
    """Whether a slot holder stopped without releasing (terminated, timed out). Unsure means no."""
    try:
        found = await client.get_workflow_handle(workflow_id).describe(rpc_timeout=DESCRIBE_TIMEOUT)
    except Exception as exc:  # noqa: BLE001 - only NOT_FOUND proves the holder is gone
        if isinstance(exc, RPCError) and exc.status == RPCStatusCode.NOT_FOUND:
            return True
        log.warning("job slot holder not checked type=%s", type(exc).__name__)
        return False
    # a paused workflow resumes where it was, still counted
    return found.status not in (WorkflowExecutionStatus.RUNNING, WorkflowExecutionStatus.PAUSED)


class GenflowActivities:
    def __init__(self, deps: GenflowDeps):
        self.deps = deps

    def all(self) -> list[Any]:
        """Bound activity methods, ready for Worker(activities=...)."""
        return [
            self.resolve_audience, self.readable_doc_ids, self.fetch_and_parse, self.index_document, self.extract_structure, self.summarise_section,
            self.generate_artifact, self.artifact_from_structure, self.resolve_items, self.map_item,
            self.merge_items, self.translate_artifact, self.process_item, self.assemble_items,
            self.store_artifact, self.publish_progress, self.acquire_job_slot, self.release_job_slot,
            self.parse_sync_item,
        ]

    # ------------------------------------------------------------ helpers

    async def _tree(self, tenant_id: str, doc_id: str) -> DocumentTree:
        tree = await self.deps.trees.get(tenant_id, doc_id)
        if tree is None:
            raise _non_retryable(f"no parsed tree for document {doc_id!r}", "NonRetryable")
        if tree.tenant_id != tenant_id:
            raise _non_retryable("tree belongs to another tenant", "TenantMismatch")
        return tree

    def _config_lookup(self, fn, *args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except KeyError as exc:
            raise _non_retryable(str(exc), "UnknownConfiguration") from exc

    async def _short_summaries(self, refs: list[SectionSummaryRef]) -> dict[str, str]:
        out: dict[str, str] = {}
        for ref in refs:
            hit = await self.deps.cache.get(ref.key)
            if hit and "parsed" in hit:
                out[f"{ref.doc_id}/{ref.section_id}"] = hit["parsed"].get("short", "")
        return out

    async def _tool_passages(
        self, identity: Identity, allowed: list[str], query: str
    ) -> tuple[list[Passage], list[str]]:
        """Search the allowed tools as this user. Failures are reported by type only, never raised."""
        errors: list[str] = []

        def failed(name: str, exc: Exception) -> None:
            log.warning("connector tool failed tool=%s type=%s", name, type(exc).__name__)
            errors.append(f"{name}: {type(exc).__name__}")

        async def run(tool: Tool) -> list[Passage]:
            try:
                found = await asyncio.wait_for(tool.run({"query": query}), tool.timeout_s)
            except Exception as exc:  # noqa: BLE001  a failing tool must not fail the item
                failed(tool.name, exc)
                return []
            return [
                p.model_copy(update={"citation": p.citation.model_copy(
                    update={"external_source": p.citation.external_source or tool.name}
                )})
                for p in found
            ]

        try:
            tools = await asyncio.wait_for(
                self.deps.tools.tools(identity), TOOL_LISTING_TIMEOUT_S
            )
        except Exception as exc:  # noqa: BLE001
            failed("tools", exc)
            return [], errors
        outcomes = await asyncio.gather(*(run(t) for t in tools if t.name in allowed))
        passages = [p for found in outcomes for p in found]
        passages.sort(key=lambda p: p.score, reverse=True)
        return passages, errors

    async def _parse(self, blob: Any, tenant_id: str, target: dict[str, str], detail: str) -> Any:
        """Parse with a duration metric; a file the parser refuses is counted and audited, then re-raised."""
        started = time.monotonic()
        outcome = "success"
        try:
            return await _heartbeating(self.deps.ingestor.parse_and_outline(blob), detail)
        except Exception as exc:
            reason = PARSE_REJECTIONS.get(type(exc).__name__)
            outcome = "rejected" if reason else "error"
            if reason:
                reason = getattr(exc, "reason", reason) if type(exc).__name__ == "ParseLimitExceeded" else reason
                telemetry.counter("aiplane.parse.rejected").add(1, {"reason": reason})
                audit("parse.rejected", tenant_id=tenant_id, target=target, outcome="denied", reason=reason)
            raise
        finally:
            telemetry.histogram("aiplane.parse.duration", "s").record(time.monotonic() - started, {"outcome": outcome})

    # ------------------------------------------------------------ tenant job cap

    @activity.defn
    async def acquire_job_slot(self, tenant_id: str) -> None:
        """Returns once the calling workflow holds a slot; while the tenant is full it fails with a
        retry delay, so waiting costs no worker slot and no history."""
        slots, cap, job = self.deps.slots, self.deps.tenant_job_cap, activity.info().workflow_id
        if await slots.acquire(tenant_id, job, cap):
            return
        # only the head of the queue asks Temporal about the holders: that load grows with the cap, not the backlog
        holders = await slots.running(tenant_id, job)
        ended = await asyncio.gather(*(_ended(activity.client(), h) for h in holders))
        reaped = [holder for holder, gone in zip(holders, ended) if gone]
        for holder in reaped:
            await slots.release(tenant_id, holder)
        if not (reaped and await slots.acquire(tenant_id, job, cap)):
            raise ApplicationError(
                "tenant is at its job capacity", type="TenantAtCapacity", next_retry_delay=SLOT_RETRY_DELAY,
                category=ApplicationErrorCategory.BENIGN,  # expected: not worth a warning every retry
            )

    @activity.defn
    async def release_job_slot(self, tenant_id: str) -> None:
        await self.deps.slots.release(tenant_id, activity.info().workflow_id)

    # ------------------------------------------------------------ access

    @activity.defn
    async def resolve_audience(self, tenant_id: str, session_id: str) -> list[str]:
        if self.deps.session_context is None:
            return []
        return sorted(set(await self.deps.session_context.audience(tenant_id, session_id)))

    @activity.defn
    async def readable_doc_ids(
        self, tenant_id: str, doc_ids: list[str], audience: list[str] | None, user_id: str
    ) -> list[str]:
        """The documents every member of the audience may read; without one, the requester."""
        members = audience if audience is not None else [user_id]
        principals: set[str] = set()
        resolver = self.deps.principals
        if resolver is not None and members != [""]:
            principals = common_principals(
                await asyncio.gather(*(resolver.principals(tenant_id, m) for m in members))
            )
        principals.discard(NOBODY)
        readable = []
        for doc_id in doc_ids:
            blob = await self.deps.documents.fetch(tenant_id, doc_id)
            if blob.tenant_id != tenant_id:
                raise _non_retryable("document belongs to another tenant", "TenantMismatch")
            if not blob.acl_principals or principals.intersection(blob.acl_principals):
                readable.append(doc_id)
        return readable

    # ------------------------------------------------------------ ingestion

    @activity.defn
    async def fetch_and_parse(self, tenant_id: str, doc_id: str) -> ParsedRef:
        # the host fetch counts too: a slow one must not look like a lost worker
        return await _heartbeating(self._fetch_and_parse(tenant_id, doc_id), doc_id)

    async def _fetch_and_parse(self, tenant_id: str, doc_id: str) -> ParsedRef:
        blob = await self.deps.documents.fetch(tenant_id, doc_id)
        if blob.tenant_id != tenant_id:
            raise _non_retryable("document belongs to another tenant", "TenantMismatch")
        key = content_hash("fetch_and_parse", tenant_id, doc_id, content_hash(blob.data.hex()))
        stored = await self.deps.trees.parsed_ref(tenant_id, doc_id, key)
        if stored is not None:
            ref = ParsedRef.model_validate(stored)
        else:
            tree, outline = await self._parse(blob, tenant_id, {"document_id": doc_id}, doc_id)
            ref = ParsedRef(
                doc_id=doc_id,
                title=tree.title,
                outline=outline,
                section_ids=[s.section_id for s in tree.sections],
                sizes={s.section_id: len(s.text) for s in tree.sections},
            )
            await self.deps.trees.put(tenant_id, doc_id, tree, key, ref.model_dump())
        workflow_id = activity.info().workflow_id
        await self.deps.bus.publish(
            job_subject(tenant_id, event_job_id(workflow_id), "outlined"),
            {
                "event": "pack.outlined",
                "tenant_id": tenant_id,
                "job_id": workflow_id,
                "doc_id": doc_id,
                "title": ref.title,
                "sections": len(ref.section_ids),
            },
        )
        return ref

    @activity.defn
    async def parse_sync_item(self, tenant_id: str, source_id: str, item_key: str) -> None:
        """Parse the bytes a source-sync run staged and store the tree in the same row. A file over a
        parse limit is recorded for the commit step to reject, not raised: retrying cannot help."""
        await _heartbeating(self._parse_sync_item(tenant_id, source_id, item_key), source_id)

    async def _parse_sync_item(self, tenant_id: str, source_id: str, item_key: str) -> None:
        staging = self.deps.staging
        if staging is None:
            raise _non_retryable("source sync staging is not configured on this worker", "NonRetryable")
        owner = activity.info().workflow_id
        try:
            blob = await staging.blob(tenant_id, source_id, item_key, owner)
        except Exception as exc:  # noqa: BLE001 - the storage error may name a key or endpoint: class name only
            raise ApplicationError(type(exc).__name__, type=type(exc).__name__) from None
        if blob is None:  # parsed by an earlier attempt, or the run was taken over
            return
        try:
            tree, _ = await self._parse(blob, tenant_id, {"source_id": source_id}, source_id)
        except Exception as exc:  # noqa: BLE001 - re-raised below with the class name only
            # by name: genflow does not import the retrieval component that defines the exception
            if type(exc).__name__ == "ParseLimitExceeded":
                await staging.put_tree(tenant_id, source_id, item_key, owner, None, getattr(exc, "reason", "parse_limit_exceeded"))
                return
            raise ApplicationError(type(exc).__name__, type=type(exc).__name__) from None
        await staging.put_tree(tenant_id, source_id, item_key, owner, tree, "")

    @activity.defn
    async def index_document(self, tenant_id: str, doc_id: str) -> dict:
        return await _heartbeating(self._index_document(tenant_id, doc_id), doc_id)

    async def _index_document(self, tenant_id: str, doc_id: str) -> dict:
        blob = await self.deps.documents.fetch(tenant_id, doc_id)
        tree = await self._tree(tenant_id, doc_id)
        return await self.deps.ingestor.index_tree(blob, tree)

    @activity.defn
    async def extract_structure(
        self, tenant_id: str, extractor: str, doc_ids: list[str]
    ) -> list[StructureItem] | None:
        found = self.deps.extractors.get(extractor)
        if found is None:
            raise _non_retryable(f"unknown extractor {extractor!r}", "UnknownConfiguration")
        for doc_id in doc_ids:
            items = found.extract(await self._tree(tenant_id, doc_id))
            if items:
                return items
        return None

    # ------------------------------------------------------------ summaries, extract or generate

    @activity.defn
    async def summarise_section(
        self, tenant_id: str, doc_id: str, section_id: str
    ) -> SectionSummaryRef:
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, "section_summary")
        tree = await self._tree(tenant_id, doc_id)
        section = next((s for s in tree.sections if s.section_id == section_id), None)
        if section is None:
            raise _non_retryable(f"section {section_id!r} not in document {doc_id!r}", "NonRetryable")
        passages = _section_passages(tree, section)
        slot, _ = evidence_slot(passages, priority=1)
        result = await _model_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=None,
            atype=atype,
            persona=None,
            language="en",
            system=self._config_lookup(cfg.prompt, atype.prompt_ref),
            task=f"Summarise the section titled {section.title!r}.",
            slots=[slot],
        )
        counter = TokenCounter(cfg.model_for(atype.model_tier))
        return SectionSummaryRef(
            doc_id=doc_id,
            section_id=section_id,
            key=result.key,
            long_tokens=counter.count(result.parsed.get("long", "")),
            short_tokens=counter.count(result.parsed.get("short", "")),
            cached=result.cached,
        )

    @activity.defn
    async def generate_artifact(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_type: str,
        spec: RecipeSpec,
        doc_ids: list[str],
        summaries: list[SectionSummaryRef] | None = None,
        audience: list[str] | None = None,
    ) -> Artifact:
        audience = _shared(session_id, audience)
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, artifact_type)
        shorts = await self._short_summaries(summaries or [])
        passages: list[Passage] = []
        outline: list[str] = []
        for doc_id in doc_ids:
            tree = await self._tree(tenant_id, doc_id)
            for s in tree.sections:
                page = f" (p.{s.page_start})" if s.page_start is not None else ""
                outline.append(f"{'  ' * max(s.level - 1, 0)}- {s.title}{page} [doc {doc_id}]")
                short = shorts.get(f"{doc_id}/{s.section_id}")
                if not spec.summarise:
                    passages.extend(_section_passages(tree, s))
                elif short:
                    passages.append(
                        Passage(
                            chunk_id=f"{doc_id}/{s.section_id}",
                            text=f"{s.title}: {short}",
                            score=1.0,
                            citation=_section_citation(tree, s),
                        )
                    )
        ev_slot, id_map = evidence_slot(passages, priority=1)
        outline_slot = Slot("outline", 2, outline, trim="drop_last", header="Document outline:")
        result = await _model_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=session_id,
            atype=atype,
            persona=None,
            language="en",
            system=self._config_lookup(cfg.prompt, atype.prompt_ref),
            task=spec.task,
            slots=[ev_slot, outline_slot],
        )
        items, uncited, invalid = self._cited_items(
            result.parsed.get(spec.items_key, []), id_map, result, tuple(spec.text_fields)
        )
        return Artifact(
            artifact_id=_artifact_id(
                tenant_id, artifact_type, session_id, *(_owner(audience) if audience else ()), result.key
            ),
            tenant_id=tenant_id,
            session_id=session_id,
            type=artifact_type,
            content={
                spec.items_key: items,
                "source": "generated",
                "uncited_dropped": uncited,
                "invalid_citation_ids_dropped": invalid,
            },
            citations=union_citations(items),
            status="draft",
            input_hash=result.key,
            prompt_version=atype.prompt_version,
            model=result.model,
        )

    @staticmethod
    def _cited_items(
        raw_items: list[dict[str, Any]],
        id_map: dict[str, Citation],
        result: CallResult,
        text_fields: tuple[str, ...],
    ) -> tuple[list[dict[str, Any]], int, int]:
        """Keep only items with at least one valid citation; count what was dropped."""
        kept_items: list[dict[str, Any]] = []
        uncited = invalid_total = 0
        for raw in raw_items:
            item, invalid = resolve_item(raw, id_map, result.kept_evidence, text_fields)
            invalid_total += invalid
            if item["citations"]:
                kept_items.append(item)
            else:
                uncited += 1
        return kept_items, uncited, invalid_total

    @activity.defn
    async def artifact_from_structure(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_type: str,
        spec: RecipeSpec,
        found: list[StructureItem],
        audience: list[str] | None = None,
    ) -> Artifact:
        audience = _shared(session_id, audience)
        items = [
            {
                "title": i.title,
                "page": i.page,
                **i.fields,
                "citation_ids": [],
                "citations": [i.citation.model_dump(mode="json")],
            }
            for i in found
        ]
        dumped = [i.model_dump() for i in found]
        return Artifact(
            artifact_id=_artifact_id(
                tenant_id, artifact_type, session_id, *(_owner(audience) if audience else ()), dumped
            ),
            tenant_id=tenant_id,
            session_id=session_id,
            type=artifact_type,
            content={spec.items_key: items, "source": "extracted", "uncited_dropped": 0},
            citations=union_citations(items),
            status="draft",
            input_hash=content_hash(dumped),
        )

    # ------------------------------------------------------------ map and reduce

    @activity.defn
    async def resolve_items(
        self, tenant_id: str, source: str, session_id: str | None, request_items: list[dict[str, Any]]
    ) -> list[WorkItem]:
        found = self.deps.item_sources.get(source)
        if found is None:
            raise _non_retryable(f"unknown item source {source!r}", "UnknownConfiguration")
        try:
            return await found.items(tenant_id, session_id, request_items)
        except ValidationError:  # its text quotes the input
            raise _non_retryable("a work item is not valid", "NonRetryable") from None

    @activity.defn
    async def map_item(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_type: str,
        spec: RecipeSpec,
        persona_id: str | None,
        item: WorkItem,
        doc_ids: list[str],
        summaries: list[SectionSummaryRef] | None = None,
        user_id: str = "",
        roles: list[str] | None = None,
        audience: list[str] | None = None,
    ) -> Artifact | None:
        audience = _shared(session_id, audience)
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, artifact_type)
        persona = self._config_lookup(cfg.persona, persona_id, tenant_id) if persona_id else None
        profile = {**atype.retrieval_profile, **(persona.retrieval_profile if persona else {})}
        query = _query(profile, item)
        passages = await RetrievalEvidence(self.deps.retriever).evidence(
            EvidenceRequest(
                tenant_id=tenant_id, user_id=user_id, session_id=session_id, doc_ids=doc_ids,
                query=query, k=int(profile.get("k", 8)), item=item, audience=audience,
            )
        )
        if not passages:
            return None
        tool_errors: list[str] = []
        # Tools are chosen by the requester's roles; other readers of a session artifact may lack them.
        if (
            audience is None
            and profile.get("connector_tools")
            and self.deps.tools is not None
            and roles
            and user_id
            and persona is not None
            and persona.allowed_tools
        ):
            identity = Identity(
                tenant_id=tenant_id, user_id=user_id, session_id=session_id, roles=roles
            )
            found, tool_errors = await self._tool_passages(identity, persona.allowed_tools, query)
            # after the documents: an over-budget prompt drops from the end
            passages = [*passages, *found]
        ev_slot, id_map = evidence_slot(
            passages, priority=1, use_parent=bool(profile.get("use_parent", False))
        )
        # Temporal drops all type hints when a caller omits the trailing args, leaving dicts here.
        shorts = await self._short_summaries(
            [SectionSummaryRef.model_validate(s) for s in summaries or []]
        )
        sum_slot = Slot(
            "summaries", 3, [f"{k}: {v}" for k, v in sorted(shorts.items())],
            trim="drop_last", header="Document summaries:",
        )
        system = self._config_lookup(cfg.prompt, atype.prompt_ref)
        if persona is not None:
            system = f"{persona.system_prompt}\n\n{system}"
        result = await _model_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=session_id,
            atype=atype,
            persona=persona,
            language="en",
            system=system,
            task=_task(spec.task, item),
            slots=[ev_slot, sum_slot],
        )
        items, uncited, invalid = self._cited_items(
            result.parsed.get(spec.items_key, []), id_map, result, tuple(spec.text_fields)
        )
        for entry in items:
            entry["item_title"] = item.title
        return Artifact(
            artifact_id=_artifact_id(tenant_id, artifact_type, session_id, persona_id, result.key),
            tenant_id=tenant_id,
            session_id=session_id,
            type=artifact_type,
            content={
                "item_title": item.title,
                "item_id": item.id,
                spec.items_key: items,
                "tool_errors": tool_errors,
                "uncited_dropped": uncited,
                "invalid_citation_ids_dropped": invalid,
            },
            citations=union_citations(items),
            status="draft",
            input_hash=result.key,
            prompt_version=atype.prompt_version,
            model=result.model,
            persona_id=persona_id,
        )

    @activity.defn
    async def merge_items(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_type: str,
        spec: RecipeSpec,
        artifact_dicts: list[dict[str, Any]],
        gaps: int = 0,
        user_id: str = "",
        audience: list[str] | None = None,
    ) -> Artifact:
        """Deterministic, no model call. `dedupe` merges equal titles and keeps the highest severity."""
        audience = _shared(session_id, audience)
        arts = [Artifact.model_validate(a) for a in artifact_dicts]
        merged: list[dict[str, Any]] = []
        position: dict[str, int] = {}
        uncited = invalid = 0
        for art in arts:
            if art.tenant_id != tenant_id:
                raise _non_retryable("artifact belongs to another tenant", "TenantMismatch")
            uncited += int(art.content.get("uncited_dropped", 0))
            invalid += int(art.content.get("invalid_citation_ids_dropped", 0))
            for entry in art.content.get(spec.items_key, []):
                norm = _norm_title(str(entry.get("title", ""))) if spec.reduce == "dedupe" else ""
                at = position.get(norm) if norm else None
                if at is None:
                    if norm:
                        position[norm] = len(merged)
                    merged.append(copy.deepcopy(entry))
                elif SEVERITY_RANK.get(entry.get("severity"), -1) > SEVERITY_RANK.get(
                    merged[at].get("severity"), -1
                ):
                    merged[at] = copy.deepcopy(entry)
        persona_ids = sorted({a.persona_id for a in arts if a.persona_id})
        return Artifact(
            # the content follows who may see it, so different readers never overwrite each other's
            artifact_id=_artifact_id(
                tenant_id, artifact_type, session_id, *_owner(audience, user_id), persona_ids, "merged"
            ),
            tenant_id=tenant_id,
            session_id=session_id,
            type=artifact_type,
            content={
                spec.items_key: merged,
                "tool_errors": sorted({e for a in arts for e in a.content.get("tool_errors", [])}),
                "uncited_dropped": uncited,
                "invalid_citation_ids_dropped": invalid,
                "source_artifacts": sorted(a.artifact_id for a in arts),
            },
            citations=union_citations(merged),
            status="partial" if gaps else "draft",
            input_hash=content_hash(sorted(a.input_hash for a in arts)),
            prompt_version=arts[0].prompt_version if arts else "",
            model=arts[0].model if arts else "",
            persona_id=persona_ids[0] if len(persona_ids) == 1 else None,
        )

    # ------------------------------------------------------------ translation

    @activity.defn
    async def translate_artifact(
        self, tenant_id: str, artifact: Artifact, language: str, artifact_type: str = "translation"
    ) -> Artifact:
        if artifact.tenant_id != tenant_id:
            raise _non_retryable("artifact belongs to another tenant", "TenantMismatch")
        if language == artifact.language:
            return artifact
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, artifact_type)
        content = copy.deepcopy(artifact.content)
        leaves: list[tuple[tuple, str]] = []
        _leaves(content, (), leaves)
        texts = [t for _, t in leaves]
        keys: list[str] = []
        model = ""
        for batch in _batches(texts):
            chunk = [texts[i] for i in batch]

            def _check(data: dict[str, Any], n: int = len(chunk)) -> str | None:
                try:
                    out = json.loads(data.get("text", ""))
                except (TypeError, json.JSONDecodeError):
                    return "text must be a JSON list of strings"
                if not (isinstance(out, list) and len(out) == n and all(isinstance(x, str) for x in out)):
                    return f"text must be a JSON list of exactly {n} strings"
                return None

            result = await _model_call(
                self.deps,
                tenant_id=tenant_id,
                session_id=artifact.session_id,
                atype=atype,
                persona=None,
                language=language,
                system=self._config_lookup(cfg.prompt, atype.prompt_ref),
                task=(
                    f"Translate every string in the JSON list into {language}. Keep evidence "
                    "ids such as [E1] unchanged. Return an object whose text field holds a "
                    f"JSON list of exactly {len(chunk)} translated strings, in the same order."
                ),
                slots=[Slot("source", 1, json.dumps(chunk, ensure_ascii=False), trim="none",
                            header="Strings to translate:")],
                extra_validator=_check,
            )
            translated = json.loads(result.parsed["text"])
            for idx, new in zip(batch, translated):
                _set_path(content, leaves[idx][0], new)
            keys.append(result.key)
            model = result.model
        return Artifact(
            artifact_id=_artifact_id(artifact.artifact_id, "translated", language),
            tenant_id=tenant_id,
            session_id=artifact.session_id,
            type=artifact.type,
            language=language,
            content=content,
            citations=list(artifact.citations),
            status=artifact.status,
            input_hash=content_hash(keys),
            prompt_version=atype.prompt_version,
            model=model or artifact.model,
            persona_id=artifact.persona_id,
        )

    # ------------------------------------------------------------ per item

    @activity.defn
    async def process_item(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_type: str,
        spec: RecipeSpec,
        item: WorkItem,
        doc_ids: list[str] | None = None,
        user_id: str = "",
        audience: list[str] | None = None,
    ) -> dict:
        audience = _shared(session_id, audience)
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, artifact_type)
        transcript = spec.evidence == "transcript"
        source: EvidenceSource = (
            TranscriptEvidence(self.deps.transcripts) if transcript
            else RetrievalEvidence(self.deps.retriever)
        )
        profile = atype.retrieval_profile
        passages = await source.evidence(
            EvidenceRequest(
                tenant_id=tenant_id, user_id=user_id, session_id=session_id, doc_ids=doc_ids or [],
                query=_query(profile, item), k=int(profile.get("k", 8)), item=item, audience=audience,
            )
        )
        base = {"item_title": item.title, "item_id": item.id}
        if not passages:
            empty = {
                key: [] if field.get("type") == "array" else ""
                for key, field in atype.output_schema.get("properties", {}).items()
            }
            missing = "no_transcript" if transcript else "no_evidence"
            return {**base, **empty, "citation_ids": [], "citations": [], missing: True}
        ev_slot, id_map = evidence_slot(passages, priority=1)
        result = await _model_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=session_id,
            atype=atype,
            persona=None,
            language="en",
            system=self._config_lookup(cfg.prompt, atype.prompt_ref),
            task=_task(spec.task, item),
            slots=[ev_slot],
        )
        resolved, invalid = resolve_item(
            result.parsed, id_map, result.kept_evidence, tuple(spec.text_fields)
        )
        truncated = "truncated_segments" if transcript else "truncated_evidence"
        return {**base, **resolved, "invalid_citation_ids_dropped": invalid,
                truncated: result.dropped.get("evidence", 0), "cache_key": result.key}

    @activity.defn
    async def assemble_items(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_type: str,
        spec: RecipeSpec,
        items: list[dict[str, Any]],
        missing: list[str] | None = None,
        user_id: str = "",
        audience: list[str] | None = None,
    ) -> Artifact:
        """Always a draft: a human reviews it before it becomes final."""
        audience = _shared(session_id, audience)
        atype = self._config_lookup(self.deps.config.artifact_type, artifact_type)
        return Artifact(
            artifact_id=_artifact_id(tenant_id, artifact_type, session_id, *_owner(audience, user_id)),
            tenant_id=tenant_id,
            session_id=session_id,
            type=artifact_type,
            content={spec.items_key: items, "missing_items": list(missing or [])},
            citations=union_citations(items),
            status="draft",
            input_hash=content_hash([i.get("cache_key") for i in items]),
            prompt_version=atype.prompt_version,
        )

    # ------------------------------------------------------------ outputs

    @activity.defn
    async def store_artifact(
        self, artifact: Artifact, audience: list[str] | None = None, requester: str = ""
    ) -> str:
        """At-least-once: the ResultSink must upsert by artifact_id. `audience` is who the content
        was built for; a session artifact is not stored without it, nor once someone outside it
        can see the session, nor after `requester` (when given) has left it."""
        if isinstance(artifact, dict):  # an in-flight task from before the signature changed
            artifact = Artifact.model_validate(artifact)
        target = {"artifact_id": artifact.artifact_id, **({"session_id": artifact.session_id} if artifact.session_id else {})}
        who = {"tenant_id": artifact.tenant_id, "user_id": requester or None, "target": target,
               "attributes": {"artifact_type": artifact.type}}

        def refuse(reason: str, type_: str) -> ApplicationError:
            audit("artifact.refused", **who, outcome="denied", reason=reason)
            return _non_retryable(reason, type_)

        if artifact.session_id:
            if audience is None:  # content a caller supplied, for example to a translation job
                raise refuse("no_audience", "NoAudience")
            current = await self.resolve_audience(artifact.tenant_id, artifact.session_id)
            if not current or set(current) - set(audience):
                raise refuse("audience_changed", "AudienceChanged")
            if requester and requester not in current:
                raise refuse("requester_not_in_audience", "RequesterNotInAudience")
        await self.deps.results.store(artifact)
        audit("artifact.stored", **who)
        return artifact.artifact_id

    @activity.defn
    async def publish_progress(self, event: JobEvent) -> None:
        payload = event.model_dump(mode="json")
        if activity.in_activity():  # the same on every retry of this activity, so the bus and the client can drop a repeat
            info = activity.info()
            payload["event_id"] = f"{info.workflow_run_id}/{info.activity_id}"
        await self.deps.bus.publish(job_subject(event.tenant_id, event_job_id(event.job_id), event.kind), payload)
        if event.kind in ("completed", "failed"):
            self._report_finished(event)
            await self.deps.notifications.notify(event)

    @staticmethod
    def _report_finished(event: JobEvent) -> None:
        """The job's terminal audit event and metric; only here, never from workflow code (a replay would repeat it)."""
        state = str(event.detail.get("state") or event.kind)
        job_type = _job_type(event.tenant_id, event.job_id)
        failed = event.kind == "failed"
        telemetry.counter("aiplane.job.finished").add(1, {"artifact_type": job_type, "outcome": state})
        audit(
            f"job.{event.kind}", tenant_id=event.tenant_id, target={"job_id": event.job_id},
            outcome="error" if failed else "success", reason=str(event.detail.get("reason") or "") if failed else "",
            attributes={"state": state, **({"artifact_type": job_type} if job_type else {})},
        )
