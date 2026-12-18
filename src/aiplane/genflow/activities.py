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
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from ..core.events import job_subject
from ..core.models import (
    Artifact,
    Citation,
    DocumentTree,
    Identity,
    JobEvent,
    Passage,
    SearchRequest,
    SearchScope,
    Section,
    content_hash,
)
from ..core.ports import Tool
from ..ctxbuild import Slot, TokenCounter, evidence_slot
from .deps import GenflowDeps
from .modelcall import CallResult, resolve_item, structured_call, union_citations
from .policies import HEARTBEAT_INTERVAL_S, event_job_id
from .ports import AgendaCandidate
from .types import ParsedRef, SectionSummaryRef

log = logging.getLogger(__name__)

SEVERITY_RANK = {"low": 0, "medium": 1, "high": 2}
# Keys whose values are identifiers or enums, never prose: translation must leave them alone.
NON_TRANSLATABLE_KEYS = frozenset(
    {"citation_ids", "citations", "severity", "page", "due", "owner", "agenda_item_id",
     "item_id", "persona_id", "source", "id", "tool_errors"}
)
TRANSLATE_BATCH_CHARS = 12_000
TOOL_LISTING_TIMEOUT_S = 5.0


def _artifact_id(*parts: Any) -> str:
    return "art_" + content_hash(*parts)[:32]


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


def _mmss(ms: int) -> str:
    s = ms // 1000
    return f"{s // 60:02d}:{s % 60:02d}"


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


def _non_retryable(msg: str, type_: str) -> ApplicationError:
    return ApplicationError(msg, type=type_, non_retryable=True)


class GenflowActivities:
    def __init__(self, deps: GenflowDeps):
        self.deps = deps

    def all(self) -> list[Any]:
        """Bound activity methods, ready for Worker(activities=...)."""
        return [
            self.fetch_and_parse, self.index_document, self.detect_agenda, self.summarise_section,
            self.generate_agenda, self.agenda_from_candidate, self.generate_insight,
            self.merge_insights, self.translate_artifact, self.minutes_for_item,
            self.assemble_minutes, self.store_artifact, self.publish_progress,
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
            log.warning("insight tool failed tool=%s type=%s", name, type(exc).__name__)
            errors.append(f"{name}: {type(exc).__name__}")

        async def run(tool: Tool) -> list[Passage]:
            try:
                found = await asyncio.wait_for(tool.run({"query": query}), tool.timeout_s)
            except Exception as exc:  # noqa: BLE001  a failing tool must not fail the insight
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

    # ------------------------------------------------------------ ingestion

    @activity.defn
    async def fetch_and_parse(self, tenant_id: str, doc_id: str) -> ParsedRef:
        blob = await self.deps.documents.fetch(tenant_id, doc_id)
        if blob.tenant_id != tenant_id:
            raise _non_retryable("document belongs to another tenant", "TenantMismatch")
        key = content_hash("fetch_and_parse", tenant_id, doc_id, content_hash(blob.data.hex()))
        ref: ParsedRef | None = None
        hit = await self.deps.cache.get(key)
        if hit is not None and await self.deps.trees.get(tenant_id, doc_id) is not None:
            ref = ParsedRef.model_validate(hit["ref"])
        if ref is None:
            tree, outline = await self.deps.ingestor.parse_and_outline(blob)
            await self.deps.trees.put(tenant_id, doc_id, tree)
            ref = ParsedRef(
                doc_id=doc_id,
                title=tree.title,
                outline=outline,
                section_ids=[s.section_id for s in tree.sections],
                sizes={s.section_id: len(s.text) for s in tree.sections},
            )
            await self.deps.cache.put(key, {"tenant_id": tenant_id, "ref": ref.model_dump()})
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
    async def index_document(self, tenant_id: str, doc_id: str) -> dict:
        blob = await self.deps.documents.fetch(tenant_id, doc_id)
        tree = await self._tree(tenant_id, doc_id)
        task = asyncio.ensure_future(self.deps.ingestor.index_tree(blob, tree))
        try:
            while not task.done():
                activity.heartbeat(doc_id)
                await asyncio.wait({task}, timeout=HEARTBEAT_INTERVAL_S)
        except BaseException:
            task.cancel()
            raise
        return task.result()

    @activity.defn
    async def detect_agenda(self, tenant_id: str, doc_ids: list[str]) -> AgendaCandidate | None:
        for doc_id in doc_ids:
            tree = await self._tree(tenant_id, doc_id)
            candidate = self.deps.ingestor.detect_agenda(tree)
            if candidate is not None and candidate.items:
                return candidate
        return None

    # ------------------------------------------------------------ summaries and agenda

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
        result = await structured_call(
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
    async def generate_agenda(
        self,
        tenant_id: str,
        session_id: str | None,
        doc_ids: list[str],
        summaries: list[SectionSummaryRef] | None = None,
    ) -> Artifact:
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, "agenda")
        shorts = await self._short_summaries(summaries or [])
        passages: list[Passage] = []
        outline: list[str] = []
        for doc_id in doc_ids:
            tree = await self._tree(tenant_id, doc_id)
            for s in tree.sections:
                page = f" (p.{s.page_start})" if s.page_start is not None else ""
                outline.append(f"{'  ' * max(s.level - 1, 0)}- {s.title}{page} [doc {doc_id}]")
                short = shorts.get(f"{doc_id}/{s.section_id}")
                if short:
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
        result = await structured_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=session_id,
            atype=atype,
            persona=None,
            language="en",
            system=self._config_lookup(cfg.prompt, atype.prompt_ref),
            task="Produce the meeting agenda.",
            slots=[ev_slot, outline_slot],
        )
        items, uncited, invalid = self._cited_items(
            result.parsed.get("items", []), id_map, result, text_fields=("title",)
        )
        return Artifact(
            artifact_id=_artifact_id(tenant_id, "agenda", session_id, result.key),
            tenant_id=tenant_id,
            session_id=session_id,
            type="agenda",
            content={
                "items": items,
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
    async def agenda_from_candidate(
        self, tenant_id: str, session_id: str | None, candidate: AgendaCandidate
    ) -> Artifact:
        items = [
            {
                "title": i.title,
                "page": i.page,
                "presenter": i.presenter,
                "citation_ids": [],
                "citations": [i.citation.model_dump(mode="json")],
            }
            for i in candidate.items
        ]
        return Artifact(
            artifact_id=_artifact_id(tenant_id, "agenda", session_id, candidate.model_dump()),
            tenant_id=tenant_id,
            session_id=session_id,
            type="agenda",
            content={"items": items, "source": "extracted", "uncited_dropped": 0},
            citations=union_citations(items),
            status="draft",
            input_hash=content_hash(candidate.model_dump()),
        )

    # ------------------------------------------------------------ insights

    @activity.defn
    async def generate_insight(
        self,
        tenant_id: str,
        session_id: str | None,
        persona_id: str,
        agenda_item: dict[str, Any],
        doc_ids: list[str],
        summaries: list[SectionSummaryRef] | None = None,
        user_id: str = "",
        roles: list[str] | None = None,
    ) -> Artifact | None:
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, "insights")
        persona = self._config_lookup(cfg.persona, persona_id, tenant_id)
        title = str(agenda_item.get("title", ""))
        profile = {**atype.retrieval_profile, **persona.retrieval_profile}
        query = f"{profile.get('query_prefix', '')} {title} {agenda_item.get('description', '')}"
        query = " ".join(query.split())
        passages = await self.deps.retriever.search(
            SearchRequest(
                tenant_id=tenant_id,
                user_id=user_id,
                query=query,
                scope=SearchScope(doc_ids=doc_ids, session_id=session_id),
                k=int(profile.get("k", 8)),
            )
        )
        if not passages:
            return None
        tool_errors: list[str] = []
        if (
            profile.get("connector_tools")
            and self.deps.tools is not None
            and roles
            and user_id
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
        system = f"{persona.system_prompt}\n\n{self._config_lookup(cfg.prompt, atype.prompt_ref)}"
        result = await structured_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=session_id,
            atype=atype,
            persona=persona,
            language="en",
            system=system,
            task=f"Agenda item: {title}\n{agenda_item.get('description', '')}".strip(),
            slots=[ev_slot, sum_slot],
        )
        insights, uncited, invalid = self._cited_items(
            result.parsed.get("insights", []), id_map, result, text_fields=("title", "body")
        )
        for ins in insights:
            ins["agenda_item"] = title
        return Artifact(
            artifact_id=_artifact_id(tenant_id, "insights", session_id, persona_id, result.key),
            tenant_id=tenant_id,
            session_id=session_id,
            type="insights",
            content={
                "agenda_item": title,
                "agenda_item_id": agenda_item.get("id"),
                "insights": insights,
                "tool_errors": tool_errors,
                "uncited_dropped": uncited,
                "invalid_citation_ids_dropped": invalid,
            },
            citations=union_citations(insights),
            status="draft",
            input_hash=result.key,
            prompt_version=atype.prompt_version,
            model=result.model,
            persona_id=persona_id,
        )

    @activity.defn
    async def merge_insights(
        self,
        tenant_id: str,
        session_id: str | None,
        artifact_dicts: list[dict[str, Any]],
        gaps: int = 0,
    ) -> Artifact:
        """Deterministic: dedupe by normalised title, keep the highest severity. No model call."""
        arts = [Artifact.model_validate(a) for a in artifact_dicts]
        best: dict[str, dict[str, Any]] = {}
        order: list[str] = []
        uncited = invalid = 0
        for art in arts:
            if art.tenant_id != tenant_id:
                raise _non_retryable("artifact belongs to another tenant", "TenantMismatch")
            uncited += int(art.content.get("uncited_dropped", 0))
            invalid += int(art.content.get("invalid_citation_ids_dropped", 0))
            for ins in art.content.get("insights", []):
                norm = _norm_title(str(ins.get("title", "")))
                cur = best.get(norm)
                if cur is None:
                    best[norm] = copy.deepcopy(ins)
                    order.append(norm)
                elif SEVERITY_RANK.get(ins.get("severity"), -1) > SEVERITY_RANK.get(
                    cur.get("severity"), -1
                ):
                    best[norm] = copy.deepcopy(ins)
        merged = [best[n] for n in order]
        persona_ids = sorted({a.persona_id for a in arts if a.persona_id})
        return Artifact(
            artifact_id=_artifact_id(tenant_id, "insights", session_id, persona_ids, "merged"),
            tenant_id=tenant_id,
            session_id=session_id,
            type="insights",
            content={
                "insights": merged,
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
        self, tenant_id: str, artifact: Artifact, language: str
    ) -> Artifact:
        if artifact.tenant_id != tenant_id:
            raise _non_retryable("artifact belongs to another tenant", "TenantMismatch")
        if language == artifact.language:
            return artifact
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, "translation")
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

            result = await structured_call(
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

    # ------------------------------------------------------------ minutes

    @activity.defn
    async def minutes_for_item(
        self,
        tenant_id: str,
        session_id: str,
        agenda_item: dict[str, Any],
        segment_window: dict[str, Any] | None = None,
    ) -> dict:
        segments = await self.deps.transcripts.corrected_segments(tenant_id, session_id)
        segments = [s for s in segments if s.source != "assistant"]  # assistant speech is never minuted
        corrected = [
            s for s in segments
            if s.pass_ == "corrected" and s.is_final
            and s.tenant_id == tenant_id and s.session_id == session_id
        ]
        if not corrected:
            raise ApplicationError(
                "corrected transcript is not available yet", type="TranscriptNotReady"
            )
        window = segment_window or {}
        lo, hi = window.get("start_ms"), window.get("end_ms")
        chosen = sorted(
            (s for s in corrected
             if (hi is None or s.start_ms <= hi) and (lo is None or s.end_ms >= lo)),
            key=lambda s: s.start_ms,
        )
        title = str(agenda_item.get("title", ""))
        base = {"agenda_item": title, "agenda_item_id": agenda_item.get("id")}
        if not chosen:
            return {**base, "summary": "", "decisions": [], "action_items": [],
                    "citation_ids": [], "citations": [], "no_transcript": True}
        passages = [
            Passage(
                chunk_id=s.segment_id,
                text=f"[{_mmss(s.start_ms)}] {s.speaker_id or 'Speaker'}: {s.text}",
                score=1.0,
                citation=Citation(
                    doc_id=session_id, block_id=s.segment_id, external_source="transcript"
                ),
            )
            for s in chosen
        ]
        cfg = self.deps.config
        atype = self._config_lookup(cfg.artifact_type, "minutes")
        ev_slot, id_map = evidence_slot(passages, priority=1)
        result = await structured_call(
            self.deps,
            tenant_id=tenant_id,
            session_id=session_id,
            atype=atype,
            persona=None,
            language="en",
            system=self._config_lookup(cfg.prompt, atype.prompt_ref),
            task=f"Write the minutes for agenda item: {title}",
            slots=[ev_slot],
        )
        item, invalid = resolve_item(result.parsed, id_map, result.kept_evidence, ("summary",))
        dropped = result.dropped.get("evidence", 0)
        return {**base, **item, "invalid_citation_ids_dropped": invalid,
                "truncated_segments": dropped, "cache_key": result.key}

    @activity.defn
    async def assemble_minutes(
        self,
        tenant_id: str,
        session_id: str,
        items: list[dict[str, Any]],
        missing: list[str] | None = None,
    ) -> Artifact:
        """Minutes are always a draft: a human reviews them before they become final."""
        return Artifact(
            artifact_id=_artifact_id(tenant_id, "minutes", session_id),
            tenant_id=tenant_id,
            session_id=session_id,
            type="minutes",
            content={"items": items, "missing_items": list(missing or [])},
            citations=union_citations(items),
            status="draft",
            input_hash=content_hash([i.get("cache_key") for i in items]),
            prompt_version=self.deps.config.artifact_type("minutes").prompt_version,
        )

    # ------------------------------------------------------------ outputs

    @activity.defn
    async def store_artifact(self, artifact: Artifact) -> str:
        """At-least-once: the ResultSink must upsert by artifact_id."""
        await self.deps.results.store(artifact)
        return artifact.artifact_id

    @activity.defn
    async def publish_progress(self, event: JobEvent) -> None:
        await self.deps.bus.publish(
            job_subject(event.tenant_id, event_job_id(event.job_id), event.kind),
            event.model_dump(mode="json"),
        )
        if event.kind in ("completed", "failed"):
            await self.deps.notifications.notify(event)
