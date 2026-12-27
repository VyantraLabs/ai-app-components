"""Temporal workflows. Deterministic: no I/O, clocks or randomness here; all of it is in activities.

Why: a crash resumes at the failed step, finished model calls are replayed from history (and
from the ActivityCache on re-runs), and one failed item is recorded and reported instead of
failing the job. Each workflow exposes a `status` query and a cooperative `cancel` signal.
"""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, TypeVar

from temporalio import workflow
from temporalio.exceptions import ActivityError, ChildWorkflowError

with workflow.unsafe.imports_passed_through():
    from ..core.models import Artifact, JobEvent, JobStatus, content_hash
    from .activities import GenflowActivities as A
    from .orchestration import Outcome, StatusTracker, describe_error, run_bounded
    from .policies import (
        BULK_QUEUE,
        INGEST_QUEUE,
        index_opts,
        io_opts,
        model_opts,
        notify_opts,
        parse_opts,
        slot_release_opts,
        slot_wait_opts,
        waiting_opts,
    )
    from .ports import StructureItem, WorkItem
    from .types import (
        ExtractOrGenerateInput,
        ExtractOrGenerateResult,
        MapReduceInput,
        MapReduceResult,
        PackIngestInput,
        PackIngestResult,
        ParsedRef,
        PerItemInput,
        PerItemResult,
        SectionSummaryRef,
        TranslateInput,
        TranslateResult,
    )


async def _act(method: Any, args: list[Any], opts: dict[str, Any]) -> Any:
    return await workflow.execute_activity_method(method, args=args, **opts)


async def _emit(t: StatusTracker, kind: str, **detail: Any) -> None:
    """Best-effort progress event: a lost event must never fail the job."""
    event = JobEvent(
        tenant_id=t.tenant_id, job_id=t.job_id, kind=kind, percent=t.percent, detail=detail,  # type: ignore[arg-type]
        correlation_id=t.correlation_id, seq=t.next_seq(),
    )
    try:
        await _act(A.publish_progress, [event], notify_opts())
    except ActivityError as exc:
        workflow.logger.warning("progress event not published: %s", describe_error(exc))


async def _store(artifact: Artifact, audience: list[str] | None, requester: str) -> str:
    # patched: a history recorded before this check must replay without it
    who = requester if workflow.patched("t59-requester-at-store") else ""
    return await _act(A.store_artifact, [artifact, audience, who], io_opts())


async def _audience(t: StatusTracker, inp: Any) -> tuple[list[str] | None, str | None]:
    """Who the output of this job is for (None for a personal job), and why the job must fail
    before anything is read: a session with nobody to build for, or a requester outside it."""
    if not inp.session_id:
        return None, None
    try:
        found = await _act(A.resolve_audience, [inp.tenant_id, inp.session_id], io_opts())
    except ActivityError as exc:
        t.item("audience", "failed", describe_error(exc))
        return [], "no_audience"
    refusal = (
        "no_audience" if not found
        # patched: a history recorded before this check must replay without it
        else "requester_not_in_audience"
        if inp.user_id not in found and workflow.patched("t41-requester-in-audience")
        else None
    )
    if refusal:
        t.item("audience", "failed", refusal)
    return found, refusal


async def _refuse(t: StatusTracker, reason: str) -> str:
    state = t.finish(produced_any=False)
    await _emit(t, "failed", state=state, reason=reason)
    return state


async def _readable(
    t: StatusTracker, inp: Any, doc_ids: list[str], audience: list[str] | None, limit: int
) -> list[str]:
    readable: set[str] = set()

    def done(doc_id: str, out: Outcome) -> None:
        if out.ok and out.value:
            readable.add(doc_id)
        elif out.ok:
            t.item(f"access:{doc_id}", "failed", "not_readable_by_audience")
        elif not out.skipped:
            t.item(f"parse:{doc_id}", "failed", out.error)

    # one call per document, so one that cannot be fetched is a gap and not a failed job
    await run_bounded(
        doc_ids,
        lambda d: _act(A.readable_doc_ids, [inp.tenant_id, [d], audience, inp.user_id], io_opts()),
        limit=limit,
        should_stop=lambda: t.cancelled,
        on_done=done,
    )
    return [d for d in doc_ids if d in readable]


async def _parse_docs(
    t: StatusTracker, inp: Any, doc_ids: list[str], audience: list[str] | None, limit: int
) -> list[ParsedRef]:
    doc_ids = await _readable(t, inp, doc_ids, audience, limit)
    parsed: dict[str, ParsedRef] = {}

    def done(doc_id: str, out: Outcome) -> None:
        if out.ok:
            parsed[doc_id] = out.value
            t.item(f"parse:{doc_id}", "done")
        elif not out.skipped:
            t.item(f"parse:{doc_id}", "failed", out.error)

    await run_bounded(
        doc_ids,
        lambda d: _act(A.fetch_and_parse, [inp.tenant_id, d], parse_opts()),
        limit=limit,
        should_stop=lambda: t.cancelled,
        on_start=lambda d: t.item(f"parse:{d}", "running"),
        on_done=done,
    )
    return [parsed[d] for d in doc_ids if d in parsed]


async def _summarise(
    t: StatusTracker, inp: Any, refs: list[ParsedRef], limit: int, lo: int, hi: int
) -> list[SectionSummaryRef]:
    targets = [(r.doc_id, s) for r in refs for s in r.section_ids]
    summaries: dict[tuple[str, str], SectionSummaryRef] = {}
    count = 0

    def done(target: tuple[str, str], out: Outcome) -> None:
        nonlocal count
        count += 1
        item = f"summarise:{target[0]}/{target[1]}"
        if out.ok:
            summaries[target] = out.value
            t.item(item, "done")
        elif not out.skipped:
            t.item(item, "failed", out.error)
        t.progress(lo, hi, count, len(targets))

    await run_bounded(
        targets,
        lambda x: _act(A.summarise_section, [inp.tenant_id, x[0], x[1]], model_opts()),
        limit=limit,
        should_stop=lambda: t.cancelled,
        on_done=done,
    )
    return [summaries[x] for x in targets if x in summaries]


# ====================================================================== tenant job cap

R = TypeVar("R")


class _JobSlot:
    """This job's share of its tenant's cap. Only top-level bulk and ingest jobs take one: a child
    waiting behind its own parent would never start."""

    def __init__(self, t: StatusTracker) -> None:
        info = workflow.info()
        self._t = t
        # patched: a history recorded before the cap must replay without its activities
        self._wanted = (
            info.parent is None and info.task_queue in (BULK_QUEUE, INGEST_QUEUE)
            and workflow.patched("t50-job-slot")
        )
        self._held = False  # true from the first request: a queued job has a row to remove too

    async def take(self) -> bool:
        """Wait, shown as queued, until a slot is this job's. False if cancelled meanwhile."""
        t = self._t
        if not self._wanted or self._held:
            return True
        if t.cancelled:
            return False
        before, t.state = t.state, "queued"
        self._held = True
        waiting = asyncio.create_task(_act(A.acquire_job_slot, [t.tenant_id], slot_wait_opts()))
        try:
            await workflow.wait_condition(lambda: waiting.done() or t.cancelled)
        except asyncio.CancelledError:
            waiting.cancel()
            with contextlib.suppress(ActivityError, asyncio.CancelledError):
                await waiting  # the caller releases next, which must not overtake an attempt in flight
            raise
        if not waiting.done():
            waiting.cancel()
        try:
            await waiting
        except (ActivityError, asyncio.CancelledError):
            if not t.cancelled:
                raise
        t.state = before
        return not t.cancelled

    async def release(self) -> None:
        if not self._held:
            return
        self._held = False
        try:
            await _act(A.release_job_slot, [self._t.tenant_id], slot_release_opts())
        except ActivityError as exc:
            workflow.logger.warning("job slot not released: %s", describe_error(exc))


async def _with_slot(
    t: StatusTracker, job: Callable[[_JobSlot], Awaitable[R]], cancelled: Callable[..., R]
) -> R:
    """Run `job` holding a slot; `cancelled(state=...)` is the result of one cancelled while queued.

    No `finally`: eviction from the workflow cache must schedule nothing."""
    slot = _JobSlot(t)
    try:
        if await slot.take():
            result = await job(slot)
        else:
            state = t.finish(produced_any=False)
            await _emit(t, "completed", state=state)
            result = cancelled(state=state)
    except (Exception, asyncio.CancelledError):
        await slot.release()
        raise
    await slot.release()
    return result


# ====================================================================== pack ingest

@workflow.defn
class PackIngestWorkflow:
    def __init__(self) -> None:
        self._t = StatusTracker()

    @workflow.query
    def status(self) -> JobStatus:
        return self._t.status()

    @workflow.signal
    def cancel(self) -> None:
        self._t.cancelled = True

    @workflow.run
    async def run(self, inp: PackIngestInput) -> PackIngestResult:
        self._t.start("pack_ingest", inp.tenant_id, workflow.info().workflow_id, inp.correlation_id)
        return await _with_slot(self._t, lambda _: self._run(inp), PackIngestResult)

    async def _run(self, inp: PackIngestInput) -> PackIngestResult:
        t = self._t
        await _emit(t, "progress", stage="started")
        refs: dict[str, ParsedRef] = {}
        finished = 0

        async def one(doc_id: str) -> ParsedRef:
            ref = await _act(A.fetch_and_parse, [inp.tenant_id, doc_id], parse_opts())
            refs[doc_id] = ref
            await _act(A.index_document, [inp.tenant_id, doc_id], index_opts())
            return ref

        def done(doc_id: str, out: Outcome) -> None:
            nonlocal finished
            finished += 1
            if out.ok:
                t.item(doc_id, "done")
            elif not out.skipped:
                t.item(doc_id, "failed", out.error)
            t.progress(0, 95, finished, len(inp.doc_ids))

        await run_bounded(
            inp.doc_ids, one, limit=8, should_stop=lambda: t.cancelled,
            on_start=lambda d: t.item(d, "running"), on_done=done,
        )
        ordered = [refs[d] for d in inp.doc_ids if d in refs]
        state = t.finish(produced_any=bool(ordered))
        await _emit(t, "failed" if state == "failed" else "completed", state=state)
        return PackIngestResult(state=state, refs=ordered, failed=t.failed_items())


# ====================================================================== extract or generate

@workflow.defn
class ExtractOrGenerateWorkflow:
    def __init__(self) -> None:
        self._t = StatusTracker()

    @workflow.query
    def status(self) -> JobStatus:
        return self._t.status()

    @workflow.signal
    def cancel(self) -> None:
        self._t.cancelled = True

    @workflow.run
    async def run(self, inp: ExtractOrGenerateInput) -> ExtractOrGenerateResult:
        self._t.start(inp.artifact_type, inp.tenant_id, workflow.info().workflow_id, inp.correlation_id)
        return await _with_slot(self._t, lambda _: self._run(inp), ExtractOrGenerateResult)

    async def _run(self, inp: ExtractOrGenerateInput) -> ExtractOrGenerateResult:
        t = self._t
        spec, kind = inp.spec, inp.artifact_type
        await _emit(t, "progress", stage="started")
        artifact_id: str | None = None
        source = None
        audience, refusal = await _audience(t, inp)
        if refusal:
            return ExtractOrGenerateResult(state=await _refuse(t, refusal), failed=t.failed_items())
        refs = await _parse_docs(t, inp, inp.doc_ids, audience, inp.max_parallel)
        t.progress(0, 15, 1, 1)
        doc_ids = [r.doc_id for r in refs]
        try:
            if doc_ids and not t.cancelled:
                found: list[StructureItem] | None = None
                if spec.extractor:
                    found = await _act(
                        A.extract_structure, [inp.tenant_id, spec.extractor, doc_ids], io_opts()
                    )
                if found:
                    artifact = await _act(
                        A.artifact_from_structure,
                        [inp.tenant_id, inp.session_id, kind, spec, found, audience], io_opts(),
                    )
                    source = "extracted"
                else:
                    summaries = (
                        await _summarise(t, inp, refs, inp.max_parallel, 15, 70)
                        if spec.summarise else []
                    )
                    artifact = await _act(
                        A.generate_artifact,
                        [inp.tenant_id, inp.session_id, kind, spec, doc_ids, summaries, audience],
                        model_opts(),
                    )
                    source = "generated"
                if not t.cancelled:
                    artifact_id = await _store(artifact, audience, inp.user_id)
                    t.result_refs.append(artifact_id)
                    t.item(kind, "done")
        except ActivityError as exc:
            t.item(kind, "failed", describe_error(exc))
        state = t.finish(produced_any=artifact_id is not None)
        await _emit(t, "failed" if state == "failed" else "completed", state=state, source=source)
        return ExtractOrGenerateResult(
            state=state, artifact_id=artifact_id, source=source, failed=t.failed_items()
        )


# ====================================================================== translate

@workflow.defn
class TranslateWorkflow:
    def __init__(self) -> None:
        self._t = StatusTracker()

    @workflow.query
    def status(self) -> JobStatus:
        return self._t.status()

    @workflow.signal
    def cancel(self) -> None:
        self._t.cancelled = True

    @workflow.run
    async def run(self, inp: TranslateInput) -> TranslateResult:
        self._t.start(inp.artifact_type, inp.tenant_id, workflow.info().workflow_id, inp.correlation_id)
        return await _with_slot(self._t, lambda _: self._run(inp), TranslateResult)

    async def _run(self, inp: TranslateInput) -> TranslateResult:
        t = self._t
        await _emit(t, "progress", stage="started", language=inp.language)
        ids: dict[str, str] = {}

        async def one(art: Artifact) -> str:
            translated = await _act(
                A.translate_artifact, [inp.tenant_id, art, inp.language, inp.artifact_type],
                model_opts(),
            )
            if translated.artifact_id == art.artifact_id:  # already in this language
                return art.artifact_id  # storing it would write a caller-supplied id
            if inp.audience is None:  # the caller picks the input id, so it must not pick the stored one
                translated = translated.model_copy(
                    update={"artifact_id": "art_" + content_hash(inp.tenant_id, inp.user_id, translated.artifact_id)[:32]}
                )
            return await _store(translated, inp.audience, inp.user_id)

        def done(art: Artifact, out: Outcome) -> None:
            if out.ok:
                ids[art.artifact_id] = out.value
                t.item(f"translate:{art.artifact_id}", "done")
            elif not out.skipped:
                t.item(f"translate:{art.artifact_id}", "failed", out.error)
            t.progress(0, 95, len(ids) + len(t.failed_items()), len(inp.artifacts))

        await run_bounded(
            inp.artifacts, one, limit=inp.max_parallel, should_stop=lambda: t.cancelled,
            on_start=lambda a: t.item(f"translate:{a.artifact_id}", "running"), on_done=done,
        )
        out_ids = [ids[a.artifact_id] for a in inp.artifacts if a.artifact_id in ids]
        t.result_refs.extend(out_ids)
        state = t.finish(produced_any=bool(out_ids))
        await _emit(t, "failed" if state == "failed" else "completed", state=state)
        return TranslateResult(state=state, artifact_ids=out_ids, failed=t.failed_items())


# ====================================================================== map and reduce

@workflow.defn
class MapReduceWorkflow:
    def __init__(self) -> None:
        self._t = StatusTracker()
        self._retry_queue: list[str] = []
        self._inputs: dict[str, tuple[str | None, WorkItem]] = {}  # item_id -> (persona, work item)
        self._results: dict[str, dict[str, Any]] = {}  # item_id -> Artifact dict
        self._merged: dict[str | None, Artifact] = {}  # persona_id -> merged artifact
        self._summaries: list[SectionSummaryRef] = []
        self._translated: dict[str, str] = {}
        self._round = 0
        self._audience: list[str] | None = None

    @workflow.query
    def status(self) -> JobStatus:
        return self._t.status()

    @workflow.signal
    def cancel(self) -> None:
        self._t.cancelled = True

    @workflow.signal
    def retry_item(self, item_id: str) -> None:
        self._retry_queue.append(item_id)

    @workflow.run
    async def run(self, inp: MapReduceInput) -> MapReduceResult:
        self._t.start(inp.artifact_type, inp.tenant_id, workflow.info().workflow_id, inp.correlation_id)
        return await _with_slot(self._t, lambda slot: self._run(inp, slot), MapReduceResult)

    async def _run(self, inp: MapReduceInput, slot: _JobSlot) -> MapReduceResult:
        t = self._t
        await _emit(t, "progress", stage="started")
        self._audience, refusal = await _audience(t, inp)
        if refusal:
            return MapReduceResult(state=await _refuse(t, refusal), failed=t.failed_items())
        refs = await _parse_docs(t, inp, inp.doc_ids, self._audience, inp.max_parallel)
        doc_ids = [r.doc_id for r in refs]
        t.progress(0, 10, 1, 1)
        await _emit(t, "progress", stage="parsed", docs=len(doc_ids))
        if inp.spec.summarise:
            self._summaries = await _summarise(t, inp, refs, inp.max_parallel, 10, 40)
            await _emit(t, "progress", stage="summarised", sections=len(self._summaries))

        try:
            work: list[WorkItem] = await _act(
                A.resolve_items, [inp.tenant_id, inp.spec.items, inp.session_id, inp.items], io_opts()
            )
        except ActivityError as exc:
            t.item("items", "failed", describe_error(exc))
            work = []
        items: list[str] = []
        for persona_id in self._personas(inp):
            for idx, entry in enumerate(work):
                key = str(idx) if entry.id is None else entry.id
                item_id = f"{persona_id}:{key}" if persona_id else key
                self._inputs[item_id] = (persona_id, entry)
                items.append(item_id)
        await self._run_items(inp, doc_ids, items, 40, 85)

        state = await self._finalize(inp)
        deadline = workflow.now() + timedelta(seconds=inp.retry_window_s)
        while inp.retry_window_s > 0 and not t.cancelled and self._retryable():
            pending = self._take_retries()
            if pending:
                if not await slot.take():
                    state = t.finish(produced_any=bool(self._merged))
                    await _emit(t, "completed", state=state)
                    break
                await self._run_items(inp, doc_ids, pending, t.percent, t.percent)
                state = await self._finalize(inp)
                continue
            await slot.release()  # an idle job must not keep its tenant's other jobs queued
            remaining = deadline - workflow.now()
            if remaining <= timedelta(0):
                break
            try:
                await workflow.wait_condition(
                    lambda: bool(self._retry_queue) or t.cancelled, timeout=remaining
                )
            except TimeoutError:
                break
        return MapReduceResult(
            state=state,
            artifact_ids=[a.artifact_id for a in self._merged.values()],
            translated_ids=list(self._translated.values()),
            failed=t.failed_items(),
        )

    @staticmethod
    def _personas(inp: MapReduceInput) -> list[str | None]:
        return list(inp.persona_ids) or [None]

    def _retryable(self) -> list[str]:
        return [i for i in self._t.failed_items() if i in self._inputs]

    def _take_retries(self) -> list[str]:
        failed = set(self._retryable())
        queue, self._retry_queue = self._retry_queue, []
        return [i for i in dict.fromkeys(queue) if i in failed and i in self._inputs]

    async def _run_items(
        self, inp: MapReduceInput, doc_ids: list[str], items: list[str], lo: int, hi: int
    ) -> None:
        t = self._t
        finished = 0

        async def one(item_id: str) -> Any:
            persona_id, entry = self._inputs[item_id]
            return await _act(
                A.map_item,
                [inp.tenant_id, inp.session_id, inp.artifact_type, inp.spec, persona_id, entry,
                 doc_ids, self._summaries, inp.user_id, inp.roles, self._audience],
                model_opts(),
            )

        def done(item_id: str, out: Outcome) -> None:
            nonlocal finished
            finished += 1
            if out.ok:
                if out.value is None:
                    self._results.pop(item_id, None)
                    t.item(item_id, "done", "no evidence retrieved")
                else:
                    self._results[item_id] = out.value.model_dump(mode="json")
                    t.item(item_id, "done")
            elif not out.skipped:
                t.item(item_id, "failed", out.error)
            t.progress(lo, hi, finished, len(items))

        await run_bounded(
            items, one, limit=inp.max_parallel, should_stop=lambda: t.cancelled,
            on_start=lambda i: t.item(i, "running"), on_done=done,
        )

    async def _finalize(self, inp: MapReduceInput) -> str:
        """Merge and store per persona, translate, publish the outcome. Safe to run again after retries."""
        t = self._t
        for persona_id in self._personas(inp):
            label = f"merge:{persona_id}" if persona_id else "merge"
            owned = [i for i, (p, _) in self._inputs.items() if p == persona_id]
            arts = [self._results[i] for i in owned if i in self._results]
            gaps = sum(1 for i in owned if i in set(t.failed_items()))
            if not arts:
                continue
            try:
                merged = await _act(
                    A.merge_items,
                    [inp.tenant_id, inp.session_id, inp.artifact_type, inp.spec, arts, gaps, inp.user_id,
                     self._audience],
                    io_opts(),
                )
                artifact_id = await _store(merged, self._audience, inp.user_id)
            except ActivityError as exc:
                t.item(label, "failed", describe_error(exc))
                if "requester_not_in_audience" in describe_error(exc):
                    break  # they left: no further merge calls for them
                continue
            self._merged[persona_id] = merged
            t.item(label, "done")
            if artifact_id not in t.result_refs:
                t.result_refs.append(artifact_id)
        t.progress(85, 92, 1, 1)
        await _emit(t, "progress", stage="merged", artifacts=len(self._merged))
        await self._translate(inp)
        state = t.finish(produced_any=bool(self._merged))
        await _emit(
            t, "failed" if state == "failed" else "completed",
            state=state, failed=t.failed_items(), artifacts=list(t.result_refs),
        )
        return state

    async def _translate(self, inp: MapReduceInput) -> None:
        t = self._t
        if not inp.languages or not self._merged or t.cancelled:
            return
        self._round += 1
        artifacts = list(self._merged.values())
        base = workflow.info().workflow_id

        async def one(language: str) -> Any:
            return await workflow.execute_child_workflow(
                TranslateWorkflow.run,
                TranslateInput(
                    tenant_id=inp.tenant_id, session_id=inp.session_id, user_id=inp.user_id,
                    artifacts=artifacts, language=language, correlation_id=inp.correlation_id,
                    audience=self._audience,
                ),
                id=f"{base}:translate:{language}:{self._round}",
                task_queue=BULK_QUEUE,
            )

        def done(language: str, out: Outcome) -> None:
            item = f"translate:{language}"
            if not out.ok:
                if not out.skipped:
                    t.item(item, "failed", out.error)
                return
            for aid in out.value.artifact_ids:
                self._translated[f"{language}:{aid}"] = aid
            if out.value.failed:
                t.item(item, "failed", f"{len(out.value.failed)} artifact(s) not translated")
            else:
                t.item(item, "done")

        await run_bounded(inp.languages, one, limit=inp.max_parallel, on_done=done)


# ====================================================================== per item

@workflow.defn
class PerItemWorkflow:
    def __init__(self) -> None:
        self._t = StatusTracker()

    @workflow.query
    def status(self) -> JobStatus:
        return self._t.status()

    @workflow.signal
    def cancel(self) -> None:
        self._t.cancelled = True

    @workflow.run
    async def run(self, inp: PerItemInput) -> PerItemResult:
        self._t.start(inp.artifact_type, inp.tenant_id, workflow.info().workflow_id, inp.correlation_id)
        return await _with_slot(self._t, lambda _: self._run(inp), PerItemResult)

    async def _run(self, inp: PerItemInput) -> PerItemResult:
        t = self._t
        spec, kind, session_id = inp.spec, inp.artifact_type, inp.session_id
        waiting = spec.evidence == "transcript"
        await _emit(t, "progress", stage="waiting_for_corrected_transcript" if waiting else "started")
        audience, refusal = await _audience(t, inp)
        if refusal:
            return PerItemResult(state=await _refuse(t, refusal))
        try:
            work: list[WorkItem] = await _act(
                A.resolve_items, [inp.tenant_id, spec.items, session_id, inp.items], io_opts()
            )
        except ActivityError as exc:
            t.item("items", "failed", describe_error(exc))
            work = []
        keys = [str(i) if it.id is None else it.id for i, it in enumerate(work)]
        results: dict[int, dict[str, Any]] = {}
        finished = 0

        async def one(idx: int) -> dict[str, Any]:
            return await _act(
                A.process_item,
                [inp.tenant_id, session_id, kind, spec, work[idx], inp.doc_ids, inp.user_id, audience],
                waiting_opts(spec.wait_s) if spec.wait_s else model_opts(),
            )

        def done(idx: int, out: Outcome) -> None:
            nonlocal finished
            finished += 1
            if out.ok:
                results[idx] = out.value
                t.item(keys[idx], "done")
            elif not out.skipped:
                t.item(keys[idx], "failed", out.error)
            t.progress(0, 85, finished, len(work))

        await run_bounded(
            list(range(len(work))), one, limit=inp.max_parallel,
            should_stop=lambda: t.cancelled,
            on_start=lambda i: t.item(keys[i], "running"), on_done=done,
        )
        missing = [work[i].title or keys[i] for i in range(len(work)) if i not in results]
        artifact_id: str | None = None
        if results and not t.cancelled:
            try:
                artifact = await _act(
                    A.assemble_items,
                    [inp.tenant_id, session_id, kind, spec,
                     [results[i] for i in sorted(results)], missing, inp.user_id, audience],
                    io_opts(),
                )
                artifact_id = await _store(artifact, audience, inp.user_id)
                t.result_refs.append(artifact_id)
            except (ActivityError, ChildWorkflowError) as exc:
                t.item("assemble", "failed", describe_error(exc))
        state = t.finish(produced_any=artifact_id is not None)
        await _emit(t, "failed" if state == "failed" else "completed", state=state)
        return PerItemResult(state=state, artifact_id=artifact_id, missing_items=missing)


ALL_WORKFLOWS = [
    PackIngestWorkflow,
    ExtractOrGenerateWorkflow,
    MapReduceWorkflow,
    TranslateWorkflow,
    PerItemWorkflow,
]
