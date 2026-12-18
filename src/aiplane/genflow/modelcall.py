"""The one way genflow calls a model: cache check, budgeted prompt, guarded send, schema check, one repair.

Why: idempotency and error mapping must be identical for every artifact type. The cache key
hashes the exact prompt text that would be sent, so any change in inputs, persona, prompt
version or model produces a new key, and an unchanged input never reaches the model twice.
"""
from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import jsonschema
from temporalio.exceptions import ApplicationError

from ..core.models import ArtifactType, Citation, LLMResponse, Persona, content_hash
from ..core.ports import NonRetryable, RateLimited
from ..ctxbuild import (
    ContextBuilder,
    ContextOverflow,
    Slot,
    extract_citation_ids,
    verify_citations,
)
from ..ctxbuild.builder import BuiltPrompt
from ..limiter import guarded_chat
from .deps import GenflowDeps

ExtraValidator = Callable[[dict[str, Any]], str | None]


@dataclass
class CallResult:
    key: str
    parsed: dict[str, Any]
    cached: bool
    model: str
    kept_evidence: list[int] | None  # indices of evidence passages the model actually saw
    dropped: dict[str, int]


def schema_errors(schema: dict[str, Any], data: Any) -> str | None:
    validator = jsonschema.Draft202012Validator(schema)
    errors = sorted(validator.iter_errors(data), key=lambda e: list(e.absolute_path))
    if not errors:
        return None
    return "; ".join(
        f"{'/'.join(str(p) for p in e.absolute_path) or '<root>'}: {e.message}" for e in errors[:5]
    )


def _parsed_of(response: LLMResponse) -> tuple[dict[str, Any] | None, str | None]:
    if response.parsed is not None:
        return response.parsed, None
    try:
        data = json.loads(response.text)
    except json.JSONDecodeError as exc:
        return None, f"reply is not valid JSON: {exc}"
    if not isinstance(data, dict):
        return None, "reply is JSON but not an object"
    return data, None


async def _send(
    deps: GenflowDeps,
    *,
    tenant_id: str,
    session_id: str | None,
    atype: ArtifactType,
    spec: Any,
    built: BuiltPrompt,
) -> LLMResponse:
    try:
        return await guarded_chat(
            deps.llm,
            deps.limiter,
            tenant_id=tenant_id,
            model=spec,
            built=built,
            feature=atype.name,
            session_id=session_id,
            response_schema=atype.output_schema or None,
        )
    except RateLimited as exc:
        delay = timedelta(seconds=exc.retry_after) if exc.retry_after else None
        raise ApplicationError(
            "model gateway rate limited", type="RateLimited", next_retry_delay=delay
        ) from exc
    except NonRetryable as exc:
        raise ApplicationError(str(exc), type="NonRetryable", non_retryable=True) from exc


def _check(
    atype: ArtifactType, response: LLMResponse, extra: ExtraValidator | None
) -> tuple[dict[str, Any] | None, str | None]:
    data, err = _parsed_of(response)
    if data is None:
        return None, err
    err = schema_errors(atype.output_schema, data) if atype.output_schema else None
    if err is None and extra is not None:
        err = extra(data)
    return (data, None) if err is None else (None, err)


async def structured_call(
    deps: GenflowDeps,
    *,
    tenant_id: str,
    session_id: str | None,
    atype: ArtifactType,
    persona: Persona | None,
    language: str,
    system: str,
    task: str,
    slots: list[Slot],
    extra_validator: ExtraValidator | None = None,
) -> CallResult:
    tier = persona.model_tier if persona is not None else atype.model_tier
    spec = deps.config.model_for(tier)
    builder = ContextBuilder(spec)
    try:
        built = builder.build(system, task, slots)
    except ContextOverflow as exc:
        raise ApplicationError(str(exc), type="ContextOverflow", non_retryable=True) from exc
    input_hash = content_hash([m.content for m in built.messages])
    key = content_hash(
        tenant_id,
        atype.name,
        atype.prompt_version,
        spec.name,
        persona.persona_id if persona is not None else None,
        language,
        input_hash,
    )
    kept = built.kept_items.get("evidence")
    hit = await deps.cache.get(key)
    if hit is not None and "parsed" in hit:
        return CallResult(key, hit["parsed"], True, hit.get("model", spec.name), kept, built.dropped)

    response = await _send(
        deps, tenant_id=tenant_id, session_id=session_id, atype=atype, spec=spec, built=built
    )
    data, err = _check(atype, response, extra_validator)
    if data is None:
        repair_slots = [
            *slots,
            Slot("previous_reply", 0, response.text, trim="truncate_tail", max_tokens=1500,
                 header="Your previous reply was rejected. Previous reply:"),
            Slot("validation_error", 0, err or "invalid", trim="truncate_tail", max_tokens=500,
                 header="Validation error (return corrected JSON only):"),
        ]
        try:
            repair_built = builder.build(system, task, repair_slots)
        except ContextOverflow as exc:
            raise ApplicationError(str(exc), type="ContextOverflow", non_retryable=True) from exc
        response = await _send(
            deps, tenant_id=tenant_id, session_id=session_id, atype=atype, spec=spec,
            built=repair_built,
        )
        data, err = _check(atype, response, extra_validator)
        if data is None:
            raise ApplicationError(
                f"output failed schema validation after one repair attempt: {err}",
                type="SchemaValidationFailed",
                non_retryable=True,
            )
    await deps.cache.put(
        key, {"tenant_id": tenant_id, "parsed": data, "model": spec.name, "type": atype.name}
    )
    return CallResult(key, data, False, spec.name, kept, built.dropped)


# ---------------------------------------------------------------- citations

def resolve_item(
    item: dict[str, Any],
    id_map: dict[str, Citation],
    kept: list[int] | None,
    text_fields: tuple[str, ...] = ("title", "body"),
) -> tuple[dict[str, Any], int]:
    """Return the item with only valid citations, and the number of invalid ids dropped."""
    ids = list(item.get("citation_ids", []))
    for field in text_fields:
        value = item.get(field)
        if isinstance(value, str):
            ids.extend(extract_citation_ids(value))
    ids = list(dict.fromkeys(ids))
    valid, invalid = verify_citations(ids, id_map, kept)
    valid_ids = [i for i in ids if i not in invalid]
    out = dict(item)
    out["citation_ids"] = valid_ids
    out["citations"] = [c.model_dump(mode="json") for c in valid]
    return out, len(invalid)


def union_citations(items: list[dict[str, Any]]) -> list[Citation]:
    seen: dict[str, Citation] = {}
    for it in items:
        for raw in it.get("citations", []):
            c = Citation.model_validate(raw)
            seen.setdefault(c.model_dump_json(), c)
    return list(seen.values())
