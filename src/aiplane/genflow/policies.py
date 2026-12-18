"""Queues, retry and timeout defaults, and job-type routing. One place to tune them.

Why: interactive work (agenda) must not queue behind bulk work (insights, translation)
or ingestion, so each class has its own task queue and its own worker pool.
"""
from __future__ import annotations

import hashlib
from datetime import timedelta
from typing import Any

from temporalio.common import RetryPolicy

INTERACTIVE_QUEUE = "aiplane-interactive"
BULK_QUEUE = "aiplane-bulk"
INGEST_QUEUE = "aiplane-ingest"
ALL_QUEUES = (INTERACTIVE_QUEUE, BULK_QUEUE, INGEST_QUEUE)

# job type -> (workflow class name, task queue)
JOB_ROUTES: dict[str, tuple[str, str]] = {
    "pack_ingest": ("PackIngestWorkflow", INGEST_QUEUE),
    "agenda": ("AgendaWorkflow", INTERACTIVE_QUEUE),
    "insights": ("InsightsWorkflow", BULK_QUEUE),
    "translation": ("TranslateWorkflow", BULK_QUEUE),
    "minutes": ("MinutesWorkflow", BULK_QUEUE),
}

NON_RETRYABLE_ERROR_TYPES = [
    "NonRetryable",
    "SchemaValidationFailed",
    "ContextOverflow",
    "UnknownConfiguration",
    "TenantMismatch",
]

MODEL_MAX_ATTEMPTS = 6
BACKOFF = 2.0
HEARTBEAT_INTERVAL_S = 5.0


def queue_for(job_type: str) -> str:
    try:
        return JOB_ROUTES[job_type][1]
    except KeyError:
        raise KeyError(f"unknown job type {job_type!r}; known: {sorted(JOB_ROUTES)}") from None


def event_job_id(workflow_id: str) -> str:
    """Subject-safe id for a workflow id (which may contain ':'). Clients subscribe with this."""
    return "j" + hashlib.sha256(workflow_id.encode("utf-8")).hexdigest()[:32]


def _retry(max_attempts: int, initial_s: float = 2.0, max_interval_s: float = 60.0) -> RetryPolicy:
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial_s),
        backoff_coefficient=BACKOFF,
        maximum_interval=timedelta(seconds=max_interval_s),
        maximum_attempts=max_attempts,
        non_retryable_error_types=NON_RETRYABLE_ERROR_TYPES,
    )


def model_opts() -> dict[str, Any]:
    """Activity options for model-calling activities."""
    return {
        "start_to_close_timeout": timedelta(minutes=5),
        "retry_policy": _retry(MODEL_MAX_ATTEMPTS),
    }


def io_opts() -> dict[str, Any]:
    """Activity options for fetch, parse, store."""
    return {
        "start_to_close_timeout": timedelta(minutes=5),
        "retry_policy": _retry(5),
    }


def index_opts() -> dict[str, Any]:
    """Indexing is long: bound it by heartbeats, not by a tight timeout."""
    return {
        "start_to_close_timeout": timedelta(minutes=45),
        "heartbeat_timeout": timedelta(seconds=60),
        "retry_policy": _retry(4, initial_s=5.0, max_interval_s=120.0),
    }


def source_sync_opts() -> dict[str, Any]:
    """A sync is long and heartbeats. A refused sync (no user token, access denied) is not retried:
    asking again cannot change the answer and must never fall back to another identity."""
    return {
        "start_to_close_timeout": timedelta(minutes=45),
        "heartbeat_timeout": timedelta(seconds=60),
        "retry_policy": RetryPolicy(
            initial_interval=timedelta(seconds=10),
            backoff_coefficient=BACKOFF,
            maximum_interval=timedelta(minutes=5),
            maximum_attempts=3,
            non_retryable_error_types=[*NON_RETRYABLE_ERROR_TYPES, "SyncRefused"],
        ),
    }


def notify_opts() -> dict[str, Any]:
    return {
        "start_to_close_timeout": timedelta(seconds=30),
        "retry_policy": _retry(4, initial_s=1.0, max_interval_s=10.0),
    }


def minutes_opts(wait_deadline_s: int) -> dict[str, Any]:
    """Minutes wait for the corrected transcript by retrying with backoff until the deadline."""
    return {
        "start_to_close_timeout": timedelta(minutes=5),
        "schedule_to_close_timeout": timedelta(seconds=wait_deadline_s),
        "retry_policy": RetryPolicy(
            initial_interval=timedelta(seconds=15),
            backoff_coefficient=BACKOFF,
            maximum_interval=timedelta(minutes=5),
            maximum_attempts=0,  # bounded by schedule_to_close_timeout
            non_retryable_error_types=NON_RETRYABLE_ERROR_TYPES,
        ),
    }


def sandbox_runner():
    """Workflow sandbox runner that lets aiplane and pydantic through un-reloaded.

    aiplane modules used by workflows (models, orchestration helpers) are deterministic, and
    reloading them per workflow run is slow. Used by the worker and by sandbox tests.
    """
    from temporalio.worker.workflow_sandbox import (
        SandboxedWorkflowRunner,
        SandboxRestrictions,
    )

    return SandboxedWorkflowRunner(
        restrictions=SandboxRestrictions.default.with_passthrough_modules(
            "aiplane", "pydantic", "pydantic_core", "jsonschema", "httpx"
        )
    )
