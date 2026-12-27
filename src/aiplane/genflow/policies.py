"""Queues and retry and timeout defaults. One place to tune them.

Why: interactive work must not queue behind bulk work or ingestion, so each class has its own task queue and its own worker pool.
"""
from __future__ import annotations

import hashlib
from datetime import timedelta
from typing import Any

from temporalio.common import Priority, RetryPolicy
from temporalio.workflow import ActivityCancellationType

INTERACTIVE_QUEUE = "aiplane-interactive"
BULK_QUEUE = "aiplane-bulk"
INGEST_QUEUE = "aiplane-ingest"
PARSE_QUEUE = "aiplane-parse"  # parsing only, so its memory-hungry pods scale alone; no recipe may pick it
ALL_QUEUES = (INTERACTIVE_QUEUE, BULK_QUEUE, INGEST_QUEUE, PARSE_QUEUE)

# the queue names a recipe may ask for
QUEUES = {"interactive": INTERACTIVE_QUEUE, "bulk": BULK_QUEUE, "ingest": INGEST_QUEUE}

NON_RETRYABLE_ERROR_TYPES = [
    "NonRetryable",
    "SchemaValidationFailed",
    "ContextOverflow",
    "UnknownConfiguration",
    "TenantMismatch",
    "ParseLimitExceeded",  # the same file breaks the same limit again
    "StagingKeyRefused",  # a staged object key outside its source: asking again reads the same row
]

MODEL_MAX_ATTEMPTS = 6
BACKOFF = 2.0
HEARTBEAT_INTERVAL_S = 5.0
# A killed worker is noticed after this long, instead of at the start-to-close timeout (a five-minute limit).
MODEL_HEARTBEAT_TIMEOUT = timedelta(seconds=15)
# Parse and index heartbeat from their first line (the host fetch included), so a lost worker is noticed in this long.
LONG_HEARTBEAT_TIMEOUT = timedelta(seconds=20)


def event_job_id(workflow_id: str) -> str:
    """Subject-safe id for a workflow id (which may contain ':'). Clients subscribe with this."""
    return "j" + hashlib.sha256(workflow_id.encode("utf-8")).hexdigest()[:32]


def tenant_priority(tenant_id: str, queue: str) -> Priority:
    """One fairness key per tenant, so one tenant's backlog cannot starve the others (the server must
    have fairness enabled; the id is hashed because keys are stored and at most 64 bytes). Work of an
    interactive job goes first (lower number), also on the queues it shares, such as parsing."""
    return Priority(
        priority_key=2 if queue == INTERACTIVE_QUEUE else 3,
        fairness_key=hashlib.sha256(tenant_id.encode("utf-8")).hexdigest()[:32],
    )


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
        "heartbeat_timeout": MODEL_HEARTBEAT_TIMEOUT,
        "retry_policy": _retry(MODEL_MAX_ATTEMPTS),
    }


def io_opts() -> dict[str, Any]:
    """Activity options for fetch, parse, store."""
    return {
        "start_to_close_timeout": timedelta(minutes=5),
        "retry_policy": _retry(5),
    }


def parse_opts() -> dict[str, Any]:
    """Parsing runs on its own queue and may wait there, or for a parse slot, behind many documents;
    heartbeats notice a lost worker sooner than the long timeout would. No schedule timeout: it would
    fail one tenant's documents for good because of another's backlog."""
    return {
        "task_queue": PARSE_QUEUE,
        "start_to_close_timeout": timedelta(minutes=60),
        "heartbeat_timeout": LONG_HEARTBEAT_TIMEOUT,
        "retry_policy": _retry(5),
    }


def index_opts() -> dict[str, Any]:
    """Indexing is long: bound it by heartbeats, not by a tight timeout."""
    return {
        "start_to_close_timeout": timedelta(minutes=45),
        "heartbeat_timeout": LONG_HEARTBEAT_TIMEOUT,
        "retry_policy": _retry(4, initial_s=5.0, max_interval_s=120.0),
    }


def _sync_retry(max_attempts: int) -> RetryPolicy:
    """A refused sync (no user token, access denied) is not retried: asking again cannot change the
    answer and must never fall back to another identity."""
    return RetryPolicy(
        initial_interval=timedelta(seconds=10),
        backoff_coefficient=BACKOFF,
        maximum_interval=timedelta(minutes=5),
        maximum_attempts=max_attempts,
        non_retryable_error_types=[*NON_RETRYABLE_ERROR_TYPES, "SyncRefused"],
    )


def source_sync_opts() -> dict[str, Any]:
    """The whole sync in one activity (runs started before the per-item workflow). Long, heartbeating."""
    return {
        "start_to_close_timeout": timedelta(minutes=45),
        "heartbeat_timeout": timedelta(seconds=60),
        "retry_policy": _sync_retry(3),
    }


def plan_sync_opts() -> dict[str, Any]:
    return {
        "start_to_close_timeout": timedelta(minutes=15),
        "heartbeat_timeout": timedelta(seconds=60),
        "retry_policy": _sync_retry(3),
    }


def stage_sync_opts() -> dict[str, Any]:
    """Fetching one item and reading its access list."""
    return {
        "start_to_close_timeout": timedelta(minutes=10),
        "heartbeat_timeout": timedelta(seconds=60),
        "retry_policy": _sync_retry(5),
    }


def notify_opts() -> dict[str, Any]:
    return {
        "start_to_close_timeout": timedelta(seconds=30),
        "retry_policy": _retry(4, initial_s=1.0, max_interval_s=10.0),
    }


def slot_wait_opts() -> dict[str, Any]:
    """Queueing for a tenant slot: retried without limit (the activity sets the delay), so that a
    backlog never fails a job."""
    return {
        "start_to_close_timeout": timedelta(seconds=30),
        "retry_policy": _retry(0),
        # an attempt in flight may still write its row; the release has to come after it
        "cancellation_type": ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
    }


def slot_release_opts() -> dict[str, Any]:
    """Giving a slot back. Idempotent, and retried until it works."""
    return {
        "start_to_close_timeout": timedelta(seconds=30),
        "retry_policy": _retry(0),
    }


def waiting_opts(wait_deadline_s: int) -> dict[str, Any]:
    """Wait for evidence that is not ready yet by retrying with backoff until the deadline."""
    return {
        "start_to_close_timeout": timedelta(minutes=5),
        "schedule_to_close_timeout": timedelta(seconds=wait_deadline_s),
        "heartbeat_timeout": MODEL_HEARTBEAT_TIMEOUT,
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
