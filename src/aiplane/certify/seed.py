"""Seed the contract through the supported path: a pack_ingest job per tenant on the job API.

The host's document_source must serve the contract's documents (docs/HOST-INTEGRATION.md). Without a jobs URL there is no
supported path and the result is 'not certified'.
"""
from __future__ import annotations

import time
from collections.abc import Callable

import httpx

from . import NotCertifiable
from .config import CertifyConfig

FINAL = ("completed", "completed_with_gaps", "failed", "cancelled")


def run_seed(cfg: CertifyConfig, transport: httpx.BaseTransport | None = None, sleep: Callable[[float], None] = time.sleep,
             timeout_s: float = 600) -> list[str]:
    jobs = cfg.urls.get("jobs")
    if not jobs:
        raise NotCertifiable("no seed path: no jobs URL configured (index the contract documents through your host)")
    lines = []
    for tenant, token in (("a", cfg.tokens.authorised), ("b", cfg.tokens.other_tenant)):
        ids = sorted({d.doc_id for d in cfg.documents if d.tenant == tenant})
        if not ids:
            continue
        if not token:
            raise NotCertifiable(f"no seed path for tenant {tenant}: its token is not configured")
        with httpx.Client(base_url=jobs, headers={"authorization": f"Bearer {token}"}, transport=transport, timeout=30) as http:
            job = http.post("/v1/jobs", json={"type": "pack_ingest", "idempotency_key": f"certify-seed-{tenant}-{time.time_ns()}",
                                              "inputs": {"doc_ids": ids}})
            job.raise_for_status()
            job_id = job.json()["job_id"]
            for _ in range(int(timeout_s / 2)):
                status = http.get(f"/v1/jobs/{job_id}").json()
                if status["state"] in FINAL:
                    break
                sleep(2)
            else:
                raise RuntimeError(f"seed job for tenant {tenant} still running after {timeout_s}s")
        if status["state"] != "completed" or any(i["state"] != "done" for i in status["items"]):
            raise RuntimeError(f"seed job for tenant {tenant} ended {status['state']}")
        lines.append(f"tenant {tenant}: indexed {', '.join(ids)}")
    return lines
