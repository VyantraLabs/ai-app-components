"""Retrieval suite helpers (a uniquely named module: suite directories have no __init__.py)."""
import time
from dataclasses import dataclass

import httpx

from aiplane.certify import ensure


@dataclass
class Api:
    base: str
    timeout: float = 15

    def call(self, method: str, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        h = dict(headers or {})
        if token is not None:
            h["authorization"] = f"Bearer {token}"
        return httpx.request(method, self.base + path, headers=h, timeout=self.timeout, **kw)

    def search(self, token: str | None, query: str, **body) -> httpx.Response:
        return self.call("POST", "/v1/search", token, json={"query": query, **body})

    def passages(self, token: str, query: str, **body) -> list[dict]:
        r = self.search(token, query, k=body.pop("k", 50), **body)
        ensure(r.status_code == 200, f"search answered {r.status_code}, expected 200")
        return r.json()


def texts(passages: list[dict]) -> str:
    return " ".join(f"{p['text']} {p.get('parent_text') or ''}" for p in passages)


def doc_ids(passages: list[dict]) -> set[str]:
    return {p["citation"]["doc_id"] for p in passages}


def wait_ready(api: Api, timeout_s: float) -> None:
    """Poll /readyz until 200; a deployment that never gets ready is a failure."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if api.call("GET", "/readyz").status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    raise AssertionError(f"/readyz not 200 within {timeout_s:.0f}s")
