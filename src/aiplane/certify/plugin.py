"""pytest plugin: records one outcome per check with its category and writes them as JSON.

Mapping: any failure (setup, call, teardown, xfail) is "failed"; a skip or NotCertifiable is "not_certified" with the
reason; only a passing call is "passed". Tokens from the config are replaced in every reason.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from . import NotCertifiable
from .config import option_secrets

RANK = {"passed": 0, "not_certified": 1, "failed": 2}


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--certify-config", default=None, help="resolved certification config (JSON)")
    parser.addoption("--certify-results", default=None, help="where to write the per-check outcomes (JSON)")


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "certify(category): functional, isolation, resilience, upgrade or individual")
    config._certify = {"checks": {}, "secrets": []}  # type: ignore[attr-defined]
    path = config.getoption("--certify-config")
    if path:
        loaded = json.loads(Path(path).read_text())
        speech = loaded.get("speech", {})
        config._certify["secrets"] = [t for t in [*loaded.get("tokens", {}).values(), *option_secrets(loaded.get("options", {})), speech.get("no_channel_token"), speech.get("pg_url")] if t]  # type: ignore[attr-defined]


@pytest.hookimpl(trylast=True)   # after -k and -m have deselected: only what will run is a check
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    for item in items:
        marker = item.get_closest_marker("certify")
        config._certify["checks"][item.nodeid] = {  # type: ignore[attr-defined]
            "id": item.nodeid, "category": marker.args[0] if marker else "uncategorised",
            "outcome": None, "reason": "", "seconds": 0.0,
        }


@pytest.hookimpl(wrapper=True)
def pytest_runtest_setup(item: pytest.Item):
    try:
        return (yield)
    except NotCertifiable as exc:
        pytest.skip(str(exc))


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item: pytest.Item):
    try:
        return (yield)
    except NotCertifiable as exc:
        pytest.skip(str(exc))


def _reason(report: pytest.TestReport, secrets: list[str]) -> str:
    if report.skipped:
        text = report.longrepr[2] if isinstance(report.longrepr, tuple) else str(report.longrepr)
        text = text.removeprefix("Skipped: ")
    else:
        text = report.longrepr.reprcrash.message if hasattr(report.longrepr, "reprcrash") else str(report.longrepr)
        text = text.removeprefix("AssertionError: ").removeprefix("aiplane.certify.NotCertifiable: ")
    for secret in secrets:
        text = text.replace(secret, "<redacted>")
    return text.splitlines()[0][:300] if text else "no reason given"


def _outcome(report: pytest.TestReport) -> str | None:
    if hasattr(report, "wasxfail") or report.failed:
        return "failed"
    if report.skipped:
        return "not_certified"
    return "passed" if report.when == "call" else None


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo):
    outcome = yield
    report: pytest.TestReport = outcome.get_result()
    new = _outcome(report)
    if new is None:
        return
    check: dict[str, Any] = item.config._certify["checks"][item.nodeid]  # type: ignore[attr-defined]
    check["seconds"] += report.duration
    if check["outcome"] is None or RANK[new] > RANK[check["outcome"]]:
        check["outcome"] = new
        notes = [v for k, v in report.user_properties if k == "note"]
        check["reason"] = (notes[0] if notes else "") if new == "passed" else (
            "xfail is not allowed in certification" if hasattr(report, "wasxfail")
            else _reason(report, item.config._certify["secrets"]))  # type: ignore[attr-defined]


def pytest_sessionfinish(session: pytest.Session) -> None:
    path = session.config.getoption("--certify-results")
    if path:
        checks = [dict(c, outcome=c["outcome"] or "failed",
                       reason=c["reason"] if c["outcome"] else "did not complete", seconds=round(c["seconds"], 3))
                  for c in session.config._certify["checks"].values()]  # type: ignore[attr-defined]
        Path(path).write_text(json.dumps(checks))
