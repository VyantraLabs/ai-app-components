"""Report: verdict, markdown and JSON, dated file names. Tokens never reach it (it takes config.secrets-free fields)."""
from __future__ import annotations

import json
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

from .config import CertifyConfig

CATEGORIES = ("functional", "isolation", "resilience", "upgrade", "individual")


def verdict(checks: list[dict[str, Any]]) -> str:
    """'certified' needs at least one check and every one passed; a failure outranks not certified."""
    outcomes = {c["outcome"] for c in checks}
    if "failed" in outcomes:
        return "failed"
    return "certified" if checks and outcomes == {"passed"} else "not certified"


def build_report(cfg: CertifyConfig, checks: list[dict[str, Any]], started: datetime | None = None) -> dict[str, Any]:
    now = datetime.now(UTC)
    counts = {k: sum(c["outcome"] == k for c in checks) for k in ("passed", "failed", "not_certified")}
    return {
        "component": cfg.component, "aiplane_version": version("aiplane"), "deployed_version": cfg.deployed_version or "not stated",
        "shape": cfg.shape or "not stated", "url": cfg.urls.get(cfg.component, ""),
        "started": (started or now).isoformat(timespec="seconds"), "finished": now.isoformat(timespec="seconds"),
        "verdict": verdict(checks), "counts": counts, "checks": checks,
        "not_certified": [{"id": c["id"], "reason": c["reason"]} for c in checks if c["outcome"] == "not_certified"],
    }


def to_markdown(rep: dict[str, Any]) -> str:
    out = [f"# Certification report: {rep['component']}", "",
           f"- Verdict: **{rep['verdict']}**",
           f"- Dated: {rep['finished']}", f"- aiplane version (suite): {rep['aiplane_version']}",
           f"- Deployed version: {rep['deployed_version']}", f"- Shape: {rep['shape']}", f"- URL: {rep['url']}",
           f"- passed {rep['counts']['passed']}, failed {rep['counts']['failed']}, not certified {rep['counts']['not_certified']}", ""]
    for cat in [c for c in CATEGORIES if any(k["category"] == c for k in rep["checks"])] + sorted(
            {k["category"] for k in rep["checks"]} - set(CATEGORIES)):
        out += [f"## {cat}", "", "| check | outcome | reason |", "| --- | --- | --- |"]
        out += [f"| {k['id'].split('::', 1)[-1]} | {k['outcome'].replace('_', ' ')} | {k['reason'].replace('|', '/')} |"
                for k in rep["checks"] if k["category"] == cat]
        out.append("")
    if rep["not_certified"]:
        out += ["## Not certified (never counted as passed)", ""] + [f"- {n['id'].split('::', 1)[-1]}: {n['reason']}" for n in rep["not_certified"]]
    return "\n".join(out) + "\n"


def write_report(rep: dict[str, Any], out_dir: Path) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{rep['component']}-{datetime.fromisoformat(rep['finished']).strftime('%Y%m%dT%H%M%SZ')}"
    md, js = out_dir / f"{stem}.md", out_dir / f"{stem}.json"
    md.write_text(to_markdown(rep))
    js.write_text(json.dumps(rep, indent=2) + "\n")
    return md, js
