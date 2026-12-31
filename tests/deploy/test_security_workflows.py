"""Scorecard, CodeQL, Dependabot and coverage wiring: shape checks, since Actions cannot run here."""
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
GH = ROOT / ".github"
PRIVATE_GUARD = "${{ !github.event.repository.private }}"


def load(name):
    return yaml.safe_load((GH / name).read_text())


def uses(doc):
    return [s["uses"] for j in doc["jobs"].values() for s in j["steps"] if "uses" in s]


def test_scorecard_guarded_and_permissioned():
    wf = load("workflows/scorecard.yml")
    job = wf["jobs"]["analysis"]
    assert job["if"] == PRIVATE_GUARD
    assert wf["permissions"] == "read-all"
    assert job["permissions"] == {"security-events": "write", "id-token": "write"}
    steps = {s["uses"].split("@")[0]: s for s in job["steps"]}
    assert steps["actions/checkout"]["with"]["persist-credentials"] is False
    assert steps["ossf/scorecard-action"]["with"]["publish_results"] is True
    assert "github/codeql-action/upload-sarif" in steps
    assert {"schedule", "push", "workflow_dispatch"} <= set(wf[True])  # YAML 1.1 reads `on` as True


def test_codeql_guarded_python_no_build():
    wf = load("workflows/codeql.yml")
    job = wf["jobs"]["analyze"]
    assert job["if"] == PRIVATE_GUARD
    assert job["permissions"] == {"security-events": "write", "contents": "read", "actions": "read"}
    init = next(s for s in job["steps"] if s["uses"].startswith("github/codeql-action/init@"))
    assert init["with"] == {"languages": "python", "build-mode": "none"}
    assert {"push", "pull_request", "schedule"} <= set(wf[True])


def test_dependabot_one_grouped_pr_per_ecosystem():
    d = load("dependabot.yml")["updates"]
    assert sorted(u["package-ecosystem"] for u in d) == ["docker", "github-actions", "pip"]
    [docker] = [u for u in d if u["package-ecosystem"] == "docker"]
    assert set(docker["directories"]) == {"/deploy/docker", "/deploy/stubhost"}
    for u in d:
        assert u["schedule"]["interval"] == "weekly"
        assert u["commit-message"]["prefix"] == "deps"
        assert u["open-pull-requests-limit"] == 1
        [group] = u["groups"].values()
        assert group["patterns"] == ["*"] and "update-types" not in group


def test_new_uses_are_sha_pinned():
    ci = load("workflows/ci.yml")
    new_in_ci = [u for u in uses(ci) if u.split("@")[0] in {"actions/upload-artifact", "actions/download-artifact"}]
    assert new_in_ci
    for u in uses(load("workflows/scorecard.yml")) + uses(load("workflows/codeql.yml")) + new_in_ci:
        assert re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", u), u


def test_ci_coverage_reported_not_enforced():
    text = (GH / "workflows/ci.yml").read_text()
    assert "--cov=aiplane --cov-report=xml --cov-report=term" in text
    assert "GITHUB_STEP_SUMMARY" in text
    assert "fail-under" not in text and "fail_under" not in text and "--cov-fail" not in text
    ci = load("workflows/ci.yml")
    assert ci["permissions"] == {"contents": "read"}
    badge = ci["jobs"]["coverage-badge"]
    assert badge["permissions"] == {"contents": "write"}
    assert "refs/heads/main" in badge["if"] and "push" in badge["if"]
    assert {n for n, j in ci["jobs"].items() if j.get("permissions", {}).get("contents") == "write"} == {"coverage-badge"}
