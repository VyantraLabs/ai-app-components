"""The release workflow (.github/workflows/release.yml) publishes on a version tag only: shape checks, since Actions cannot run here."""
from pathlib import Path

import yaml

TEXT = (Path(__file__).resolve().parents[2] / ".github/workflows/release.yml").read_text()
WF = yaml.safe_load(TEXT)
JOBS = WF["jobs"]
IMAGES = {"retrieval-api", "job-api", "chat-api", "worker", "worker-parse", "bridge", "migrate", "stubhost"}


def test_triggers_on_version_tags_only():
    on = WF[True] if True in WF else WF["on"]   # YAML 1.1 reads `on` as True
    assert on == {"push": {"tags": ["v*.*.*"]}}


def test_eight_images_with_platforms():
    entries = {e["name"]: e for e in JOBS["images"]["strategy"]["matrix"]["include"]}
    assert set(entries) == IMAGES
    assert JOBS["images"]["strategy"]["fail-fast"] is False
    for name, e in entries.items():
        assert "linux/amd64" in e["platforms"]
        # worker-parse is amd64 only on purpose (see the workflow comment)
        assert ("linux/arm64" in e["platforms"]) == (name != "worker-parse")


def test_packages_write_only_on_publishing_jobs():
    assert WF["permissions"] == {}
    perms = {name: job.get("permissions", {}) for name, job in JOBS.items()}
    assert {n for n, p in perms.items() if p.get("packages") == "write"} == {"images", "chart"}
    assert perms["verify"].get("packages") == "read"


def test_no_pypi_and_no_secret_but_github_token():
    low = yaml.dump(WF).lower()   # parsed, so the comments that say "no PyPI" do not count
    assert "pypi" not in low and "twine" not in low
    assert set(__import__("re").findall(r"secrets\.(\w+)", TEXT)) == {"GITHUB_TOKEN"}


def test_chart_and_verify_steps():
    assert "helm push" in TEXT and "--app-version" in TEXT and "helm pull" in TEXT
    assert "imagetools inspect" in TEXT
    assert set(JOBS["verify"]["needs"]) == {"images", "chart", "release"}
