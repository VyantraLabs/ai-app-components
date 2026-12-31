"""The release workflow (.github/workflows/release.yml) publishes on a version tag only: shape checks, since Actions cannot run here."""
import re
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


def _steps(job):
    return JOBS[job]["steps"]


def test_every_action_is_pinned_by_full_sha_with_version_comment():
    uses = re.findall(r"^\s*(?:-\s*)?uses:\s*(\S+)(.*)$", TEXT, re.MULTILINE)
    assert len(uses) >= 20
    for ref, rest in uses:
        assert re.fullmatch(r"[\w.-]+/[\w./-]+@[0-9a-f]{40}", ref), ref
        assert re.search(r"#\s*v\d+\.\d+\.\d+", rest), ref
    assert sum(1 for j in JOBS.values() for s in j["steps"] if "uses" in s) == len(uses)


def test_id_token_only_on_signing_jobs():
    with_token = {n for n, j in JOBS.items() if j.get("permissions", {}).get("id-token") == "write"}
    assert with_token == {"images", "chart", "dist"}
    assert JOBS["release"]["permissions"] == {"contents": "write"}


def test_images_and_chart_are_signed_by_digest():
    sign = [s for s in _steps("images") if "cosign sign --yes" in s.get("run", "")]
    assert len(sign) == 1 and "steps.build.outputs.digest" in sign[0]["env"]["REF"]
    assert "aiplane-${{ matrix.name }}" in sign[0]["env"]["REF"]   # the matrix covers all eight images
    chart = "\n".join(s.get("run", "") for s in _steps("chart"))
    assert re.search(r"cosign sign --yes .*charts/aiplane@\$\{digest\}", chart)
    assert "Digest: " in chart


def test_sbom_and_provenance_present():
    build = next(s for s in _steps("images") if s.get("id") == "build")
    assert build["with"]["provenance"].startswith("mode=max")
    sbom = next(s for s in _steps("images") if s.get("uses", "").startswith("anchore/sbom-action@"))
    assert sbom["with"]["format"] == "spdx-json"
    assert any("cosign attest --yes --type spdxjson --predicate" in s.get("run", "") for s in _steps("images"))
    assert any(s.get("uses", "").startswith("actions/upload-artifact@") for s in _steps("images"))
    assert "SHA256SUMS" in "\n".join(s.get("run", "") for s in _steps("release"))


def test_github_attestations_skip_in_a_private_repo():
    attest = [s for j in ("images", "dist") for s in _steps(j) if s.get("uses", "").startswith("actions/attest-build-provenance@")]
    assert len(attest) == 3   # image, image retry, dist
    first = [s for s in attest if s.get("id") == "attest"]
    assert len(first) == 2
    for s in first:
        assert s["if"] == "${{ !github.event.repository.private }}"
    assert all(JOBS[j]["permissions"]["attestations"] == "write" for j in ("images", "dist"))


def test_no_build_records_in_release_assets_or_sums():
    build = next(s for s in _steps("images") if s.get("id") == "build")
    assert build["env"]["DOCKER_BUILD_RECORD_UPLOAD"] == "false"
    downloads = [s for s in _steps("release") if s.get("uses", "").startswith("actions/download-artifact@")]
    assert {(d["with"].get("name"), d["with"].get("pattern")) for d in downloads} == {("dist", None), (None, "sbom-*")}
    for d in downloads:
        assert d["with"]["path"] == "assets"
    steps = [s for j in JOBS.values() for s in j["steps"]]
    uploads = [s for s in steps if s.get("uses", "").startswith("actions/upload-artifact@")]
    assert {u["with"]["name"] for u in uploads} == {"dist", "sbom-${{ matrix.name }}"}
    run = "\n".join(s.get("run", "") for s in _steps("release"))
    assert "dockerbuild" in run   # the guard that fails the release if one slips in
    # SHA256SUMS is hashed from, and the release created from, the same directory and glob
    assert re.search(r"cd assets && sha256sum -- \* > SHA256SUMS", run)
    assert re.search(r"gh release create .* assets/\* ", run)


def test_wheel_and_sdist_are_signed_and_attested_as_release_assets():
    dist = "\n".join(s.get("run", "") for s in _steps("dist"))
    assert 'cosign sign-blob --yes --bundle "$f.sigstore.json" "$f"' in dist
    assert "dist/*.whl dist/*.tar.gz" in dist
    assert '"$f.intoto.jsonl"' in dist
    attest = next(s for s in _steps("dist") if s.get("id") == "attest")
    assert "steps.attest.outputs.bundle-path" in yaml.dump(_steps("dist"))
    assert attest["with"]["subject-path"] == "dist/*.whl,dist/*.tar.gz"
    assert next(s for s in _steps("dist") if s.get("uses", "").startswith("actions/upload-artifact@"))["with"]["path"] == "dist/"
    run = "\n".join(s.get("run", "") for s in _steps("verify"))
    assert 'cosign verify-blob --bundle "$f.sigstore.json" --certificate-identity-regexp "$identity"' in run
    assert "release-assets/*.whl release-assets/*.tar.gz" in run
    assert "sha256sum -c SHA256SUMS" in run   # the SUMS must be checkable from the downloaded Release


def test_signing_and_provenance_steps_retry():
    for job in ("images", "chart", "dist"):
        for s in _steps(job):
            run = s.get("run", "")
            for sign in ("cosign sign --yes", "cosign sign-blob"):
                if sign in run:
                    assert "for attempt in 1 2 3" in run and "sleep 10" in run, (job, sign)
    retry = [s for s in _steps("images") if s.get("uses", "").startswith("actions/attest-build-provenance@")]
    first, second = retry
    assert first["id"] == "attest" and first["continue-on-error"] is True
    assert second["if"] == "${{ steps.attest.outcome == 'failure' }}"
    assert first["with"] == second["with"] and first["uses"] == second["uses"]


def test_verify_checks_signatures_and_sbom_for_every_tag_digest():
    run = "\n".join(s.get("run", "") for s in _steps("verify"))
    assert "cosign verify --certificate-identity-regexp" in run
    assert "cosign verify-attestation --type spdxjson" in run
    assert run.count("--certificate-oidc-issuer") >= 3 and "token.actions.githubusercontent.com" in run
    assert "release\\.yml@refs/tags/" in run and "charts/aiplane:" in run
    assert "id-token" not in JOBS["verify"]["permissions"]


def test_verify_loops_over_all_eight_images_and_the_chart():
    run = "\n".join(s.get("run", "") for s in _steps("verify"))
    loops = re.findall(r"for name in ([\w -]+); do", run)
    assert len(loops) >= 2   # tag/platform check and signature/SBOM check
    for loop in loops:
        assert set(loop.split()) == IMAGES and len(loop.split()) == 8
    assert "charts/aiplane:${version}" in run
