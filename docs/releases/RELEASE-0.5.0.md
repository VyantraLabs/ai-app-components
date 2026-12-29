# Release 0.5.0

Public-readiness release on v0.4.1. No behaviour change except the additive `X-Aiplane-Degraded` header on `POST /v1/search`.

- Apache-2.0 `LICENSE`, `NOTICE`, `SECURITY.md`, `CHANGELOG.md`; `pyproject.toml` metadata.
- Package version derived from the git tag (hatch-vcs); `aiplane --version` and `/healthz` report it.
- Release workflow on `v*.*.*` tags: eight images to ghcr.io (amd64 and arm64; `worker-parse` amd64 only), Helm chart as an OCI artifact, wheel and sdist on the GitHub Release. No PyPI. First run is this tag.
- `docs/INTEGRATE.md`, root `AGENTS.md`, README quickstart and status; examples under `examples/integrate`, followed verbatim in a clean clone and virtualenv (pre-tag install forms only).
- Degraded flag carried over the HTTP retriever.
- Pre-public audit: gitleaks over all history, no secrets found; findings in the release report.

Not verified: the release workflow itself until it runs; `@v0.5.0`, `oci://`, `helm install` forms; real models, identity providers, Microsoft 365, Google, any cloud; parsing certification (Landlock); benchmarks.
Known audit leftovers (not fixed): `/private/tmp/...` default lock paths in bench/certify scripts and BACKLOG lines; first name in `tests/services/test_svc_approve.py`; six dated `bench/results` files tracked; the committer email is in git history.
