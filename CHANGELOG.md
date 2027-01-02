# Changelog

All notable changes are listed here, newest first. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [Semantic Versioning](https://semver.org/). The full runbook of each release, including what was not verified, is in `docs/releases/RELEASE-*.md`.

## [Unreleased]

## [0.5.8] - 2027-01-02

- Security: the image build lock now installs uv 0.13.12 (was 0.11.32; Dependabot alert #6, critical, fixed in 0.13.4).

## [0.5.7] - 2027-01-02

- Security: CI lock files now pin soupsieve 4.1.6 (three Dependabot alerts; pulled in by beautifulsoup4 via docling, so the worker-parse image) and pillow 13.1.0 (one alert; pulled in by python-pptx and the docling stack). `ci.txt` is compiled for Python 3.11.5 or newer.
- Certification: on version tags `certify.yml` runs every suite that can run on a GitHub runner (retrieval, sources, real-time in JetStream mode, jobs, agents, connectors, speech, observability, upgrade checks), one matrix entry per runner. `workflow_dispatch` input `suites` is now a list (`all`, or `retrieval,realtime`). What cannot run there: `docs/dev/CERTIFY-ON-RUNNERS.md`.
- Supply chain: uv, python-docx, python-pptx and the build backend (hatchling, hatch-vcs) install from hash-locked files; the redis and valkey images in the CI matrix are digest-pinned. The Docker build context now includes the lock files.
- Docs: why Scorecard Branch-Protection reads -1 (`docs/dev/openssf-badge-submission.md`).
- **Rename:** the meetings pack's two demo roles and the sample titles were renamed; see the pack config. Test groups, users and fixtures follow. Tests assert the same things.

## [0.5.6] - 2026-12-31

- **Breaking check:** `RealtimeTokenIssuer` raises `ValueError` at construction for an HS256 secret shorter than 32 bytes (UTF-8), and the connector OAuth JWT-bearer assertion refuses an RSA private key shorter than 2048 bits (`ConnectorError`, key never quoted). The shipped dev token secret is now `dev-token-secret-change-me-0123456789` (Compose, local Centrifugo, smoke and certify configs, bench): a Centrifugo or issuer still on the old 26-byte value must change. The OAuth authorization-state key read from the secret store is refused when shorter than 32 bytes (`ConnectorError`); delete or replace a short `{ref}/state_key` (a generated one is 43 characters).
- OpenSSF: `docs/dev/openssf-badge-answers.md` removed; `docs/dev/openssf-badge-submission.md` is the answer sheet.
- CodeQL and Dependabot: nothing new.

## [0.5.5] - 2026-12-31

- Release: `*.dockerbuild` build records no longer reach the Release or `SHA256SUMS` (`sha256sum -c` passes); wheel and sdist ship with cosign `.sigstore.json` bundles and `.intoto.jsonl` provenance; `cosign sign` and the image provenance step retry on GHCR errors; the `verify` job checks the wheel and sdist against the Release assets.
- Dependabot: one grouped weekly PR per ecosystem (pip, Docker, Actions); nothing merges automatically.
- CodeQL triage: six alerts, all false positives (test doubles and a redacted secret-store repr); dismissed on GitHub with reasons. New test pins the secret-store repr.

## [0.5.4] - 2026-12-31

- Same content as 0.5.3 (the 0.5.3 tag never ran its workflows: the Actions budget was spent while the repository was private). Automatic CI, certify-on-tag and Dependabot version updates restored now the repository is public.
- Pre-public cleanup: lock paths default under the system temp dir, backlog evidence paths reworded, bench results untracked.

## [0.5.3] - 2026-12-29

- Release workflow signs the eight images and the chart with cosign (keyless), attaches SPDX SBOMs and BuildKit provenance, and verifies them in the `verify` job; verify commands in `SECURITY.md`. Release assets include the SBOMs and `SHA256SUMS`.
- OpenSSF Scorecard and CodeQL workflows and Dependabot (pip, Docker, Actions); they run only once the repository is public. Every GitHub Action is pinned to a commit SHA.
- CI reports test coverage (job summary, artifact, badge branch); no threshold.
- `build-images.sh` loads images into kind through an archive, verifies each node, retries once and prints the real error (T128).
- README: diagram on the first screen, "Extend without code"; roadmap items for `aiplane init` and an integration agent skill.

## [0.5.2] - 2026-12-29

Docs only, no code change.

- README rewritten; `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md` (Contributor Covenant 2.1), `GOVERNANCE.md`, `MAINTAINERS.md`, `ROADMAP.md`, issue and PR templates, `CODEOWNERS`.
- Internal docs moved to `docs/dev/` and `docs/releases/`; `docs/README.md` index; `docs/VERIFICATION.md`.
- The release workflow reads the release notes from `docs/releases/`.

## [0.5.1] - 2026-12-28

- Fix: the image build copies `README.md`, `LICENSE` and `NOTICE`, which `pyproject.toml` names. The v0.5.0 tag built only the stubhost image; its release workflow failed. v0.5.0 has no images, chart or release: use 0.5.1.

## [0.5.0] - 2026-12-28 (tag exists, release failed)

- License (Apache-2.0), `NOTICE`, `SECURITY.md`.
- Version from the git tag (`aiplane --version`, `version` in `/healthz`).
- Release workflow.
- Integration docs.
- `degraded` flag carried by the HTTP retriever (`X-Aiplane-Degraded` response header, additive).
- Release workflow publishes eight images (worker-parse amd64 only), the chart (OCI) and the wheel/sdist; first run is this tag.

## [0.4.1] - 2026-12-28

- Image freshness check compares the `org.aiplane.git-sha` label (T127); digest equality is still accepted.
- Observability bus-outage check targets `statefulset/nats` (T119).
- 13 stale real-stack tests fixed (T121-T123); the bridge role keeps least privilege.
- `ChatAnswer.degraded` (additive) and counters `aiplane.retrieval.rerank_fallback`, `aiplane.agents.degraded_answers`; the reranker still fails open (T48). A remote HTTP retriever reports `degraded=false` until the wire format carries it.
- Not run: certification re-run on kind, parsing (Landlock), benchmarks. See `docs/releases/RELEASE-0.4.1.md`.

## [0.4.0] - 2026-12-27

- Fixed: a removed member kept a subscription (T60); worker-kill recovery with heartbeats (T55); durable job-watch record, opt-in PostgreSQL; observability fixes (T88-T91); reranker failure fails open (T48); router search runs concurrently (T84).
- Added: per-job `JobEvent.seq` (additive; clients keep the latest).
- Certification with chaos on: no failures in retrieval, jobs, agents, connectors, speech, realtime and sources; observability failed on a harness bug (fixed in 0.4.1). See `docs/releases/RELEASE-0.4.md`.

## [0.3.0] - 2026-12-27

Checkpoint release, not a clean bill of health.

- Added: certification framework (`python -m aiplane.certify`) and reports; scoped JetStream for final job events; streaming of chat answers; connector audit ledger (T78); audit events, metrics, tracing and JSON logs for every component; laptop-scale benchmarks.
- Fixed: authentication issues found by the certification runs.
- Known failures at the time (jobs, connectors, observability, real-time, retrieval latency at scale) are listed in `docs/releases/RELEASE-0.3.md`.

## [0.2.0] - 2026-12-24

- Deployment shapes A-G proven on a local kind cluster; library examples.

## [0.1.3] - 2026-12-24

- T67 backfill; compose bucket; Landlock and seccomp tests listed by name in CI.

## [0.1.2] - 2026-12-23

- Typed channel names (`session`, `user`, `job`, `audit`); hourly orphan sweep; Landlock required in CI.

## [0.1.1] - 2026-12-23

- CI green.

## [0.1.0] - 2026-12-22

First tagged release: contracts, recipe-driven generation (Temporal), retrieval with row-level security and Docling parsing in a sandboxed child, sources and scheduled sync, connectors (vaults, MCP, A2A), agents, real-time (Centrifugo), speech, service entrypoints, Dockerfile and Helm chart. Scope and unverified items are in `docs/releases/RELEASE-0.1.md`.

[Unreleased]: https://github.com/VyantraLabs/ai-app-components/compare/v0.4.1...HEAD
[0.5.0]: https://github.com/VyantraLabs/ai-app-components/compare/v0.4.1...HEAD
[0.4.1]: https://github.com/VyantraLabs/ai-app-components/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/VyantraLabs/ai-app-components/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/VyantraLabs/ai-app-components/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/VyantraLabs/ai-app-components/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/VyantraLabs/ai-app-components/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/VyantraLabs/ai-app-components/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/VyantraLabs/ai-app-components/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/VyantraLabs/ai-app-components/releases/tag/v0.1.0
