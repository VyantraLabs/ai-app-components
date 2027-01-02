# OpenSSF Best Practices badge: paste sheet (passing level)

Compiled 2026-12-31 against v0.5.5, repository public. For each criterion on bestpractices.dev: pick the status, paste the text (it ends with the evidence URL).

## Project entry (first screen)

- Repository URL: https://github.com/VyantraLabs/ai-app-components
- Home page URL: https://github.com/VyantraLabs/ai-app-components
- Name: aiplane
- Description: Portable, loosely coupled building blocks for agentic AI applications: durable generation jobs, access-controlled retrieval, context building, real-time fan-out, sandboxed document parsing, connectors and speech. Runs as libraries or services on any Kubernetes.
- Licence: Apache-2.0
- Implementation language: Python


## Basics

### description_good (MUST): Met

README.md opens with what aiplane is and the problems it solves. https://github.com/VyantraLabs/ai-app-components#readme

### interact (MUST): Met

README.md and CONTRIBUTING.md explain how to obtain the software (pip, Helm, GitHub releases), give feedback (GitHub issues with templates) and contribute. https://github.com/VyantraLabs/ai-app-components/blob/main/CONTRIBUTING.md

### contribution (MUST): Met

CONTRIBUTING.md describes branches, one change per pull request, the pull request template, CI gates and the DCO sign-off. https://github.com/VyantraLabs/ai-app-components/blob/main/CONTRIBUTING.md

### contribution_requirements (SHOULD): Met

CONTRIBUTING.md lists the rules checked in review (fixed contracts, tenant isolation, no secrets in logs, tests first) and links docs/dev/BUILD-RULES.md; ruff is the lint standard. https://github.com/VyantraLabs/ai-app-components/blob/main/docs/dev/BUILD-RULES.md

### floss_license (MUST): Met

Apache-2.0, declared in pyproject.toml and shipped as LICENSE and NOTICE. https://github.com/VyantraLabs/ai-app-components/blob/main/LICENSE

### floss_license_osi (SUGGESTED): Met

Apache-2.0 is OSI-approved. https://github.com/VyantraLabs/ai-app-components/blob/main/LICENSE

### license_location (MUST): Met

LICENSE is at the repository root, as the standard location. https://github.com/VyantraLabs/ai-app-components/blob/main/LICENSE

### documentation_basics (MUST): Met

README.md (what it is, five-minute offline example, module map) plus docs/INTEGRATE.md and one guide per component, indexed in docs/README.md. https://github.com/VyantraLabs/ai-app-components/blob/main/docs/README.md

### documentation_interface (MUST): Met

docs/FOUNDATION-API.md and the per-component guides describe the HTTP and Python interfaces; the fixed contracts are in code with docs/HOST-INTEGRATION.md for the host ports. There is no generated API reference. https://github.com/VyantraLabs/ai-app-components/blob/main/docs/FOUNDATION-API.md

### sites_https (MUST): Met

The only project sites are github.com (repository, issues, releases) and ghcr.io (images, chart), both served over HTTPS only. There is no separate project website or download host. https://github.com/VyantraLabs/ai-app-components/blob/main/README.md

### discussion (MUST): Met

Discussion happens in GitHub issues and pull requests on the public repository: searchable, addressable by URL, open to anyone with a GitHub account, no proprietary client needed. https://github.com/VyantraLabs/ai-app-components/issues

### english (SHOULD): Met

All documentation, templates and code comments are in English, and CONTRIBUTING.md asks for English. https://github.com/VyantraLabs/ai-app-components/blob/main/README.md

### maintained (MUST): Met

Actively maintained by one maintainer (MAINTAINERS.md); commits daily and 14 tagged releases since 2026-12-22. https://github.com/VyantraLabs/ai-app-components/blob/main/MAINTAINERS.md


## Change Control

### repo_public (MUST): Met

Public git repository on GitHub. https://github.com/VyantraLabs/ai-app-components

### repo_track (MUST): Met

Git records what, who and when; every commit carries a DCO Signed-off-by line (CONTRIBUTING.md). https://github.com/VyantraLabs/ai-app-components/blob/main/CONTRIBUTING.md

### repo_interim (MUST): Met

Work lands on main commit by commit between releases; the full history is public. https://github.com/VyantraLabs/ai-app-components/commits/main

### repo_distributed (SUGGESTED): Met

Git. https://github.com/VyantraLabs/ai-app-components/blob/main/CONTRIBUTING.md

### version_unique (MUST): Met

Every release has a unique git tag (v0.1.0 to v0.5.5) and the package version is derived from the tag. https://github.com/VyantraLabs/ai-app-components/releases

### version_semver (SUGGESTED): Met

Semantic Versioning; the package version is derived from the git tag by hatch-vcs. https://github.com/VyantraLabs/ai-app-components/blob/main/pyproject.toml

### version_tags (SUGGESTED): Met

Each release is a git tag v*; the release workflow runs on those tags. https://github.com/VyantraLabs/ai-app-components/tags

### release_notes (MUST): Met

One note per release under docs/releases, plus CHANGELOG.md, written by hand as a summary of changes and what was not verified. https://github.com/VyantraLabs/ai-app-components/blob/main/CHANGELOG.md

### release_notes_vulns (MUST): N/A

No release so far fixed a publicly known vulnerability with a CVE. https://github.com/VyantraLabs/ai-app-components/blob/main/CHANGELOG.md


## Reporting

### report_process (MUST): Met

Bug reports go to GitHub issues; bug and feature templates are provided and CONTRIBUTING.md describes the process. https://github.com/VyantraLabs/ai-app-components/issues

### report_tracker (SHOULD): Met

GitHub issues is the issue tracker. https://github.com/VyantraLabs/ai-app-components/issues

### report_responses (MUST): Met

The repository became public on 2026-12-31 and no bug reports have been submitted yet, so none is unacknowledged. The maintainer watches the issue tracker. https://github.com/VyantraLabs/ai-app-components/issues

### enhancement_responses (SHOULD): Met

No enhancement requests have been submitted yet (public since 2026-12-31); none is unanswered. https://github.com/VyantraLabs/ai-app-components/issues

### report_archive (MUST): Met

GitHub issues is a public, searchable archive of reports and responses. https://github.com/VyantraLabs/ai-app-components/issues

### vulnerability_report_process (MUST): Met

SECURITY.md publishes the process: report through GitHub private vulnerability reporting, never a public issue; it states scope and supported versions. https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md

### vulnerability_report_private (MUST): Met (ONLY AFTER you enable Private vulnerability reporting in repo Settings)

SECURITY.md tells reporters to use GitHub private vulnerability reporting (Security tab, Report a vulnerability), which keeps the report private to the maintainers. https://github.com/VyantraLabs/ai-app-components/security/policy

### vulnerability_report_response (MUST): N/A

No vulnerability report has been received. https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md


## Quality

### build (MUST): Met

hatchling with hatch-vcs builds the wheel and sdist; deploy/docker/Dockerfile builds the service images; release.yml does both on a tag. https://github.com/VyantraLabs/ai-app-components/blob/main/pyproject.toml

### build_common_tools (SUGGESTED): Met

hatchling, pip/uv, Docker, Helm. https://github.com/VyantraLabs/ai-app-components/blob/main/pyproject.toml

### build_floss_tools (SHOULD): Met

All build tools are FLOSS (hatchling, Python, Docker/BuildKit, Helm). https://github.com/VyantraLabs/ai-app-components/blob/main/deploy/docker/Dockerfile

### test (MUST): Met

pytest suite under tests/, released under the same Apache-2.0 licence; CONTRIBUTING.md documents how to run it and ci.yml runs it. https://github.com/VyantraLabs/ai-app-components/blob/main/CONTRIBUTING.md

### test_invocation (SHOULD): Met

Plain `pytest tests -q`, configured in pyproject.toml. https://github.com/VyantraLabs/ai-app-components/blob/main/pyproject.toml

### test_most (SUGGESTED): Met

CI measures line coverage with pytest-cov and publishes it as a badge: 89% on the main test run. No threshold is enforced. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml

### test_continuous_integration (SUGGESTED): Met

ci.yml runs ruff and pytest on every push to main, tag and pull request; certify.yml adds kind-cluster certification on demand. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml

### test_policy (MUST): Met

docs/dev/BUILD-RULES.md ('Goal-driven': a failing test first) and CONTRIBUTING.md ('Write the failing test first'), plus a pull request checklist item. https://github.com/VyantraLabs/ai-app-components/blob/main/docs/dev/BUILD-RULES.md

### tests_are_added (MUST): Met

Recent changes carry tests, for example tests/deploy/test_release_workflow.py with the release signing change and tests/deploy/test_security_workflows.py with the security workflows. https://github.com/VyantraLabs/ai-app-components/tree/main/tests/deploy

### tests_documented_added (SUGGESTED): Met

The pull request template has a tests-first checkbox and CONTRIBUTING.md states the policy. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/PULL_REQUEST_TEMPLATE.md

### warnings (MUST): Met

ruff check src tests examples deploy/stubhost runs in ci.yml. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml

### warnings_fixed (MUST): Met

ci.yml fails on any ruff finding, so main carries none at merge. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml

### warnings_strict (SUGGESTED): Unmet

Ruff runs with its default rule set; no stricter selection or type checker yet. Planned. https://github.com/VyantraLabs/ai-app-components/blob/main/pyproject.toml


## Security

### know_secure_design (MUST): Met

Self-attested by the maintainer; the design is written down in SECURITY.md (tenant isolation, access rules inside the query, credential handling, sandboxed parsing) and docs/DECISIONS.md. Not independently verifiable. https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md

### know_common_errors (MUST): Met

Self-attested by the maintainer; SECURITY.md scope list names the classes of error this project guards against (cross-tenant access, credential leakage, sandbox escape, authorisation flaws). Not independently verifiable. https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md

### crypto_published (MUST): Met

Uses only published algorithms through libraries: JWT HS256 (HMAC-SHA256) for real-time tokens, RS256 for connector client assertions, SHA-256 digests, PKCE. TLS is left to the platform and the HTTP client. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/realtime/tokens.py

### crypto_call (SHOULD): Met

Calls PyJWT, hashlib, hmac and secrets; no cryptographic primitive is implemented in the project. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/connectors/oauth.py

### crypto_floss (MUST): Met

PyJWT, the standard library and OpenSSL, all FLOSS. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/connectors/oauth.py

### crypto_keylength (MUST): UNMET TODAY - BLOCKER (Met once v0.5.6 enforces minimum key sizes)

HS256 signing secrets shorter than 32 bytes (256 bits) and RSA keys shorter than 2048 bits are refused at start-up; tests cover both. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/realtime/tokens.py

### crypto_working (MUST): Met

No MD4/MD5/SHA-1/DES/RC4 used for security. The only `md5` in src is the name of a Google Drive API field (connectors/plugins/google_workspace.py), not used as a security hash. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/connectors/oauth.py

### crypto_weaknesses (SHOULD): Met

No SHA-1 or CBC use in the code; digests are SHA-256, signatures HMAC-SHA256 and RS256. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/connectors/oauth.py

### crypto_pfs (SHOULD): N/A

N/A: the project implements no key agreement protocol. TLS (and its forward secrecy) is terminated by the ingress and HTTP client the deployer uses. https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md

### crypto_password_storage (MUST): N/A

N/A: the project stores no passwords for authenticating external users. Identity comes from the host through the token verifier port; connector secrets go to a vault. https://github.com/VyantraLabs/ai-app-components/blob/main/docs/HOST-INTEGRATION.md

### crypto_random (MUST): Met

Keys, PKCE verifiers, nonces and state values come from `secrets` (token_bytes, token_urlsafe). uuid4 is used only for event and call ids, not as keys. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/connectors/oauth.py

### delivery_mitm (MUST): Met

Releases are GitHub release assets and ghcr.io images and chart, fetched over HTTPS and signed with cosign keyless, with SBOM, SLSA provenance and SHA256SUMS. SECURITY.md gives the verify commands. https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md

### delivery_unsigned (MUST): Met

Nothing fetches a hash over plain http: CI tool downloads use https with the expected SHA-256 pinned in the workflow (gitleaks in ci.yml; kind and helm in certify.yml), and release hashes ship in the same release over https. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml

### vulnerabilities_fixed_60_days (MUST): Met (confirm the Dependabot alerts page is empty first)

Dependabot alerts and weekly updates are enabled and OpenSSF Scorecard checks known vulnerabilities; there are no open alerts of medium or higher severity. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/dependabot.yml

### vulnerabilities_critical_fixed (SHOULD): Met

No critical vulnerability has been reported. Security fixes go to the latest minor release line (SECURITY.md). https://github.com/VyantraLabs/ai-app-components/blob/main/SECURITY.md

### no_leaked_credentials (MUST): Met

CI runs gitleaks over the full git history on every push and pull request; the pre-publication audit of all history and tags found no secrets. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml


## Analysis

### static_analysis (MUST): Met

CodeQL analyses the Python code on every push, pull request and weekly; ruff and gitleaks also run in CI. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/codeql.yml

### static_analysis_common_vulnerabilities (SUGGESTED): Met

CodeQL's Python queries look for common vulnerabilities (injection, clear-text logging, URL validation and others). https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/codeql.yml

### static_analysis_fixed (MUST): Met

The first CodeQL run raised six high-severity alerts; all were triaged as false positives (test doubles and a redacted secret-store repr) and dismissed with written reasons. Recorded in CHANGELOG.md for 0.5.5. https://github.com/VyantraLabs/ai-app-components/blob/main/CHANGELOG.md

### static_analysis_often (SUGGESTED): Met

CodeQL runs on every push to main and every pull request, plus weekly. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/codeql.yml

### dynamic_analysis (SUGGESTED): Unmet

No fuzzer or scanner is used yet. The test suite and kind-cluster certification (including chaos checks) are tests, not dynamic analysis tools. Fuzzing the document parsers is on the roadmap. https://github.com/VyantraLabs/ai-app-components/blob/main/ROADMAP.md

### dynamic_analysis_unsafe (SUGGESTED): N/A

N/A: the project is Python. The only native calls are ctypes syscalls for the parse sandbox (seccomp, Landlock) in src/aiplane/retrieval/sandbox.py, not a memory-unsafe code base of its own. https://github.com/VyantraLabs/ai-app-components/blob/main/src/aiplane/retrieval/sandbox.py

### dynamic_analysis_enable_assertions (SUGGESTED): Met

Tests run under pytest with assert statements active (no -O), and ci.yml runs the suite that way. Weak: this is testing, not a dedicated analysis build. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/ci.yml

### dynamic_analysis_fixed (MUST): N/A

N/A: no dynamic analysis tool is used, so no vulnerabilities have been discovered by one. https://github.com/VyantraLabs/ai-app-components/blob/main/.github/workflows/certify.yml


## Scorecard notes

- Branch-Protection reads -1 ("internal error") because the default `GITHUB_TOKEN` of the scorecard workflow cannot read classic branch protection rules; fixing it needs a fine-grained token with read-only Administration on this repository, which we have not created. Scorecard leaves a -1 check out of the total.
