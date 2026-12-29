# Release 0.5.2

Docs-only release; no source, test or deploy code changed (one path in `.github/workflows/release.yml` follows the docs move).

- New README, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `GOVERNANCE.md`, `MAINTAINERS.md`, `ROADMAP.md`, `.github` issue forms, PR template and `CODEOWNERS`.
- `docs/README.md` index; internal docs in `docs/dev/`, release notes in `docs/releases/`; `docs/VERIFICATION.md`.
- Checked: 136 relative links and all anchors resolve; README quickstart and CONTRIBUTING setup run in a clean clone; full suite in that clone 2727 passed, 667 skipped, 0 failed; Contributor Covenant text matches 2.1 except the contact paragraph.

Not verified: the release badge and the advisory contact link while the repository is private; `@v0.5.2`, `oci://` and `helm install` forms until this tag's release run.
Known leftovers (code, not changed here): `/private/tmp/...` default lock paths in bench and certify scripts.
