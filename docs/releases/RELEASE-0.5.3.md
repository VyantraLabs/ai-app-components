# Release 0.5.3

Supply-chain and CI hardening on v0.5.2. See `CHANGELOG.md` for the list.

First run of: cosign signing, SBOM and provenance steps, the `verify` signature checks, the coverage job and the archive-based kind load. Scorecard, CodeQL and GitHub artifact attestations are skipped while the repository is private.

Not verified before the tag: every signing and verification step; the archive load on the CI runner (T128 root cause not proven); the coverage badge branch; Dependabot config validation by GitHub.
