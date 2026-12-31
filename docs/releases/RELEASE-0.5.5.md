# Release 0.5.5

Release-pipeline fixes found in the first real run (v0.5.4): clean `SHA256SUMS`, signed wheel and sdist, retries on GHCR flakes. See `CHANGELOG.md`.

Not verified before the tag: the new wheel/sdist signing and provenance steps on Actions; whether OpenSSF Scorecard accepts the `.intoto.jsonl` copies (one bundle covers both files).
