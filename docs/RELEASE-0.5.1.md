# Release 0.5.1

Same content as 0.5.0 plus the fix that lets the release workflow build. The v0.5.0 release run failed on every image except stubhost (`Readme file does not exist: README.md`: the Dockerfile and `.dockerignore` did not carry the files `pyproject.toml` names); v0.5.0 therefore has no chart, no GitHub Release and only `aiplane-stubhost:0.5.0` on ghcr.io. See `docs/RELEASE-0.5.0.md` for the contents. Verified: a local image build with `AIPLANE_VERSION=0.5.1` imports `aiplane` as 0.5.1; tests/deploy 258 passed. Not verified until this tag's run: the full release workflow.
