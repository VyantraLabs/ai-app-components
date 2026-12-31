# Security policy

## Reporting a vulnerability

Report privately through GitHub security advisories: open the repository's **Security** tab, choose **Report a vulnerability**, and describe the issue with steps to reproduce. Do not open a public issue for a vulnerability. Do not include real credentials or customer data in a report.

This is a best-effort project. There is no service-level agreement for acknowledgement, fixes or disclosure dates.

## Supported versions

Only the latest minor release line receives security fixes (for example, 0.5.x once 0.5.1 is out). Upgrade to it before reporting, if you can.

## In scope

- Cross-tenant data access: reads, writes, cache keys, events or channels that cross a `tenant_id` boundary.
- Bypass of access rules in retrieval (rules are applied inside the search query).
- Credentials appearing in logs, exceptions, audit records, prompts or workflow payloads.
- Escape from the document-parsing sandbox (seccomp, Landlock, memory limits).
- Authentication or authorisation flaws in the HTTP services, the real-time token path and the connectors.
- Model calls that skip `ContextBuilder` or `guarded_chat`.

Out of scope: issues in third-party dependencies with no aiplane-specific impact (report those upstream), deployments that ignore the documented configuration, denial of service by an authenticated tenant within its own quota, and findings that need a compromised host or cluster admin.

## Security model, in short

- `tenant_id` is on every row, cache key and event. Host identifiers are opaque. Row-level security backs the stores.
- Access rules are applied inside the search query, never after it. An empty access list means tenant-wide; "nobody" is the `__nobody__` sentinel.
- Every model call goes through `ContextBuilder` and `guarded_chat`.
- Credentials never appear in logs, exceptions, audit records, prompts or workflow payloads.
- Components do not import each other; composition happens only in `src/aiplane/wiring.py` and service entrypoints.

Details: [docs/dev/BUILD-RULES.md](docs/dev/BUILD-RULES.md), [docs/DECISIONS.md](docs/DECISIONS.md), [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md), [docs/CONNECTORS.md](docs/CONNECTORS.md).

## Verify a release

From v0.5.4 on, release images and the Helm chart are signed keyless with cosign (Sigstore) by the release workflow, and each image carries an SPDX SBOM attestation and BuildKit SLSA provenance. Set these once (replace `0.5.5` with the version you pull; the SBOM covers the amd64 image only):

```sh
VERSION=0.5.5
IMAGE=ghcr.io/vyantralabs/aiplane-retrieval-api   # also job-api, chat-api, worker, worker-parse, bridge, migrate, stubhost
IDENTITY='^https://github\.com/VyantraLabs/ai-app-components/\.github/workflows/release\.yml@refs/tags/v.*$'
ISSUER=https://token.actions.githubusercontent.com
```

**Image signature** (every tag of an image resolves to the same signed digest):

```sh
cosign verify --certificate-identity-regexp "$IDENTITY" --certificate-oidc-issuer "$ISSUER" "$IMAGE:$VERSION"
```

**SBOM** (attestation on the image; the same files are Release assets):

```sh
cosign verify-attestation --type spdxjson --certificate-identity-regexp "$IDENTITY" --certificate-oidc-issuer "$ISSUER" "$IMAGE:$VERSION" \
  | jq -r '.payload | @base64d | fromjson | .predicate' > sbom.spdx.json
# or only download it, without verifying:
cosign download attestation "$IMAGE:$VERSION" | jq -r '.payload | @base64d | fromjson | .predicate' > sbom.spdx.json
```

**Provenance** (BuildKit SLSA, stored in the image index; works for every release):

```sh
docker buildx imagetools inspect "$IMAGE:$VERSION" --format '{{ json .Provenance }}'
```

GitHub artifact attestations (images, wheel, sdist) exist only for releases made while the repository is public; they are skipped while it is private:

```sh
gh attestation verify "oci://$IMAGE:$VERSION" --repo VyantraLabs/ai-app-components
gh attestation verify aiplane-0.5.5-py3-none-any.whl --repo VyantraLabs/ai-app-components
```

**Chart signature:**

```sh
cosign verify --certificate-identity-regexp "$IDENTITY" --certificate-oidc-issuer "$ISSUER" "ghcr.io/vyantralabs/charts/aiplane:$VERSION"
```

**Wheel and sdist signature** (keyless; each file has a `<file>.sigstore.json` bundle in the Release; `<file>.intoto.jsonl` is the GitHub provenance bundle, present for releases made while the repository is public):

```sh
for f in release-assets/*.whl release-assets/*.tar.gz; do
  cosign verify-blob --bundle "$f.sigstore.json" --certificate-identity-regexp "$IDENTITY" --certificate-oidc-issuer "$ISSUER" "$f"
done
```

**Release assets** (wheel, sdist, their `.sigstore.json` bundles, one `aiplane-<image>.spdx.json` per image, and `SHA256SUMS`; run this before the wheel and sdist check above):

```sh
gh release download "v$VERSION" --repo VyantraLabs/ai-app-components --dir release-assets
(cd release-assets && sha256sum -c SHA256SUMS)
```

Signing is keyless: the Sigstore public Rekor log records the repository and workflow identity of each signature, even for a private repository.

**Status:** run on 2026-12-31 against v0.5.5 with cosign v3.1.7: `cosign verify` (signature) and `cosign verify-attestation --type spdxjson` (SBOM) on all eight images, `cosign verify` on the chart, `cosign verify-blob` on the wheel and sdist, `gh attestation verify` on all eight images and the wheel, and `sha256sum -c SHA256SUMS` on the Release assets: all passed. BuildKit provenance was read from the registry for one image (retrieval-api). The release workflow's `verify` job repeats the cosign checks and fails the release if one fails. GHCR packages were private when this was run, so anonymous pulls fail until their visibility is set to public.
