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
