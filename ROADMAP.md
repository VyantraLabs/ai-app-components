# Roadmap

What is open, in no order and with no dates. Nothing here is a promise; the source of truth for task status is [docs/dev/BACKLOG.md](docs/dev/BACKLOG.md), and what already shipped is in [CHANGELOG.md](CHANGELOG.md) and [docs/releases](docs/releases).

- **Validation against real services.** Everything so far ran against stubs and fakes. Open: real models or gateways, an identity provider, Microsoft 365, Google Workspace, S3 and secret vaults, and a cloud Kubernetes cluster.
- **Certification.** No component is certified end to end; the open checks are listed in [docs/certification/README.md](docs/certification/README.md) (mostly the upgrade hook and unconfigured checks).
- **Parsing certification** on a Landlock-capable CI runner (T112). The local Docker Desktop kernel has no Landlock, so the suite cannot run there.
- **An eval module** to measure retrieval and answer quality. Not started.
- **Benchmarks.** Laptop-scale runs exist ([bench/REPORT.md](bench/REPORT.md)); the real-time scenario did not run, the jobs scenario results are invalid, and full-scale runs are deferred.
- **Sharded bridge (T105).** A StatefulSet bridge giving per-job order without a `seq` field. Deferred: it costs at-most-once progress while a replica is down and extra bus fan-out. Done only if clients cannot apply latest-wins.
- **arm64 parse image.** `aiplane-worker-parse` is linux/amd64 only because the arm64 build under emulation was not workable in the release workflow.
- **`aiplane init` wizard.** The intention is a command that asks which deployment shape (A to G, [docs/SHAPES.md](docs/SHAPES.md)) a user wants and writes the values file for it. It does not exist yet; values files are written by hand today.
- **Agent skill for integration.** The intention is an installable skill that guides a coding agent through integrating aiplane into another repository. It does not exist yet; [AGENTS.md](AGENTS.md) and [docs/INTEGRATE.md](docs/INTEGRATE.md) are the written guidance today.
- **Smaller open items** are tracked in the backlog (for example T72, T74, T75, T76).

Suggestions: open a feature request issue.
