# Governance

## Today

aiplane has one maintainer ([MAINTAINERS.md](MAINTAINERS.md)). The maintainer reviews and merges every change, cuts releases and handles security reports. This is a best-effort project: there is no service-level agreement.

## How decisions are made

- **Ordinary changes** (a fix, a feature inside one component, docs): a pull request that passes CI and review by the maintainer.
- **Design decisions** (a new dependency or component, a security rule, anything a reader could not infer from the code): written as an entry in [docs/DECISIONS.md](docs/DECISIONS.md) with date, context, decision, options rejected and consequences. The entry is part of the pull request.
- **Fixed contracts** (`src/aiplane/core/models.py`, `core/ports.py`, `core/events.py`, `connectors/contracts.py`): a change needs a `docs/DECISIONS.md` entry and the maintainer's explicit approval in the pull request before it is merged. A pull request that edits one without both is not merged.
- **Security rules** in [SECURITY.md](SECURITY.md) (tenant isolation, access rules inside the query, no credentials in logs) are not relaxed by a pull request that only says they are inconvenient; they change through a DECISIONS entry.
- **Claims of status**: nothing is called working, certified or verified unless a test or a certification run showed it; unverified items are listed in the README and [docs/VERIFICATION.md](docs/VERIFICATION.md).

## Becoming a maintainer

There is no fixed quota. A contributor who has had several non-trivial changes merged, has reviewed other people's changes, and follows the contract and security rules can be invited by the existing maintainer(s), or can ask in an issue. A new maintainer is added to MAINTAINERS.md and CODEOWNERS in a pull request that the existing maintainer approves. A maintainer who is inactive for a long period, or who asks to step down, is moved out of those files the same way.

## Changing this document

By pull request, approved by the maintainer. With more than one maintainer, a change here needs approval from a majority of them.
