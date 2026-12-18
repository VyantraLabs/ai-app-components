"""Approve or revoke a connector manifest. Run as an operator with the owner/admin DSN:

    python -m aiplane.services.approve <manifest-path> --approved-by <name>
    python -m aiplane.services.approve --revoke <name> <version>

Why a separate command: data-plane roles can only read approvals (see services/grants.py), so
approving is an admin act. Running services pick the change up within AIPLANE_CONNECTOR_APPROVAL_TTL_S.
"""
from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from .serve import run_main
from .settings import Settings, SettingsError, StartupError, env_name, load_settings

REQUIRED = ("pg_migrate_url",)


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m aiplane.services.approve")
    parser.add_argument("manifest", nargs="?", help="path of the manifest file to approve")
    parser.add_argument("--approved-by", help="who approves it; recorded with the approval")
    parser.add_argument("--revoke", nargs=2, metavar=("NAME", "VERSION"), help="remove an approval")
    args = parser.parse_args(argv)
    if args.revoke and (args.manifest or args.approved_by):
        parser.error("--revoke takes no manifest path and no --approved-by")
    if not args.revoke and not (args.manifest and args.approved_by):
        parser.error("give a manifest path with --approved-by, or --revoke NAME VERSION")
    return args


async def run(settings: Settings, args: argparse.Namespace) -> str:
    import psycopg

    from ..connectors.manifests import load_manifest, manifest_fingerprint
    from ..connectors.pgstores import PostgresApprovalStore

    settings.require(*REQUIRED)
    store = PostgresApprovalStore(settings.pg_migrate_url.get_secret_value())  # type: ignore[union-attr]
    try:
        if args.revoke:
            name, version = args.revoke
            if (name, version) not in await store.load():
                raise SettingsError(f"no approval for {name} {version}")
            await store.delete(name, version)
            return f"revoked {name} {version}"
        try:
            manifest = load_manifest(args.manifest)
        except (ValueError, OSError) as exc:
            raise SettingsError(f"cannot load manifest: {exc}") from None
        fingerprint = manifest_fingerprint(manifest)
        await store.save(manifest.name, manifest.version, fingerprint, args.approved_by)
    except psycopg.OperationalError:  # its text carries the host and user from the DSN
        raise StartupError(f"cannot connect to PostgreSQL at {env_name('pg_migrate_url')}") from None
    return f"approved {manifest.name} {manifest.version} fingerprint {fingerprint} by {args.approved_by}"


async def _serve(args: argparse.Namespace) -> None:
    print(await run(load_settings(), args))


def main() -> None:
    run_main(_serve(parse_args(sys.argv[1:])))


if __name__ == "__main__":
    main()
