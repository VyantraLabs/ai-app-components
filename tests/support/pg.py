"""A throwaway PostgreSQL 16 with pgvector for integration tests.

`pg_app_conninfo` yields a conninfo for a fresh, empty database owned by an ordinary
(non-superuser, no BYPASSRLS) role, so row-level security really applies to whatever the test
creates. Set AIPLANE_TEST_PG_URL to use an existing server (its user must be a superuser);
otherwise a cluster is started in a temp directory as the `postgres` OS user and stopped
afterwards. The fixture skips when neither is possible.
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
import uuid
from collections.abc import Iterator

import pytest

PG_BIN = "/usr/lib/postgresql/16/bin"
APP_ROLE = "aiplane_app"


def _have_local_pgvector() -> bool:
    return os.path.exists("/usr/share/postgresql/16/extension/vector.control") and os.path.exists(
        f"{PG_BIN}/initdb"
    )


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def pg_admin_conninfo() -> Iterator[str]:
    url = os.environ.get("AIPLANE_TEST_PG_URL")
    if url:
        yield url
        return
    if not _have_local_pgvector() or shutil.which("runuser") is None or os.geteuid() != 0:
        pytest.skip("no PostgreSQL with pgvector available")
    root = tempfile.mkdtemp(prefix="aiplane-pg-")
    shutil.chown(root, "postgres")
    data, port = f"{root}/data", _free_port()

    def as_postgres(cmd: str) -> None:
        subprocess.run(["runuser", "-u", "postgres", "--", "bash", "-c", cmd], check=True, capture_output=True)

    try:
        as_postgres(f"{PG_BIN}/initdb -D {data} -A trust")
        as_postgres(f"{PG_BIN}/pg_ctl -D {data} -o '-p {port} -k {root} -c listen_addresses=' -w -l {root}/log start")
    except subprocess.CalledProcessError as exc:
        shutil.rmtree(root, ignore_errors=True)
        pytest.skip(f"could not start throwaway PostgreSQL: {exc.stderr[-200:]!r}")
    try:
        yield f"host={root} port={port} user=postgres dbname=postgres"
    finally:
        subprocess.run(
            ["runuser", "-u", "postgres", "--", f"{PG_BIN}/pg_ctl", "-D", data, "-m", "immediate", "stop"],
            capture_output=True, check=False,
        )
        shutil.rmtree(root, ignore_errors=True)


def ensure_login_roles(pg_admin_conninfo: str, roles) -> None:
    """Create service roles (cluster-wide, so serialised) with the admin's test password for servers that ask for one."""
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict

    password = conninfo_to_dict(pg_admin_conninfo).get("password")
    with psycopg.connect(pg_admin_conninfo) as admin:
        admin.execute("SELECT pg_advisory_xact_lock(7340211)")  # parallel runs must not race
        for role in roles:
            if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
            if password:
                admin.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(role), sql.Literal(password)))


@pytest.fixture(scope="module")
def pg_app_conninfo(pg_admin_conninfo: str) -> Iterator[str]:
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    db = f"aiplane_t_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_conninfo, autocommit=True) as admin:
        if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (APP_ROLE,)).fetchone():
            # A server that asks for passwords gets the admin's test password; trust setups ignore it.
            password = conninfo_to_dict(pg_admin_conninfo).get("password")
            admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(APP_ROLE), sql.Literal(password)))
        admin.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(sql.Identifier(db), sql.Identifier(APP_ROLE)))
    with psycopg.connect(make_conninfo(pg_admin_conninfo, dbname=db), autocommit=True) as admin:
        admin.execute("CREATE EXTENSION IF NOT EXISTS vector")
    try:
        yield make_conninfo(pg_admin_conninfo, user=APP_ROLE, dbname=db)
    finally:
        with psycopg.connect(pg_admin_conninfo, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(db)))
