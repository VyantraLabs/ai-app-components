import importlib.metadata as md

import httpx
from fastapi import FastAPI

import aiplane
from aiplane import cli, get_version
from aiplane.services.compose import Resources
from aiplane.services.health import add_health_routes
from aiplane.services.settings import Settings


def test_get_version_reads_installed_metadata(monkeypatch):
    monkeypatch.setattr(md, "version", lambda name: "9.8.7")
    assert get_version() == "9.8.7"


def test_get_version_falls_back_when_not_installed(monkeypatch):
    def missing(name):
        raise md.PackageNotFoundError(name)

    monkeypatch.setattr(md, "version", missing)
    assert get_version() == "0+unknown"


def test_dunder_version_is_a_string():
    assert isinstance(aiplane.__version__, str) and aiplane.__version__


def test_cli_version_flag_prints_version_and_exits_zero(capsys, monkeypatch):
    monkeypatch.setattr(cli, "get_version", lambda: "1.2.3")
    assert cli.main(["--version"]) == 0
    assert capsys.readouterr().out.strip() == "aiplane 1.2.3"


async def test_healthz_includes_version():
    app = FastAPI()
    add_health_routes(app, Resources(Settings(mode="dev")))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as c:
        body = (await c.get("/healthz")).json()
    assert body["version"] == aiplane.__version__
