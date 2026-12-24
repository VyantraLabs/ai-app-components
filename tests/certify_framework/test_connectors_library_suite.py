"""The connectors suite in library mode, run for real (offline) through the CLI: a clean reference connector passes every library
check, a connector that leaks its credential fails the credential check, and the deployed checks are 'not certified', never passed."""
import json
import sys
from pathlib import Path

import pytest

import aiplane
from aiplane.certify.__main__ import main

ROOT = Path(aiplane.__file__).resolve().parents[2]
SUITE = ROOT / "tests" / "certify"


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", f"{ROOT / 'src'}:{ROOT / 'deploy' / 'stubconnector'}:{Path(__file__).parent}")
    sys.modules.pop("wiki_connector", None)

    def go(module: str):
        code = main(["--component", "connectors", "--connector-module", module, "--tests-dir", str(SUITE), "--out", str(tmp_path)])
        report = json.loads(next(tmp_path.glob("connectors-*.json")).read_text())
        for f in tmp_path.glob("connectors-*"):
            f.unlink()
        return code, {c["id"].split("::")[-1]: c for c in report["checks"]}

    return go


def test_a_clean_connector_passes_every_library_check_and_nothing_deployed_counts(run):
    code, checks = run("wiki_connector")
    library = {k: v for k, v in checks.items() if k.startswith("test_library_")}
    assert len(library) >= 15 and {c["outcome"] for c in library.values()} == {"passed"}
    deployed = {k: v for k, v in checks.items() if k not in library}
    assert deployed and {c["outcome"] for c in deployed.values()} == {"not_certified"}
    assert code == 3   # not certified: the library passed, the deployment was never reached


def test_a_connector_that_leaks_its_credential_fails_the_credential_check(run):
    code, checks = run("leaky_connector")
    assert code == 1
    assert checks["test_library_credentials_never_reach_results_audit_exceptions_or_logs"]["outcome"] == "failed"
