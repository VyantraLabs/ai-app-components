import json

import httpx
import pytest
import yaml

from aiplane.certify import NotCertifiable
from aiplane.certify.config import load_config
from aiplane.certify.report import build_report, to_markdown
from aiplane.certify.seed import run_seed


def test_flags_beat_env_beat_file(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text(yaml.safe_dump({"urls": {"retrieval": "http://file"}, "tokens": {"authorised": "file-tok", "other_tenant": "file-b"}}))
    cfg = load_config("retrieval", f, {"AIPLANE_CERTIFY_URL": "http://env", "AIPLANE_CERTIFY_TOKEN": "env-tok"},
                      {"url": "http://flag"})
    assert (cfg.urls["retrieval"], cfg.tokens.authorised, cfg.tokens.other_tenant) == ("http://flag", "env-tok", "file-b")


def test_default_documents_are_the_stub_host_contract():
    cfg = load_config("retrieval", None, {}, {})
    assert {(d.tenant, d.doc_id, d.restricted) for d in cfg.documents} == {("a", "notes", False), ("a", "salaries", True), ("b", "notes", False)}


def test_report_has_version_shape_and_no_token():
    cfg = load_config("retrieval", None, {}, {"url": "http://x", "token": "tok-secret", "shape": "A"})
    checks = [{"id": "t::a", "category": "functional", "outcome": "passed", "reason": "", "seconds": 0.1},
              {"id": "t::b", "category": "resilience", "outcome": "not_certified", "reason": "no chaos hook configured", "seconds": 0}]
    rep = build_report(cfg, checks)
    md = to_markdown(rep)
    assert rep["verdict"] == "not certified" and rep["shape"] == "A" and rep["aiplane_version"]
    assert "tok-secret" not in json.dumps(rep) + md
    assert "no chaos hook configured" in md and rep["counts"] == {"passed": 1, "failed": 0, "not_certified": 1}


def seed_cfg(jobs):
    return load_config("retrieval", None, {}, {"url": "http://r", "jobs_url": jobs, "token": "ta", "other_tenant_token": "tb"})


def test_seed_without_jobs_url_is_not_certifiable():
    with pytest.raises(NotCertifiable, match="no seed path"):
        run_seed(seed_cfg(None))


def test_seed_runs_pack_ingest_per_tenant_with_that_tenants_token():
    seen = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append((req.method, req.url.path, req.headers["authorization"], json.loads(req.content) if req.content else None))
        if req.method == "POST":
            return httpx.Response(200, json={"job_id": f"j{len(seen)}"})
        return httpx.Response(200, json={"state": "completed", "items": [{"state": "done"}]})

    run_seed(seed_cfg("http://jobs"), transport=httpx.MockTransport(handler), sleep=lambda s: None)
    posts = [s for s in seen if s[0] == "POST"]
    assert [(p[2], p[3]["type"], sorted(p[3]["inputs"]["doc_ids"])) for p in posts] == [
        ("Bearer ta", "pack_ingest", ["notes", "salaries"]), ("Bearer tb", "pack_ingest", ["notes"])]


def test_seed_fails_when_a_job_does_not_complete():
    def handler(req):
        return httpx.Response(200, json={"job_id": "j"} if req.method == "POST" else {"state": "failed", "items": []})

    with pytest.raises(RuntimeError, match="failed"):
        run_seed(seed_cfg("http://jobs"), transport=httpx.MockTransport(handler), sleep=lambda s: None)


def test_the_realtime_secret_is_a_secret_and_the_chat_defaults_are_the_stub_hosts():
    from aiplane.certify.config import CertifyConfig
    cfg = CertifyConfig(component="agents", tokens={"realtime_secret": "s3cret"})
    assert cfg.secrets() == ["s3cret"] and cfg.chat.session == "s-acme" and cfg.chat.broken_session == "s-broken"


def test_connector_module_flag_lands_in_options_and_options_come_from_the_file(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text(yaml.safe_dump({"options": {"secrets": ["s3cr3t"]}}))
    cfg = load_config("connectors", f, {}, {"connector_module": "my.mod"})
    assert cfg.options == {"secrets": ["s3cr3t"], "connector_module": "my.mod"}


def test_a_library_run_needs_no_url(tmp_path, capsys):
    from aiplane.certify.__main__ import main
    assert main(["--component", "connectors", "--tests-dir", str(tmp_path)]) == 2   # no URL and no module
    assert "no URL" in capsys.readouterr().err
    assert main(["--component", "connectors", "--connector-module", "m", "--tests-dir", str(tmp_path)]) == 2
    assert "no suite" in capsys.readouterr().err   # got past the URL check
