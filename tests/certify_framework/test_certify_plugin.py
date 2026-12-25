"""The plugin's one job: pytest outcomes become passed / failed / not certified, and only a pass counts."""
import json

import pytest

from aiplane.certify.report import verdict

pytest_plugins = ["pytester"]

SUITE = '''
import pytest
from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")

def test_ok():
    pass

def test_noted(record_property):
    record_property("note", "3 clean failures")

def test_bad():
    ensure(False, "wrong count 3")

def test_skip():
    pytest.skip("no widget")

def test_hook_missing():
    raise NotCertifiable("no chaos hook configured")

@pytest.fixture
def broken():
    raise RuntimeError("fixture broke")

def test_setup_error(broken):
    pass

@pytest.mark.xfail(reason="later")
def test_xfail():
    assert False

def test_leaks_token():
    raise RuntimeError("calling with s3cret-token failed")

def test_leaks_declared_secret():
    raise RuntimeError("upstream said fake-upstream-key")

def test_leaks_option_secret():
    raise RuntimeError("signing with hmac-key at nats://x failed")
'''


@pytest.fixture
def results(pytester):
    cfg = pytester.makefile(".json", cfg='{"tokens": {"authorised": "s3cret-token"}, "options": {"secrets": ["fake-upstream-key"], "token_secret": "hmac-key", "nats_url": "nats://x"}}')
    pytester.makepyfile(test_suite=SUITE)
    out = pytester.path / "results.json"
    pytester.runpytest_inprocess("-p", "aiplane.certify.plugin", "--certify-config", str(cfg), "--certify-results", str(out))
    return {c["id"].split("::")[-1]: c for c in json.loads(out.read_text())}


def test_each_outcome_is_mapped(results):
    got = {k: v["outcome"] for k, v in results.items()}
    assert got == {
        "test_ok": "passed", "test_noted": "passed", "test_bad": "failed", "test_skip": "not_certified",
        "test_hook_missing": "not_certified", "test_setup_error": "failed", "test_xfail": "failed",
        "test_leaks_token": "failed", "test_leaks_declared_secret": "failed", "test_leaks_option_secret": "failed",
    }


def test_skip_reason_and_category_are_kept(results):
    assert results["test_skip"]["reason"] == "no widget"
    assert results["test_hook_missing"]["reason"] == "no chaos hook configured"
    assert results["test_bad"]["reason"] == "wrong count 3"
    assert results["test_noted"]["reason"] == "3 clean failures"
    assert results["test_ok"]["reason"] == ""
    assert results["test_ok"]["category"] == "functional"


def test_token_is_redacted_from_a_failure_reason(results):
    assert "s3cret-token" not in results["test_leaks_token"]["reason"]


def test_a_secret_a_suite_declares_is_redacted_too(results):
    assert "fake-upstream-key" not in results["test_leaks_declared_secret"]["reason"]


def test_option_secrets_are_redacted_but_plain_options_are_not(results):
    reason = results["test_leaks_option_secret"]["reason"]
    assert "hmac-key" not in reason and "nats://x" in reason


def check(outcome):
    return {"outcome": outcome}


def test_certified_only_when_every_check_passed():
    assert verdict([check("passed"), check("passed")]) == "certified"


def test_a_not_certified_check_is_never_a_pass():
    assert verdict([check("passed"), check("not_certified")]) == "not certified"


def test_a_failure_wins_over_not_certified():
    assert verdict([check("not_certified"), check("failed"), check("passed")]) == "failed"


def test_nothing_ran_is_not_certified():
    assert verdict([]) == "not certified"


def test_a_deselected_test_is_not_a_check(pytester):
    """`-k` (PYTEST_ADDOPTS) selects a subset: what it leaves out is not reported as failed."""
    cfg = pytester.makefile(".json", cfg="{}")
    pytester.makepyfile(test_suite="def test_a(): pass\ndef test_b(): pass\n")
    out = pytester.path / "results.json"
    pytester.runpytest_inprocess("-p", "aiplane.certify.plugin", "--certify-config", str(cfg), "--certify-results", str(out), "-k", "test_a")
    assert [c["id"].split("::")[-1] for c in json.loads(out.read_text())] == ["test_a"]
