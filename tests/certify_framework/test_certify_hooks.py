import json

import pytest

from aiplane.certify import NotCertifiable
from aiplane.certify.config import ChaosConfig, Target, UpgradeConfig
from aiplane.certify.hooks import KubectlChaos, ModelDelay, NoChaos, Upgrade


def pods(*specs):
    """specs: (uid, ready, terminating)"""
    return json.dumps({"items": [
        {"metadata": {"uid": u, "name": f"p-{u}", **({"deletionTimestamp": "x"} if t else {})},
         "status": {"conditions": [{"type": "Ready", "status": "True" if r else "False"}]}}
        for u, r, t in specs]})


class Fake:
    """Stands in for kubectl: records argv, answers `get pods` from a script of listings."""
    def __init__(self, listings):
        self.calls, self.listings = [], list(listings)

    def __call__(self, argv):
        self.calls.append(argv)
        if argv[-2:] == ["-o", "json"]:
            return self.listings.pop(0) if len(self.listings) > 1 else self.listings[0]
        if argv[1:3] == ["config", "get-contexts"]:
            return "kind-aiplane-local\nother\n"
        return ""


CFG = ChaosConfig(kind="kubectl", context="kind-aiplane-local",
                  targets={"retrieval": Target(namespace="ns", selector="a=b")}, ready_timeout_s=5)


def chaos(listings):
    fake = Fake(listings)
    return KubectlChaos(CFG, run=fake, sleep=lambda s: None), fake


def test_no_chaos_is_not_certifiable():
    with pytest.raises(NotCertifiable, match="no chaos hook"):
        NoChaos().kill_pod("retrieval")


def test_every_kubectl_call_pins_the_configured_context():
    c, fake = chaos([pods(("1", True, False)), pods(("1", True, False)), pods(("2", True, False))])
    c.kill_pod("retrieval")
    c.wait_ready("retrieval")
    kube = [a for a in fake.calls if a[1] != "config"]
    assert kube and all(a[:3] == ["kubectl", "--context", "kind-aiplane-local"] for a in kube)


def test_unknown_context_is_refused():
    with pytest.raises(ValueError, match="not known"):
        KubectlChaos(CFG.model_copy(update={"context": "prod"}), run=Fake([""]))


def test_a_context_is_required():
    with pytest.raises(ValueError, match="context"):
        KubectlChaos(CFG.model_copy(update={"context": None}), run=Fake([""]))


def test_wait_ready_needs_a_new_ready_pod_not_the_killed_one():
    old, terminating, replacement = pods(("1", True, False)), pods(("1", True, True)), pods(("2", False, False))
    done = pods(("2", True, False))
    c, fake = chaos([old, old, terminating, replacement, done])
    c.kill_pod("retrieval")
    c.wait_ready("retrieval")
    assert next(a for a in fake.calls if "delete" in a)[-1] == "--wait=false"


def test_wait_ready_times_out_as_a_failure():
    c, _ = chaos([pods(("1", True, False)), pods(("1", True, False)), pods(("1", False, False))])
    c.kill_pod("retrieval")
    with pytest.raises(TimeoutError):
        c.wait_ready("retrieval")


def test_unconfigured_target_is_not_certifiable():
    c, _ = chaos([pods(("1", True, False))])
    with pytest.raises(NotCertifiable, match="no chaos target"):
        c.kill_pod("postgres")


def test_upgrade_without_hook_is_not_certifiable():
    with pytest.raises(NotCertifiable, match="no upgrade hook"):
        Upgrade(UpgradeConfig()).upgrade()


def test_upgrade_hook_runs_the_command_and_a_failure_is_an_error(tmp_path):
    marker = tmp_path / "ran"
    Upgrade(UpgradeConfig(upgrade=["touch", str(marker)])).upgrade()
    assert marker.exists()
    with pytest.raises(RuntimeError, match="exited 3"):
        Upgrade(UpgradeConfig(prepare_old=["sh", "-c", "exit 3"])).prepare_old()


def test_a_hard_kill_deletes_with_no_grace_period():
    c, fake = chaos([pods(("1", True, False))])
    c.kill_pod("retrieval", hard=True)
    delete = next(a for a in fake.calls if "delete" in a)
    assert "--grace-period=0" in delete and "--force" in delete


def test_a_plain_kill_stays_graceful():
    c, fake = chaos([pods(("1", True, False))])
    c.kill_pod("retrieval")
    assert "--force" not in next(a for a in fake.calls if "delete" in a)


def test_model_delay_without_hook_is_not_certifiable():
    with pytest.raises(NotCertifiable, match="no model_delay hook"):
        ModelDelay(None).set(5)


def test_model_delay_substitutes_the_seconds(tmp_path):
    out = tmp_path / "seconds"
    ModelDelay(["sh", "-c", f"echo {{seconds}} > {out}"]).set(7)
    assert out.read_text().strip() == "7"
    with pytest.raises(RuntimeError, match="exited 3"):
        ModelDelay(["sh", "-c", "exit 3"]).set(0)


def test_scale_sets_replicas_on_the_selector_and_waits_for_the_pods():
    c, fake = chaos([pods(("1", True, True)), pods()])
    c.scale("retrieval", 0)
    cmd = next(a for a in fake.calls if "scale" in a)
    assert cmd == ["kubectl", "--context", "kind-aiplane-local", "-n", "ns", "scale", "deployment", "-l", "a=b", "--replicas=0"]
    c, _ = chaos([pods(("1", False, False)), pods(("1", True, False))])
    c.scale("retrieval", 1)


def test_no_chaos_cannot_scale():
    with pytest.raises(NotCertifiable):
        NoChaos().scale("stub", 0)


def test_scale_uses_the_workload_when_the_target_names_one():
    cfg = CFG.model_copy(update={"targets": {"host": Target(namespace="ns", selector="app=h", workload="deployment/stubhost")}})
    fake = Fake([pods()])
    KubectlChaos(cfg, run=fake, sleep=lambda s: None).scale("host", 0)
    assert ["scale", "deployment/stubhost", "--replicas=0"] == next(a for a in fake.calls if "scale" in a)[5:]


def test_logs_reads_every_pod_of_the_target_with_the_pinned_context():
    c, fake = chaos([pods(("1", True, False), ("2", True, False))])
    c.logs("retrieval")
    reads = [a for a in fake.calls if "logs" in a]
    assert [a[a.index("logs") + 1] for a in reads] == ["p-1", "p-2"]
    assert all(a[:3] == ["kubectl", "--context", "kind-aiplane-local"] for a in reads)


def test_no_chaos_cannot_read_logs():
    with pytest.raises(NotCertifiable, match="no chaos hook"):
        NoChaos().logs("retrieval")
