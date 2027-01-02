"""The certify workflow runs every runner-sized suite on a version tag: shape checks, since Actions cannot run here."""
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WF = yaml.safe_load((ROOT / ".github/workflows/certify.yml").read_text())
ON = WF[True]   # YAML 1.1 reads `on` as True
JOBS = WF["jobs"]
SUITES = json.loads(JOBS["plan"]["env"]["ALL_SUITES"])
EXPECTED = {"retrieval", "sources", "realtime", "jobs", "agents", "connectors", "speech", "observability",
            "upgrade-retrieval", "upgrade-jobs", "upgrade-agents"}
CERTIFY = ROOT / "deploy/local/certify"


def test_tag_and_dispatch_triggers():
    assert ON["push"] == {"tags": ["v*"]}
    assert ON["workflow_dispatch"]["inputs"]["suites"]["type"] == "string"


def test_matrix_lists_exactly_the_decided_suites_and_the_job_reads_it():
    assert {s["suite"] for s in SUITES} == EXPECTED and len(SUITES) == len(EXPECTED)
    suites = JOBS["suites"]
    assert suites["strategy"]["fail-fast"] is False
    assert suites["strategy"]["matrix"] == "${{ fromJSON(needs.plan.outputs.matrix) }}"
    assert JOBS["plan"]["env"]["SELECTED"].startswith("${{ github.event_name == 'push' && 'all'")   # a tag runs all


def test_every_suite_names_an_existing_script_and_a_timeout():
    for s in SUITES:
        script = s["script"].split()[0]
        assert (CERTIFY / script).is_file(), s
        assert s["images"] in {"slim", "parse", "none"}
        assert 0 < s["timeout"] <= 360
    assert JOBS["suites"]["timeout-minutes"] == "${{ matrix.timeout }}"


def test_every_job_has_a_timeout_and_least_privilege():
    assert WF["permissions"] == {"contents": "read"}
    for name, job in JOBS.items():
        assert "timeout-minutes" in job, name
        assert "permissions" not in job, name


def test_realtime_runs_in_jetstream_mode_with_the_37_byte_secret():
    assert "realtime.sh" in {s["script"] for s in SUITES}
    script = (CERTIFY / "realtime.sh").read_text()
    assert "--set config.eventsDurability=jetstream" in script
    assert "s/@DURABILITY@/jetstream/" in script
    text = (CERTIFY / "realtime.local.yaml").read_text().replace("@DURABILITY@", "jetstream")   # the script's own sed, then parse
    options = yaml.safe_load(re.sub(r"@\w+@", "1", text))["options"]
    assert options["events_durability"] == "jetstream"
    assert options["token_secret"] == "dev-token-secret-change-me-0123456789"
    assert len(options["token_secret"].encode()) == 37


def test_each_suite_is_gated_on_its_own_report_and_uploads_its_own_artifacts():
    steps = JOBS["suites"]["steps"]
    gate = next(s for s in steps if s.get("name") == "Summary and gate")
    assert "ci_summary.py" in gate["run"] and '--gate "$SUITE_COMPONENT"' in gate["run"]
    assert "continue-on-error" not in gate
    names = [s["with"]["name"] for s in steps if "uses" in s and "upload-artifact" in s["uses"]]
    assert names == ["certify-reports-${{ matrix.suite }}", "certify-diagnostics-${{ matrix.suite }}"]


def test_upgrade_suites_fetch_the_tag():
    checkout = next(s for s in JOBS["suites"]["steps"] if s.get("uses", "").startswith("actions/checkout@"))
    assert checkout["with"]["fetch-depth"] == 0


def test_actions_are_pinned_by_full_sha():
    for name, job in JOBS.items():
        for step in job["steps"]:
            if "uses" in step:
                assert re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", step["uses"]), (name, step["uses"])


def test_only_suites_with_known_findings_may_fail_without_failing_the_run():
    known = {s["suite"]: s["known_findings"] for s in SUITES if s.get("known_findings")}
    assert known == {"realtime": "T82, T120"}
    suites = JOBS["suites"]
    assert suites["continue-on-error"] == "${{ matrix.known_findings != '' }}"   # an entry without the key gates
    steps = suites["steps"]
    warn = next(s for s in steps if s.get("name") == "Known open findings warning")
    assert "matrix.known_findings != ''" in warn["if"]
    assert "known open findings, not gating" in warn["run"] and "GITHUB_STEP_SUMMARY" in warn["run"]
    names = [s.get("name") for s in steps]
    assert names.index("Known open findings warning") < names.index("Summary and gate")
    gate = next(s for s in steps if s.get("name") == "Summary and gate")
    assert "continue-on-error" not in gate   # the report keeps showing the failure


def test_the_otel_collector_pulls_its_image_on_a_runner():
    text = (CERTIFY / "otel-collector.yaml").read_text()
    assert "imagePullPolicy: Never" not in text   # nothing loads it into a runner's node
