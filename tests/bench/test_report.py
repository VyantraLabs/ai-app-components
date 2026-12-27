"""bench/report.py on canned results: collecting k6 output and pod samples, derived figures, and the REPORT.md skeleton. Offline."""
from __future__ import annotations

import json

import pytest

from bench import report

ENV = {"host": "Darwin arm64", "docker_memory_gb": 8.0, "docker_cpus": "8", "k6": "k6 v2.4.0", "kubernetes": "v1.31.0", "helm_release": "[]"}


def trend(p50, p95, p99, count=None):
    values = {"avg": p50, "min": 1, "med": p50, "max": p99 * 1.2, "p(50)": p50, "p(90)": p95 * 0.9, "p(95)": p95, "p(99)": p99}
    return {"type": "trend", "values": values | ({"count": count} if count else {}), "thresholds": {}}


def counter(n):
    return {"type": "counter", "values": {"count": n, "rate": 1.0}, "thresholds": {}}


def k6(variant, metrics, duration_ms=60000, iterations=1200):
    return {"scenario": "x", "variant": variant, "duration_ms": duration_ms, "metrics": {"iterations": counter(iterations), **metrics}}


def write_work(tmp_path, variants, extra="scale=laptop\nstarted=2026-12-25T10:00:00Z\nfinished=2026-12-25T10:30:00Z\n", pods=None):
    for data in variants:
        (tmp_path / f"{data['variant']}.json").write_text(json.dumps(data))
    (tmp_path / "extra.env").write_text(extra)
    (tmp_path / "pods.csv").write_text(pods or "ts,pod,cpu,memory\n1,aiplane/aiplane-retrieval-api-abc,120m,300Mi\n6,aiplane/aiplane-retrieval-api-abc,900m,350Mi\n"
                                       "6,aiplane/bench-k6,1500m,200Mi\n6,aiplane-deps/postgres-0,300m,1Gi\n")
    return tmp_path


@pytest.fixture(autouse=True)
def canned_environment(monkeypatch):
    monkeypatch.setattr(report, "environment", lambda: ENV)


def test_pod_usage_reads_millicores_and_binary_units(tmp_path):
    work = write_work(tmp_path, [])
    usage = report.pod_usage(work / "pods.csv")
    assert usage["aiplane/aiplane-retrieval-api-abc"] == {"cpu_m_avg": 510.0, "cpu_m_max": 900.0, "mem_mi_avg": 325.0, "mem_mi_max": 350.0, "samples": 2}
    assert usage["aiplane-deps/postgres-0"]["mem_mi_max"] == 1024.0
    (tmp_path / "torn.csv").write_text("ts,pod,cpu,memory\n1,a,10m,5Mi\n2,a,1")
    assert report.pod_usage(tmp_path / "torn.csv")["a"]["samples"] == 1


def test_collect_computes_percentiles_throughput_errors_and_pods(tmp_path):
    work = write_work(tmp_path, [k6("c10000-vu5", {"bench_latency": trend(40, 120, 200), "bench_errors": counter(3)}),
                                 k6("c40000-vu40", {"bench_latency": trend(300, 700, 900)}, iterations=3000)])
    result = report.collect("retrieval", work, tmp_path / "out.json")
    small, large = result["variants"]["c10000-vu5"], result["variants"]["c40000-vu40"]
    assert small["latency_ms"] == {"p50": 40, "p95": 120, "p99": 200, "avg": 40, "max": 240.0}
    assert small["throughput_per_s"] == 20.0 and small["errors"] == 3 and large["throughput_per_s"] == 50.0
    assert result["scale"] == "laptop" and result["pods"]["aiplane/bench-k6"]["cpu_m_max"] == 1500.0
    assert json.loads((tmp_path / "out.json").read_text())["environment"] == ENV


def test_collect_derives_recovery_parse_rate_realtime_loss_and_chat_figures(tmp_path):
    work = write_work(tmp_path, [
        k6("recovery", {"bench_latency": trend(70000, 70000, 70000), "x_submitted_epoch_ms": {"type": "gauge", "values": {"value": 1_000_000}},
                        "x_finished_epoch_ms": {"type": "gauge", "values": {"value": 1_070_000}}}),
        k6("text", {"bench_latency": trend(120000, 120000, 120000), "x_docs_done": counter(10), "x_docs_failed": counter(0)}),
        k6("conns-300", {"x_fanout_ms": trend(12, 40, 90, count=18000), "x_messages_lost": counter(0), "x_messages_expected": counter(18000),
                         "x_reconnects": counter(300), "x_reconnect_ms": trend(900, 2500, 3000), "ws_sessions": counter(600)}),
        k6("gateway-stream", {"bench_latency": trend(2100, 2300, 2500), "x_first_token_ms": trend(1000, 1050, 1100), "x_gateway_429": counter(4)}),
        k6("worker-bulk-r2", {"bench_latency": trend(8000, 15000, 16000, count=30), "x_workers_total_ms": {"type": "trend", "values": {"max": 30000, "avg": 30000}, "thresholds": {}}}),
    ], extra="scale=laptop\nkill_epoch_ms_recovery=1030000\nparse_replicas=2\nk6_exit_text=Succeeded\n")
    v = report.collect("jobs", work, tmp_path / "o.json")["variants"]
    assert v["recovery"]["derived"]["worker_kill_recovery_s"] == 40.0
    assert v["text"]["derived"] == {"docs_per_min_per_pod": 2.5, "docs_done": 10, "docs_failed": 0} and v["text"]["k6_exit"] == "Succeeded"
    rt = v["conns-300"]["derived"]
    assert rt["messages_lost"] == 0 and rt["messages_expected"] == 18000 and rt["reconnect_p95_ms"] == 2500 and v["conns-300"]["latency_ms"]["p95"] == 40
    assert v["gateway-stream"]["derived"] == {"first_token_p95_ms": 1050, "gateway_429": 4}
    assert v["worker-bulk-r2"]["derived"]["jobs_per_min"] == 60.0


def canned_result(scenario, variants):
    base = {"latency_ms": {"p50": 100, "p95": 200, "p99": 300, "avg": 100, "max": 400}, "operations": 10, "throughput_per_s": 5.0, "errors": 0,
            "duration_s": 60.0, "derived": {}, "k6_exit": "Succeeded", "replicas": None, "thresholds": {}, "extra_trends": {}}
    return {"scenario": scenario, "scale": "laptop", "started": "t0", "finished": "t1", "environment": ENV, "notes": {},
            "pods": {"aiplane/aiplane-retrieval-api-abc": {"cpu_m_avg": 400.0, "cpu_m_max": 950.0, "mem_mi_avg": 300.0, "mem_mi_max": 410.0, "samples": 20},
                     "aiplane/bench-k6": {"cpu_m_avg": 1000.0, "cpu_m_max": 2000.0, "mem_mi_avg": 100.0, "mem_mi_max": 100.0, "samples": 20}},
            "variants": {name: {**base, **override} for name, override in variants.items()}}


def test_skeleton_has_every_section_the_laptop_banner_and_no_invented_numbers():
    text = report.render({})
    assert list(report.TITLES) == ["retrieval", "jobs", "fairness", "realtime", "chat", "chat-e2e", "stub", "parsing", "scaling"]
    for scenario, title in report.TITLES.items():
        assert f"## {title}" in text
        section = text.split(f"## {title}", 1)[1].split("\n## ", 1)[0]
        if scenario in report.NOT_RUN:  # stated reason (pending decision / disk), never a bare "no result"
            assert report.NOT_RUN[scenario] in section and "No result yet" not in section
        else:
            assert f"No result yet: `bench/run.sh {scenario}`" in section
    assert set(report.NOT_RUN) == {"realtime", "parsing", "scaling"} and "bench/run.sh fairness" in text
    assert "Laptop scale" in text and "8 GB (the machine this was prepared on" in text
    assert "What was faked" in text and "Hardware and versions" in text and "Results against targets" in text


def test_report_states_the_memory_first_and_judges_results_against_targets():
    slow = {"latency_ms": {"p50": 300, "p95": 650, "p99": 900, "avg": 320, "max": 1200}}
    results = {
        "retrieval": canned_result("retrieval", {"c10000-vu5": {}, "c40000-vu40": slow}),
        "jobs": canned_result("jobs", {"submit": {}, "doc200": slow, "recovery": {"derived": {"worker_kill_recovery_s": 31.5}}}),
        "realtime": canned_result("realtime", {"conns-300": {"derived": {"messages_lost": 0, "messages_expected": 18000}},
                                               "conns-1000": {"derived": {"messages_lost": 7, "messages_expected": 60000}}}),
        "fairness": canned_result("fairness", {"fairness-on": {"latency_ms": {"p50": 5000, "p95": 6000, "p99": 6000, "avg": 5000, "max": 6000}},
                                               "fairness-off": {"latency_ms": {"p50": 50000, "p95": 60000, "p99": 60000, "avg": 50000, "max": 60000}}}),
    }
    text = report.render(results)
    assert text.index("Laptop scale") < text.index("Hardware and versions") and "8.0 GB" in text
    summary = text[text.index("## Results against targets"):text.index("## 1.")]
    assert "| retrieval | p95 < 500 ms | MISSED in c40000-vu40 |" in summary
    assert "| jobs | submit p95 < 300 ms | met in every variant |" in summary  # only the submit variant is judged
    assert "| realtime | 0 durable messages lost | MISSED in conns-1000 |" in summary
    assert "| chat | - | no result |" in summary
    assert "| c40000-vu40 | 300 | 650 | 900 | 5.00 | 0 | - | MISSED |" in text
    assert "worker kill recovery s 31.5" in text and "messages lost 7" in text
    assert "busiest by CPU: `aiplane/aiplane-retrieval-api-abc` (peak 950 m)" in text and "bench-k6` (peak" not in text
    assert "5000 ms with fairness on, 50000 ms with it off (10.0x)" in text


def test_latest_results_picks_the_newest_file_per_scenario_and_skips_other_json(tmp_path):
    for stamp, p95 in (("20261224T100000Z", 111), ("20261225T100000Z", 222)):
        (tmp_path / f"chat-{stamp}.json").write_text(json.dumps(canned_result("chat", {"turn": {"latency_ms": {"p95": p95}}})))
    (tmp_path / "notes-1.json").write_text(json.dumps({"scenario": "other"}))
    found = report.latest_results(tmp_path)
    assert list(found) == ["chat"] and found["chat"]["variants"]["turn"]["latency_ms"]["p95"] == 222


def test_command_line_collect_then_report(tmp_path):
    work = write_work(tmp_path, [])
    (work / "x.json").write_text(json.dumps(k6("c1-vu1", {"bench_latency": trend(10, 20, 30)})))
    out = tmp_path / "retrieval-20261225T100000Z.json"
    assert report.main(["collect", "retrieval", str(work), "-o", str(out)]) == 0
    assert report.main(["report", "--results", str(tmp_path), "-o", str(tmp_path / "REPORT.md")]) == 0
    assert "| c1-vu1 | 10 | 20 | 30 |" in (tmp_path / "REPORT.md").read_text()
