"""Bench results: `collect` folds one scenario's k6 outputs, pod samples and notes into a results JSON; `report` turns results into REPORT.md.

    python bench/report.py collect <scenario> <work dir> -o bench/results/<scenario>-<timestamp>.json     (bench/run.sh does this)
    python bench/report.py report [--results bench/results] [-o bench/REPORT.md]

The report reads only result files (each carries its environment), so it can be rebuilt offline. Scenarios without a result keep their section
with a note saying so. Judgements that need a human (the real bottleneck, what a cluster would do) are not computed: the report lists the
facts (busiest pod, limits of the setup) and the fixed list of what a laptop run cannot show.
"""
from __future__ import annotations

import argparse
import csv
import json
import platform
import re
import statistics
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ORDER = ["retrieval", "jobs", "fairness", "realtime", "chat", "chat-e2e", "parsing", "scaling", "stub"]
TITLES = {
    "retrieval": "1. Retrieval latency against corpus size and concurrency",
    "jobs": "2. Jobs: submit latency, one 200-page document, a 20-document upload, worker-kill recovery",
    "fairness": "3. Fairness: one tenant floods the bulk queue, another submits",
    "realtime": "4. Real-time: WebSocket fan-out, reconnect storm, no durable message lost",
    "chat": "5. Chat: first-token latency and throughput against the limiters",
    "chat-e2e": "5b. Chat: first token end to end (asker's Centrifugo channel) against the gateway's own first token",
    "stub": "8. Stub host alone: verify + principal + embedding, the stub's share of a search",
    "parsing": "6. Parsing pool: documents per minute per pod, behaviour at the limits",
    "scaling": "7. Scaling: retrieval, chat and workers at 1, 2, 4 replicas",
}
CANNOT = {
    "retrieval": "Absolute latency on another CPU, a real network, a real embedding model (the stub embeds in microseconds) or a corpus of real text. Only the shape of the curve and where the first pod saturates.",
    "jobs": "Throughput of real model calls (the stub answers at once or after a fixed delay), a real object store, cross-node Temporal behaviour. Recovery time here is the heartbeat timeout plus rescheduling on one node.",
    "fairness": "That the same settings protect tenants on a real Temporal cluster with many workers; here one worker pod and one Temporal pod decide the order.",
    "realtime": "Connection limits of Centrifugo behind a real load balancer, TLS cost, mobile networks. The publisher bypasses the bridge and NATS. k6 runs next to Centrifugo, so network latency is near zero.",
    "chat": "First-token latency of a real model: the stub sets it. aiplane's model client does not stream, so chat-api answers whole; the first token is measured at the gateway only.",
    "chat-e2e": "First-token latency of a real model. Known: the end-to-end first token is about 2 to 3 times the model delay because of the router call (T84, unfixed).",
    "stub": "Anything about aiplane: this is the fake host only. It bounds how much of scenario 1 is the stub.",
    "parsing": "OCR speed on production CPUs or amd64, Landlock (this kernel has none, only seccomp ran), and memory behaviour of real scans.",
    "scaling": "Linear scaling: replicas share one 8 GB VM and the same CPUs, so a flat or falling curve may be the laptop, not the code.",
}
FAKED = [
    "Host application: `deploy/stubhost` (tokens `bench-tNN-uM`, fixed principals, generated PDFs). No real identity provider.",
    "Model gateway: the same stub; replies are fixed text of a configured length after a configured delay; embeddings are hashed bag-of-words vectors (deterministic).",
    "Corpus: synthetic text from a 157-word vocabulary, 20 tenants, access lists of four kinds (tenant-wide 60%, one group 25%, two named users 10%, two groups 5%).",
    "Temporal 1.33 on PostgreSQL, one pod; PostgreSQL, Valkey, NATS, Centrifugo, MinIO one pod each, in the same VM as the workload.",
    "Load generator: k6 in a pod of the same cluster, so Service load balancing is real and the network is the node's.",
    "Real-time publishing goes through the Centrifugo HTTP API (k6 cannot speak NATS), so the bridge is not on the measured path.",
]
NOT_RUN = {  # scenario -> why it has no result in the last full run (kept in the report instead of "no result yet")
    "realtime": "PENDING DECISION. Not run: it depends on a user decision about how the bridge replicas are deployed. The runner (`bench/run.sh realtime`, `bench/k6/4-realtime.js`) is ready and unchanged.",
    "parsing": "NOT RUN: disk. The parse image (2.4 GB) needs 16 GB free to build and the host had 9 GB. The node holds an image from 2026-12-24 that predates the current main; it was used by the jobs scenario only, and is not a valid subject for a memory measurement of the current code.",
    "scaling": "NOT RUN: disk. Started, then stopped by hand when free host disk fell under the 5 GB floor (it fell from 8.6 GB to 2.9 GB during the jobs, fairness and scaling runs; cause not identified). No replica step produced a result.",
}
NOTES = {  # facts read from the job states and logs of the 2026-12-26 run, printed under the scenario's table
    "jobs": "FAILED variants: `doc200` and `bulk20` ended in job state `failed`: every item (`pdf-200`, `pdf-10` to `pdf-29`) with `ParseLimitExceeded: parsing needed more than 1073741824 bytes of memory` (`config.parseMemoryMib` 1024 in `values-laptop.yaml`; the parse pod peaked at 936 MiB). The latency shown is the time to that failed end state, not a processing time. Parse ran on the parse image of 2026-12-24 (see Setup). Not fixed. `recovery`: the job completed after the bulk worker was deleted with grace 0; 377.8 s from the kill to completion (the model call lasts 60 s, the heartbeat timeout is 15 s).",
    "fairness": "Read with care: with fairness off the 40-job flood finished in 12 s, before the small tenant started (at 15 s), so that run had no contention and the two medians are not a comparison. With fairness on (cap 4 per tenant) the flood took 278 s and the small tenant still finished each job in about its unloaded time (3.1 s). `ops/s` here counts k6 iterations (2), not jobs.",
    "chat": "`turn-gateway-429`: 375 of 501 turns failed (the gateway answers 429 and the turn is not retried; the threshold `bench_failed < 5%` crossed, as expected for a limiter test). `turn-aiplane-limit`: no errors, p99 14.7 s against p95 3.3 s. Each turn costs 3.1 to 3.4 s for a 1 s model delay (T84).",
    "chat-e2e": "3 VUs (users `u1` to `u3` of tenants `t1` to `t3`), 40 tokens, model delay 1 s on chat completions only. First token on the asker's channel: p50 2249 ms, p95 2410 ms. Gateway's own first token: p50 1002 ms. Overhead p50 1246 ms. Last delta p50 3060 ms.",
    "retrieval": "`failed` k6 exits are crossed thresholds (p95 > 500 ms), not errors: no request failed. The HPA scaled retrieval-api to 3 pods during the runs.",
}
TARGETS = {  # scenario -> (text, variant filter, check over a variant)
    "retrieval": ("p95 < 500 ms", lambda name: True, lambda v: (v["latency_ms"]["p95"] or 1e9) < 500),
    "jobs": ("submit p95 < 300 ms", lambda name: name == "submit", lambda v: (v["latency_ms"]["p95"] or 1e9) < 300),
    "realtime": ("0 durable messages lost", lambda name: True, lambda v: v["derived"].get("messages_lost") == 0),
}


# ------------------------------------------------------------------ collect

def _unit(value: str, units: dict[str, float]) -> float:
    m = re.fullmatch(r"([\d.]+)([A-Za-z]*)", value.strip())
    return float(m.group(1)) * units[m.group(2)]


CPU_MILLI = {"": 1000.0, "m": 1.0, "n": 1e-6, "u": 1e-3}
MEM_MI = {"Ki": 1 / 1024, "Mi": 1.0, "Gi": 1024.0, "K": 1000 / 1048576, "M": 1e6 / 1048576, "G": 1e9 / 1048576, "": 1 / 1048576}


def pod_usage(csv_path: Path) -> dict[str, dict[str, float]]:
    """Per pod: average and peak CPU (millicores) and memory (MiB) over all samples of `kubectl top`."""
    cpu: dict[str, list[float]] = {}
    mem: dict[str, list[float]] = {}
    with csv_path.open() as f:
        for row in csv.DictReader(f):
            try:
                sample = _unit(row["cpu"], CPU_MILLI), _unit(row["memory"], MEM_MI)
            except (KeyError, ValueError, AttributeError):
                continue  # a torn line at the end of a killed sampler
            cpu.setdefault(row["pod"], []).append(sample[0])
            mem.setdefault(row["pod"], []).append(sample[1])
    return {pod: {"cpu_m_avg": round(statistics.fmean(c), 1), "cpu_m_max": max(c), "mem_mi_avg": round(statistics.fmean(mem[pod]), 1),
                  "mem_mi_max": max(mem[pod]), "samples": len(c)} for pod, c in sorted(cpu.items())}


def _values(metrics: dict, name: str) -> dict:
    return metrics.get(name, {}).get("values", {})


def summarise_variant(k6: dict, extra: dict[str, str]) -> dict:
    metrics, seconds = k6["metrics"], k6["duration_ms"] / 1000
    primary = _values(metrics, "bench_latency") or _values(metrics, "x_fanout_ms")
    ops = primary.get("count") or _values(metrics, "iterations").get("count", 0)
    errors = int(_values(metrics, "bench_errors").get("count", 0))
    variant = k6.get("variant", "main")
    derived: dict = {}
    if "x_messages_lost" in metrics:
        derived |= {"messages_lost": int(_values(metrics, "x_messages_lost").get("count", 0)),
                    "messages_expected": int(_values(metrics, "x_messages_expected").get("count", 0)),
                    "reconnects": int(_values(metrics, "x_reconnects").get("count", 0)),
                    "reconnect_p95_ms": _values(metrics, "x_reconnect_ms").get("p(95)"),
                    "recovered_age_p95_ms": _values(metrics, "x_recovered_age_ms").get("p(95)"),
                    "connections": int(_values(metrics, "ws_sessions").get("count", 0))}
    if "x_submitted_epoch_ms" in metrics and f"kill_epoch_ms_{variant}" in extra:
        derived["worker_kill_recovery_s"] = round((_values(metrics, "x_finished_epoch_ms")["value"] - float(extra[f"kill_epoch_ms_{variant}"])) / 1000, 1)
    if "x_docs_done" in metrics and primary.get("avg"):
        pods = float(extra.get("parse_replicas", 1))
        derived["docs_per_min_per_pod"] = round(_values(metrics, "x_docs_done")["count"] / (primary["avg"] / 60000) / pods, 2)
        derived["docs_done"], derived["docs_failed"] = int(_values(metrics, "x_docs_done")["count"]), int(_values(metrics, "x_docs_failed").get("count", 0))
    if "x_workers_total_ms" in metrics:
        derived["jobs_per_min"] = round(primary.get("count", 0) / (_values(metrics, "x_workers_total_ms")["max"] / 60000), 1)
    if "x_first_token_ms" in metrics:
        derived["first_token_p95_ms"] = _values(metrics, "x_first_token_ms").get("p(95)")
        derived["gateway_429"] = int(_values(metrics, "x_gateway_429").get("count", 0))
    return {
        "latency_ms": {k: primary.get(src) for k, src in (("p50", "p(50)"), ("p95", "p(95)"), ("p99", "p(99)"), ("avg", "avg"), ("max", "max"))},
        "operations": int(ops), "throughput_per_s": round(ops / seconds, 2) if seconds else None, "errors": errors, "duration_s": round(seconds, 1),
        "derived": derived, "k6_exit": extra.get(f"k6_exit_{variant}"), "replicas": extra.get(f"replicas_{variant}"),
        "thresholds": {f"{m}: {t}": ok for m, v in metrics.items() for t, ok in v.get("thresholds", {}).items()},
        "extra_trends": {n: {k: v for k, v in m["values"].items() if k in ("p(50)", "p(95)", "p(99)", "avg", "max")}
                         for n, m in metrics.items() if m["type"] == "trend" and n.startswith(("x_", "bench_")) and n != "bench_latency"},
    }


def _server_version() -> str:
    try:
        out = subprocess.run(["kubectl", "--context", "kind-aiplane-local", "version", "-o", "json"], capture_output=True, text=True, timeout=20, check=False).stdout
        return json.loads(out).get("serverVersion", {}).get("gitVersion", "unknown")
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return "unknown"


def environment() -> dict:
    def run(*cmd: str) -> str:
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=20, check=False).stdout.strip()
        except (OSError, subprocess.TimeoutExpired):
            return "unknown"

    docker_bytes = run("docker", "info", "--format", "{{.MemTotal}}")
    return {
        "host": f"{platform.system()} {platform.machine()}", "python": platform.python_version(),
        "docker_memory_gb": round(int(docker_bytes) / 2**30, 1) if docker_bytes.isdigit() else None,
        "docker_cpus": run("docker", "info", "--format", "{{.NCPU}}"),
        "k6": run("k6", "version").splitlines()[0] if run("k6", "version") else "unknown",
        "kubernetes": _server_version(),
        "helm_release": run("helm", "--kube-context", "kind-aiplane-local", "list", "-n", "aiplane", "-o", "json"),
    }


def collect(scenario: str, work: Path, out: Path) -> dict:
    extra = dict(line.split("=", 1) for line in (work / "extra.env").read_text().splitlines() if "=" in line)
    variants = {}
    for path in sorted(work.glob("*.json")):
        k6 = json.loads(path.read_text())
        variants[k6.get("variant", path.stem)] = summarise_variant(k6, extra)
    result = {"scenario": scenario, "scale": extra.get("scale", "unknown"), "started": extra.get("started"), "finished": extra.get("finished"),
              "variants": variants, "pods": pod_usage(work / "pods.csv") if (work / "pods.csv").exists() else {},
              "notes": {k: v for k, v in extra.items() if k.startswith(("parse_", "kill_", "k6_exit"))}, "environment": environment()}
    out.write_text(json.dumps(result, indent=1))
    print(f"wrote {out}")
    return result


# ------------------------------------------------------------------ report

def _fmt(x, digits: int = 0) -> str:
    return "-" if x is None else f"{x:.{digits}f}"


def busiest(pods: dict) -> str:
    own = {p: u for p, u in pods.items() if "bench-k6" not in p}
    if not own:
        return "no pod samples"
    cpu, mem = max(own, key=lambda p: own[p]["cpu_m_max"]), max(own, key=lambda p: own[p]["mem_mi_max"])
    return f"busiest by CPU: `{cpu}` (peak {own[cpu]['cpu_m_max']:.0f} m); highest memory: `{mem}` (peak {own[mem]['mem_mi_max']:.0f} MiB)"


def section(scenario: str, result: dict | None) -> list[str]:
    lines = [f"## {TITLES[scenario]}", ""]
    if result is None:
        return lines + [NOT_RUN.get(scenario) or f"No result yet: `bench/run.sh {scenario}`.", "", f"Cannot be concluded from a laptop: {CANNOT[scenario]}", ""]
    target = TARGETS.get(scenario)
    lines += [f"Scale `{result['scale']}`, run {result['started']} to {result['finished']}. Target: {target[0] if target else 'none stated (measured only)'}.", "",
              "| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |", "| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |"]
    for name, v in result["variants"].items():
        verdict = "-" if not target or not target[1](name) else ("met" if target[2](v) else "MISSED")
        details = ", ".join(f"{k.replace('_', ' ')} {_fmt(x, 1) if isinstance(x, float) else x}" for k, x in v["derived"].items() if x is not None)
        lines.append(f"| {name} | {_fmt(v['latency_ms']['p50'])} | {_fmt(v['latency_ms']['p95'])} | {_fmt(v['latency_ms']['p99'])} | "
                     f"{_fmt(v['throughput_per_s'], 2)} | {v['errors']} | {details or '-'} | {verdict} |")
    lines += ["", "CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):", "",
              "| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |", "| --- | ---: | ---: | ---: | ---: |"]
    grouped: dict[str, dict] = {}  # pods are replaced by the baseline restores between variants: one row per workload, highest value of any of its pods
    for pod, u in result["pods"].items():
        g = grouped.setdefault(re.sub(r"-[a-z0-9]{6,10}-[a-z0-9]{5}$", "", pod), {"cpu_m_avg": 0, "cpu_m_max": 0, "mem_mi_avg": 0, "mem_mi_max": 0})
        for k in g:
            g[k] = max(g[k], u[k])
    lines += [f"| {pod} | {u['cpu_m_avg']:.0f} | {u['cpu_m_max']:.0f} | {u['mem_mi_avg']:.0f} | {u['mem_mi_max']:.0f} |"
              for pod, u in grouped.items() if u["cpu_m_max"] >= 20 or u["mem_mi_max"] >= 300]
    lines += ["", f"Bottleneck evidence: {busiest(result['pods'])}. Naming the bottleneck is a reading of this table and the variant rows, not computed.", ""]
    if scenario == "fairness" and {"fairness-on", "fairness-off"} <= set(result["variants"]):
        on, off = (result["variants"][k]["latency_ms"]["p50"] for k in ("fairness-on", "fairness-off"))
        lines += [f"Small tenant, median delay: {_fmt(on)} ms with fairness on, {_fmt(off)} ms with it off ({_fmt(off / on, 1) if on else '-'}x).", ""]
    if scenario in NOTES:
        lines += [NOTES[scenario], ""]
    lines += [f"Cannot be concluded from a laptop: {CANNOT[scenario]}", ""]
    return lines


def render(results: dict[str, dict]) -> str:
    env = next((r["environment"] for r in results.values() if r.get("environment")), {})
    memory = env.get("docker_memory_gb")
    amount = f"{memory} GB" if memory is not None else "8 GB (the machine this was prepared on; no run has measured it yet)"
    banner = (f"> **Laptop scale.** The Docker VM has {amount} of memory (a full-scale run wants 12 GB or more), so the corpus, connection counts, "
              "replica counts and load are scaled down (`BENCH_SCALE=laptop`, `bench/README.md`) until no pod is evicted. "
              "Read every number as a property of this setup, not as capacity of the product.")
    header = HERE / "report-header.md"
    out = ["# aiplane benchmark report", "", *([header.read_text().rstrip(), ""] if header.exists() else []), banner, "",
           "## Hardware and versions", "", *([f"- {'k6 on the host (not used; k6 ran in a pod)' if k == 'k6' else k.replace('_', ' ')}: {v}" for k, v in env.items() if k != "helm_release" and v is not None] or ["No run yet."]), ""]
    release = env.get("helm_release")
    if release:
        out += [f"- helm release: `{release}`", ""]
    out += ["## What was faked", "", *[f"- {item}" for item in FAKED], ""]
    summary = ["## Results against targets", "", "| scenario | target | verdict |", "| --- | --- | --- |"]
    for name in ORDER:
        target, result = TARGETS.get(name), results.get(name)
        if result is None:
            verdict = "pending decision" if name == "realtime" else "not run: disk" if name in ("parsing", "scaling") else "no result"
        elif target is None:
            verdict = "measured, no target stated"
        else:
            checked = [target[2](v) for n, v in result["variants"].items() if target[1](n)]
            verdict = "met in every variant" if checked and all(checked) else "MISSED in " + ", ".join(
                n for n, v in result["variants"].items() if target[1](n) and not target[2](v)) if checked else "no matching variant"
        summary.append(f"| {name} | {target[0] if target else '-'} | {verdict} |")
    out += summary + [""]
    for name in ORDER:
        out += section(name, results.get(name))
    return "\n".join(out).rstrip() + "\n"


def latest_results(directory: Path) -> dict[str, dict]:
    found: dict[str, dict] = {}
    for path in sorted(directory.glob("*-*.json")):  # timestamps sort as text, the last file of a scenario wins
        data = json.loads(path.read_text())
        if data.get("scenario") in ORDER:
            found[data["scenario"]] = data
    return found


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="command", required=True)
    c = sub.add_parser("collect")
    c.add_argument("scenario", choices=ORDER)
    c.add_argument("work", type=Path)
    c.add_argument("-o", "--out", type=Path, required=True)
    r = sub.add_parser("report")
    r.add_argument("--results", type=Path, default=HERE / "results")
    r.add_argument("-o", "--out", type=Path, default=HERE / "REPORT.md")
    args = ap.parse_args(argv)
    if args.command == "collect":
        collect(args.scenario, args.work, args.out)
    else:
        args.out.write_text(render(latest_results(args.results)))
        print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
