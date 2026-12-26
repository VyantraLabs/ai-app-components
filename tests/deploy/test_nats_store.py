"""NATS keeps the JetStream stream of final job events on disk; that disk must outlive the NATS pod (docs/REALTIME.md)."""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_the_local_nats_stores_jetstream_on_a_claim_that_survives_a_pod_restart():
    docs = yaml.safe_load_all((ROOT / "deploy/local/deps/nats.yaml").read_text())
    workload = next(d for d in docs if d["kind"] == "StatefulSet")
    container = workload["spec"]["template"]["spec"]["containers"][0]
    args = container["args"]
    store = args[args.index("-sd") + 1]
    mounts = {m["mountPath"]: m["name"] for m in container["volumeMounts"]}
    claims = {c["metadata"]["name"] for c in workload["spec"]["volumeClaimTemplates"]}
    assert "-js" in args and mounts[store] in claims


def test_the_compose_nats_stores_jetstream_on_a_named_volume():
    compose = yaml.safe_load((ROOT / "deploy/compose/docker-compose.yml").read_text())
    nats = compose["services"]["nats"]
    command = nats["command"]
    store = command[command.index("-sd") + 1]
    volume = next(v.split(":")[0] for v in nats["volumes"] if v.split(":")[1] == store)
    assert volume in compose["volumes"]
