# Shape smoke tests (kind-aiplane-local)

One script per shape: `shape-a.sh` (retrieval-only), `shape-b.sh` (durable-jobs, kills the worker mid-run), `shape-c.sh` (realtime),
`shape-d.sh` (connectors-library). Each is re-runnable and runs alone (install one shape at a time, 8 GB of RAM): it removes what a
failed run left, creates the namespace `aiplane-shape-<x>` and, for A and B, the database `aiplane_shape_<x>`, installs with
`--wait`, prints `TIME_TO_READY_S`, the env names and egress ports the shape really has, runs the smoke, uninstalls, deletes the
namespace and the database and prints what is left. Dependencies the shape must not need are scaled to 0 in `aiplane-deps` for the
whole run and restored on exit (also on failure).

Needs `deploy/local/build-images.sh slim` and `... stubhost` first. The five service roles (`aiplane_owner`, `_retrieval`, `_job`,
`_worker`, `_chat`, `_parse`) are cluster-wide in PostgreSQL: `lib.sh ensure_roles` creates them once, idempotently, with the
runbook's attributes (`LOGIN NOSUPERUSER NOBYPASSRLS`), password `<role>-dev`. The migrate Job does not create roles.

| script | what it proves |
| --- | --- |
| `smoke_a.py`, `ingest.py` | chunks indexed through `RetrievalService` from the stub host's documents; alice sees `salaries`, bob does not, a globex user sees nothing of acme |
| `smoke_b.py` | translation job through the job API, the bulk worker pod is SIGKILLed while its model call runs, the same job id finishes on the new pod; Temporal history shows both attempts |
| `smoke_c.py` | tokens from `RealtimeTokenIssuer`, WebSocket subscribe, NATS event -> bridge -> Centrifugo, drop, publish, recover the missed messages |
| `connector_demo.py` | `examples/connector-harness/app.py` in the worker image (Job, ConfigMap-mounted): one call, one audit record |

Limits: the stub gateway answers with a fixed string and hashed bag-of-words embeddings; the parse sandbox (Landlock) is not
available on this kernel, so `ingest.py` parses markdown in-process; markdown only was indexed, no docx/pptx parse in a pod.
