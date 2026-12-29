# Certification reports

Cluster runs of the black-box suites (`python -m aiplane.certify`) on kind (`kind-aiplane-local`), 2026-12-26, source commit cf77cea (images rebuilt from it). Each report is the chaos-on run (the certification run). The scripts then run once more with the chaos hook off; those runs are not kept here (only the counts below). The upgrade hook is not configured in these runs (`upgrade.sh` owns it), so every component with an upgrade check is at best "not certified".

| component | report | verdict | passed / failed / not certified | shape | mode | chaos | chaos-off run (p/f/nc) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| retrieval | [retrieval-2026-12-26.md](retrieval-2026-12-26.md) | not certified | 46 / 0 / 1 | A retrieval-only | deployed | on | 44 / 0 / 3 |
| jobs | [jobs-2026-12-26.md](jobs-2026-12-26.md) | failed | 67 / 1 / 5 | B durable-jobs | deployed | on | 52 / 0 / 21 |
| agents (chat) | [agents-2026-12-26.md](agents-2026-12-26.md) | not certified | 49 / 0 / 3 | E chat | deployed | on | 41 / 0 / 11 |
| connectors | [connectors-2026-12-26.md](connectors-2026-12-26.md) | failed | 61 / 2 / 5 | connectors (job-api, no worker) | deployed + library | on | 17 / 51 / 0 (job API not answering, see BACKLOG T94) |
| speech | [speech-2026-12-26.md](speech-2026-12-26.md) | not certified | 42 / 0 / 5 | B durable-jobs with the transcript route | deployed + library | on | 39 / 0 / 8 |
| observability | [observability-2026-12-26.md](observability-2026-12-26.md) | failed | 4 / 3 / 0 | E chat + telemetry | deployed | on | 3 / 1 / 3 |
| retrieval (re-run) | [retrieval-2026-12-27.md](retrieval-2026-12-27.md) | not certified | 46 / 0 / 1 | A retrieval-only | deployed | on | 44 / 0 / 3 |
| jobs (re-run) | [jobs-2026-12-27.md](jobs-2026-12-27.md) | not certified | 68 / 0 / 5 | B durable-jobs | deployed | on | 52 / 0 / 21 |
| agents (chat, re-run) | [agents-2026-12-27.md](agents-2026-12-27.md) | not certified | 49 / 0 / 3 | E chat | deployed | on | 41 / 0 / 11 |
| connectors (re-run) | [connectors-2026-12-27.md](connectors-2026-12-27.md) | not certified | 63 / 0 / 5 | connectors (job-api, no worker) | deployed + library | on | 60 / 0 / 8 |
| speech (re-run) | [speech-2026-12-27.md](speech-2026-12-27.md) | not certified | 42 / 0 / 5 | B durable-jobs with the transcript route | deployed + library | on | 39 / 0 / 8 |
| observability (re-run) | [observability-2026-12-27.md](observability-2026-12-27.md) | failed | 6 / 1 / 0 | E chat + telemetry | deployed | on | 4 / 0 / 3 |
| realtime (JetStream) | [realtime-2026-12-27.md](realtime-2026-12-27.md) | not certified | 44 / 0 / 1 | C realtime | deployed | on | 32 / 2 / 11 (ordering checks, BACKLOG T120) |
| realtime (core mode) | [realtime-core-2026-12-27.md](realtime-core-2026-12-27.md) | not certified | 42 / 0 / 3 | C realtime, `eventsDurability=core` | deployed | on | n/a |
| sources | [sources-2026-12-27.md](sources-2026-12-27.md) | not certified | 50 / 0 / 18 | F document-pipeline | deployed | on | 42 / 0 / 26 |
| sources upgrade (v0.2.0 to head) | [sources-upgrade-2026-12-27.md](sources-upgrade-2026-12-27.md) | certified | 1 / 0 / 0 | F document-pipeline | deployed | n/a | n/a |


The sources row is 2026-12-27, head 82ebd51 images, every pod's image digest checked against the fresh build by `deploy/local/verify-images.sh` (the other rows were run before that check existed). Not run: the parsing suite (`parse_checks.sh`: the Docker Desktop kernel has no Landlock, BACKLOG T112; CI only).
Findings: `docs/dev/BACKLOG.md` T93 to T97. The reports hold check names and reasons only: no tokens, credentials or configuration values.

The `-2026-12-27` rows marked re-run, and both realtime rows, are the full re-certification of 2026-12-27 on head 465598e: images rebuilt from it (`org.aiplane.git-sha` = HEAD, not dirty), every pod's image digest checked by `deploy/local/verify-images.sh` after each shape install (0 stale in every install, the realtime core-mode upgrade and the bench shape included), chaos hook on. Compared with 2026-12-26: jobs no longer fails (68 / 0 / 5), connectors no longer fails (63 / 0 / 5; the call ledger checks ran), observability's metric attribute and log tenant checks pass (T89, T90) and only the bus-outage check fails (a chaos target in the config names `deployment/nats`, NATS is a StatefulSet: T119). Realtime has its first report: not certified, 44 passed, 0 failed, the one open check is the upgrade hook. Not run: parsing and sources (see `sources-2026-12-27.md`, BACKLOG T112). Findings: BACKLOG T119 to T126.
