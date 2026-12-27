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
| sources | [sources-2026-12-27.md](sources-2026-12-27.md) | not certified | 50 / 0 / 18 | F document-pipeline | deployed | on | 42 / 0 / 26 |
| sources upgrade (v0.2.0 to head) | [sources-upgrade-2026-12-27.md](sources-upgrade-2026-12-27.md) | certified | 1 / 0 / 0 | F document-pipeline | deployed | n/a | n/a |


The sources row is 2026-12-27, head 82ebd51 images, every pod's image digest checked against the fresh build by `deploy/local/verify-images.sh` (the other rows were run before that check existed). Not run: the parsing suite (`parse_checks.sh`: the Docker Desktop kernel has no Landlock, BACKLOG T112; CI only); real-time (waits on a decision about the bridge).
Findings: `docs/BACKLOG.md` T93 to T97. The reports hold check names and reasons only: no tokens, credentials or configuration values.
