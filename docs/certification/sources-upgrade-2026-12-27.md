# Certification report: sources

Run notes: `deploy/local/certify/upgrade.sh sources` on kind-aiplane-local, 2026-12-27. Old side: chart and images built from tag v0.2.0 (`aiplane-*:v0.2.0`, six images checked by `verify-images.sh`, all OK); new side: working tree, images `:local` from head. The check ingests documents with access rules on v0.2.0, upgrades in place, and finds them again with the same access rules. 1 passed, 0 failed, 0 not certified.

- Verdict: **certified**
- Dated: 2026-12-27T08:53:06+00:00
- aiplane version (suite): 0.1.0
- Deployed version: not stated
- Shape: F document-pipeline (kind-aiplane-local)
- URL: http://127.0.0.1:18081
- passed 1, failed 0, not certified 0

## upgrade

| check | outcome | reason |
| --- | --- | --- |
| test_ingested_documents_and_their_access_rules_survive_an_upgrade | passed |  |

