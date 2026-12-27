# Certification report: observability

Run notes: `deploy/local/certify/observability.sh` on kind-aiplane-local, 2026-12-27, chaos hook on, source commit 465598e with images rebuilt from it (label `org.aiplane.git-sha` = HEAD, not dirty) and every pod's image digest checked by `deploy/local/verify-images.sh` before the suite (0 stale). The one failure is the bus-outage check: `kubectl scale deployment/nats` failed because NATS is a StatefulSet here and `certify/observability.local.yaml` names `deployment/nats` (BACKLOG T119): the check never ran, so T91 stays open. The metric attribute check (T89) and the log tenant check (T90) now pass, as do both isolation checks (second tenant `globex`). The collector received 252 spans and 28 metric points, refused none. Chaos-off run: 4 passed, 0 failed, 3 not certified.

- Verdict: **failed**
- Dated: 2026-12-27T09:38:42+00:00
- aiplane version (suite): 0.1.0
- Deployed version: not stated
- Shape: E chat + telemetry (kind-aiplane-local)
- URL: http://127.0.0.1:18190
- passed 6, failed 1, not certified 0

## functional

| check | outcome | reason |
| --- | --- | --- |
| test_a_denied_request_is_one_audit_event_per_action_with_the_ids_and_no_content | passed |  |
| test_healthz_reports_a_version | passed |  |
| test_an_incoming_traceparent_is_continued_and_metrics_carry_no_ids | passed |  |
| test_pod_logs_are_json_lines_with_tenant_and_correlation_id | passed |  |

## isolation

| check | outcome | reason |
| --- | --- | --- |
| test_another_tenants_audit_consumer_receives_nothing_of_this_tenants_actions | passed |  |
| test_another_tenants_logs_and_telemetry_carry_nothing_of_this_tenants_requests | passed |  |

## resilience

| check | outcome | reason |
| --- | --- | --- |
| test_requests_succeed_with_the_bus_down_and_the_loss_is_counted | failed | subprocess.CalledProcessError: Command '['kubectl', '--context', 'kind-aiplane-local', '-n', 'aiplane-deps', 'scale', 'deployment/nats', '--replicas=0']' returned non-zero exit status 1. |

