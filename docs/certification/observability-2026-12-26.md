# Certification report: observability

- Verdict: **failed**
- Dated: 2026-12-26T20:46:13+00:00
- aiplane version (suite): 0.1.0
- Deployed version: not stated
- Shape: E chat + telemetry (kind-aiplane-local)
- URL: http://127.0.0.1:18190
- passed 4, failed 3, not certified 0

## functional

| check | outcome | reason |
| --- | --- | --- |
| test_a_denied_request_is_one_audit_event_per_action_with_the_ids_and_no_content | passed |  |
| test_healthz_reports_a_version | passed |  |
| test_an_incoming_traceparent_is_continued_and_metrics_carry_no_ids | failed | metric attributes outside the closed set: ['network.protocol.version', 'url.scheme'] |
| test_pod_logs_are_json_lines_with_tenant_and_correlation_id | failed | a log line carries another correlation id or tenant |

## isolation

| check | outcome | reason |
| --- | --- | --- |
| test_another_tenants_audit_consumer_receives_nothing_of_this_tenants_actions | passed |  |
| test_another_tenants_logs_and_telemetry_carry_nothing_of_this_tenants_requests | passed |  |

## resilience

| check | outcome | reason |
| --- | --- | --- |
| test_requests_succeed_with_the_bus_down_and_the_loss_is_counted | failed | subprocess.CalledProcessError: Command '['kubectl', '--context', 'kind-aiplane-local', '-n', 'aiplane-deps', 'scale', 'deployment/nats', '--replicas=0']' returned non-zero exit status 1. |

