# Certification report: connectors

Run notes: `deploy/local/certify/connectors.sh` on kind-aiplane-local, 2026-12-27, chaos hook on, source commit 465598e with images rebuilt from it (label `org.aiplane.git-sha` = HEAD, not dirty) and every pod's image digest checked by `deploy/local/verify-images.sh` before the suite (0 stale). The connector call ledger (`options.call_rows`: intents, outcomes, audit rows) was read after each kill and PostgreSQL restart: no duplicates, no open intent. Chaos-off run: 60 passed, 0 failed, 8 not certified.

- Verdict: **not certified**
- Dated: 2026-12-27T09:34:53+00:00
- aiplane version (suite): 0.1.0
- Deployed version: not stated
- Shape: connectors (job-api with connector routes, no worker; kind-aiplane-local)
- URL: http://127.0.0.1:18081
- passed 63, failed 0, not certified 5

## functional

| check | outcome | reason |
| --- | --- | --- |
| test_the_job_api_is_ready | passed |  |
| test_every_connector_route_needs_a_signed_in_user[none] | passed |  |
| test_every_connector_route_needs_a_signed_in_user[empty] | passed |  |
| test_every_connector_route_needs_a_signed_in_user[bearer-only] | passed |  |
| test_every_connector_route_needs_a_signed_in_user[basic] | passed |  |
| test_every_connector_route_needs_a_signed_in_user[unknown] | passed |  |
| test_authorization_route_is_post_only | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[not json] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[json array] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[empty object] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[no code] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[no state] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[extra field] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[empty strings] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[numbers] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[state too long] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[code too long] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[body over the cap] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[unknown state] | passed |  |
| test_authorization_route_refuses_a_bad_request_with_one_fixed_answer[state shaped like a real one] | passed |  |
| test_sources_refuse_kinds_that_are_not_offered[upload-uploads cannot be registered here] | passed |  |
| test_sources_refuse_kinds_that_are_not_offered[storage-storage sources have no adapter] | passed |  |
| test_sources_refuse_modes_and_kinds_the_deployment_does_not_support | passed |  |
| test_assigned_access_needs_a_source_administrator | passed |  |
| test_source_body_is_validated[body0] | passed |  |
| test_source_body_is_validated[body1] | passed |  |
| test_source_body_is_validated[body2] | passed |  |
| test_source_body_is_validated[body3] | passed |  |
| test_source_body_is_validated[body4] | passed |  |
| test_source_body_is_validated[body5] | passed |  |
| test_source_body_is_validated[body6] | passed |  |
| test_source_body_is_validated[body7] | passed |  |
| test_source_body_is_validated[body8] | passed |  |
| test_a_malformed_connector_uri_is_a_422 | passed |  |
| test_an_unknown_source_is_404_on_every_route | passed |  |
| test_a_link_needs_a_known_connection_and_a_supported_host | passed |  |
| test_registering_a_connector_item_gives_one_of_the_documented_answers | passed | answered 403 (refused) |
| test_a_registered_source_can_be_read_synced_frozen_and_registered_again | not certified | registration answered 403: a success needs a connector upstream the job API can reach (https, public address); not reachable here |
| test_a_valid_authorization_completes_with_204 | not certified | completing an authorisation needs an auth_code connector, a writable secret store and a token endpoint the job API can reach; the 204 path is exercised only in library tests (tests/services/test_svc_authorization_api.py) |
| test_library_conformance_kit_finds_nothing_wrong | passed |  |
| test_library_one_call_returns_a_result_and_exactly_one_audit_record | passed |  |
| test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record[401] | passed |  |
| test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record[403] | passed |  |
| test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record[404] | passed |  |
| test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record[429] | passed |  |
| test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record[500] | passed |  |
| test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record[503] | passed |  |
| test_library_a_timeout_and_a_network_failure_are_mapped_and_audited | passed |  |
| test_library_a_denied_call_makes_no_upstream_request_and_is_audited_once_each | passed |  |
| test_library_the_rate_limit_is_enforced_per_connection_and_recovers | passed |  |
| test_library_the_circuit_opens_after_consecutive_failures_and_closes_after_a_good_probe | passed |  |
| test_library_an_oversize_or_non_json_answer_never_leaks_its_body | passed |  |

## isolation

| check | outcome | reason |
| --- | --- | --- |
| test_another_tenants_connection_looks_exactly_like_one_that_does_not_exist | passed | tenant B: 422 like an unknown id; the owner: 403 |
| test_the_other_tenant_can_use_its_own_connection | passed |  |
| test_a_member_is_refused_assigned_access_before_any_connector_call | passed |  |
| test_sources_are_visible_to_their_owner_only | not certified | no source to look for: registration answered 403 (needs a reachable upstream) |
| test_a_state_issued_to_someone_else_is_refused_like_garbage | passed |  |
| test_credentials_and_tokens_never_appear_in_any_response | passed |  |
| test_credentials_and_tokens_never_appear_in_the_pod_logs | passed |  |
| test_library_a_tenant_cannot_use_another_tenants_connection_and_cannot_tell_it_exists | passed |  |
| test_library_each_callers_credential_goes_only_in_their_own_calls_and_only_in_the_authorization_header | passed |  |
| test_library_roles_gate_a_connection_inside_a_tenant | passed |  |
| test_library_credentials_never_reach_results_audit_exceptions_or_logs | passed |  |

## resilience

| check | outcome | reason |
| --- | --- | --- |
| test_killing_the_job_api_pod_mid_requests_recovers_without_duplicates | passed | 117 requests: 101 answered, 0 refused 503 (no call, no intent), 16 failed cleanly; 101 audit rows (no duplicates); 101 intents, 101 outcomes, 0 open; 7s from the disturbance to stable again |
| test_restarting_postgresql_recovers_with_approvals_connections_and_audit_in_place | passed | 23 requests: 22 answered, 0 refused 503 (no call, no intent), 1 failed cleanly; 20 audit rows (no duplicates); 22 intents, 22 outcomes, 0 open; 4s from the disturbance to stable again |
| test_restarting_the_secret_store_recovers | not certified | no chaos target 'vault' configured |

## upgrade

| check | outcome | reason |
| --- | --- | --- |
| test_connections_approvals_and_audit_survive_an_upgrade | not certified | no upgrade hook configured (prepare_old) |

## individual

| check | outcome | reason |
| --- | --- | --- |
| test_readiness_depends_on_nothing_but_the_job_apis_own_stores | passed |  |

## Not certified (never counted as passed)

- test_a_registered_source_can_be_read_synced_frozen_and_registered_again: registration answered 403: a success needs a connector upstream the job API can reach (https, public address); not reachable here
- test_a_valid_authorization_completes_with_204: completing an authorisation needs an auth_code connector, a writable secret store and a token endpoint the job API can reach; the 204 path is exercised only in library tests (tests/services/test_svc_authorization_api.py)
- test_sources_are_visible_to_their_owner_only: no source to look for: registration answered 403 (needs a reachable upstream)
- test_restarting_the_secret_store_recovers: no chaos target 'vault' configured
- test_connections_approvals_and_audit_survive_an_upgrade: no upgrade hook configured (prepare_old)
