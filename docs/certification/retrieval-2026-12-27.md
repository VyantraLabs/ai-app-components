# Certification report: retrieval

Run notes: `deploy/local/certify/retrieval.sh` on kind-aiplane-local, 2026-12-27, chaos hook on, source commit 465598e with images rebuilt from it (label `org.aiplane.git-sha` = HEAD, not dirty) and every pod's image digest checked by `deploy/local/verify-images.sh` before the suite (0 stale). Chaos-off run: 44 passed, 0 failed, 3 not certified.

- Verdict: **not certified**
- Dated: 2026-12-27T09:08:14+00:00
- aiplane version (suite): 0.1.0
- Deployed version: not stated
- Shape: A retrieval-only (kind-aiplane-local)
- URL: http://127.0.0.1:18080
- passed 46, failed 0, not certified 1

## functional

| check | outcome | reason |
| --- | --- | --- |
| test_healthz_is_open_and_ok | passed |  |
| test_readyz_reports_every_check_ok | passed |  |
| test_search_finds_each_document_by_its_phrase | passed |  |
| test_a_passage_has_the_documented_fields | passed |  |
| test_k_limits_the_result_count | passed |  |
| test_k_defaults_without_being_sent | passed |  |
| test_scope_doc_ids_narrows_the_search | passed |  |
| test_scope_with_an_empty_doc_list_finds_nothing | passed |  |
| test_blank_query_is_an_empty_result_not_an_error | passed |  |
| test_invalid_search_bodies_are_422[k0] | passed |  |
| test_invalid_search_bodies_are_422[k51] | passed |  |
| test_invalid_search_bodies_are_422[k-string] | passed |  |
| test_invalid_search_bodies_are_422[k-float] | passed |  |
| test_invalid_search_bodies_are_422[doc_ids-string] | passed |  |
| test_invalid_search_bodies_are_422[scope-string] | passed |  |
| test_invalid_search_bodies_are_422[query-list] | passed |  |
| test_invalid_search_bodies_are_422[query-null] | passed |  |
| test_missing_query_and_non_json_are_422 | passed |  |
| test_wrong_method_and_unknown_path | passed |  |
| test_outline_lists_the_sections_of_a_document | passed |  |
| test_outline_of_an_unknown_document_is_404 | passed |  |
| test_missing_or_bad_credentials_are_401[none-/v1/search] | passed |  |
| test_missing_or_bad_credentials_are_401[none-/v1/documents/x/outline] | passed |  |
| test_missing_or_bad_credentials_are_401[empty-/v1/search] | passed |  |
| test_missing_or_bad_credentials_are_401[empty-/v1/documents/x/outline] | passed |  |
| test_missing_or_bad_credentials_are_401[bearer-only-/v1/search] | passed |  |
| test_missing_or_bad_credentials_are_401[bearer-only-/v1/documents/x/outline] | passed |  |
| test_missing_or_bad_credentials_are_401[basic-scheme-/v1/search] | passed |  |
| test_missing_or_bad_credentials_are_401[basic-scheme-/v1/documents/x/outline] | passed |  |
| test_missing_or_bad_credentials_are_401[unknown-token-/v1/search] | passed |  |
| test_missing_or_bad_credentials_are_401[unknown-token-/v1/documents/x/outline] | passed |  |
| test_a_valid_correlation_id_is_accepted_and_a_malformed_one_is_422 | passed |  |
| test_search_results_carry_no_duplicate_chunks | passed |  |

## isolation

| check | outcome | reason |
| --- | --- | --- |
| test_other_tenant_finds_none_of_tenant_as_phrases | passed |  |
| test_other_tenant_broad_query_returns_only_its_own_documents | passed |  |
| test_unauthorised_user_does_not_see_restricted_documents | passed |  |
| test_access_difference_is_exactly_the_restricted_documents | passed |  |
| test_access_is_applied_inside_the_query | passed |  |
| test_scope_cannot_reach_a_restricted_document | passed |  |
| test_restricted_and_unknown_documents_look_the_same | passed |  |
| test_other_tenant_cannot_read_an_outline_of_tenant_a | passed |  |
| test_tenant_and_user_in_the_body_are_ignored | passed |  |
| test_error_bodies_carry_no_document_text | passed |  |

## resilience

| check | outcome | reason |
| --- | --- | --- |
| test_killing_the_retrieval_pod_mid_requests_recovers | passed | 60 requests during and after it: 56 ok, 4 clean failures, none wrong; 8s from the disturbance to stable again |
| test_restarting_postgresql_recovers_with_the_data_in_place | passed | 19 requests during and after it: 15 ok, 4 clean failures, none wrong; 4s from the disturbance to stable again |

## upgrade

| check | outcome | reason |
| --- | --- | --- |
| test_data_and_access_rules_survive_an_upgrade | not certified | no upgrade hook configured (prepare_old) |

## individual

| check | outcome | reason |
| --- | --- | --- |
| test_readiness_depends_on_nothing_but_retrieval_s_own_stores | passed |  |

## Not certified (never counted as passed)

- test_data_and_access_rules_survive_an_upgrade: no upgrade hook configured (prepare_old)
