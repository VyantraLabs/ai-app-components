# Certification report: realtime

Run notes: `deploy/local/certify/realtime.sh, run 3 of 3 (core mode: helm upgrade with `config.eventsDurability=core`)` on kind-aiplane-local, 2026-12-27, chaos hook on, source commit 465598e with images rebuilt from it (label `org.aiplane.git-sha` = HEAD, not dirty) and every pod's image digest checked by `deploy/local/verify-images.sh` before the suite (0 stale). In core mode the two bridge-outage checks are reported not certified by design.

- Verdict: **not certified**
- Dated: 2026-12-27T09:57:14+00:00
- aiplane version (suite): 0.1.0
- Deployed version: not stated
- Shape: C realtime (kind-aiplane-local)
- URL: ws://127.0.0.1:18000/connection/websocket
- passed 42, failed 0, not certified 3

## functional

| check | outcome | reason |
| --- | --- | --- |
| test_connect_needs_a_valid_connection_token | passed |  |
| test_subscribe_needs_a_token_and_the_channel_is_recoverable | passed |  |
| test_job_events_arrive_on_the_users_channel_in_the_documented_shape | passed |  |
| test_a_stream_of_events_arrives_in_order_exactly_once | passed |  |
| test_every_watcher_and_every_connection_of_a_user_gets_each_event_once | passed |  |
| test_what_the_bridge_ignores_never_reaches_a_client | passed |  |
| test_a_dropped_connection_recovers_what_it_missed | passed |  |
| test_clients_cannot_publish_and_a_non_subscriber_cannot_read | passed |  |
| test_a_connection_token_expires | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a.{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a:{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a*{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a>{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a#{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a {r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[~{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[\xe9{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[a/{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[$a{r}] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[@77] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[@78] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[@79] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[@80] | passed |  |
| test_ids_with_separators_wildcards_and_any_length_still_deliver_once[@200] | passed |  |
| test_one_thousand_connections_each_get_every_event_once | passed | 1000 connections joined in 1s, each received 3 of 3 events once |

## isolation

| check | outcome | reason |
| --- | --- | --- |
| test_a_subscription_token_opens_its_own_channel_only | passed |  |
| test_a_token_for_another_user_does_not_open_that_users_channel | passed |  |
| test_forged_and_misused_tokens_are_refused | passed |  |
| test_the_same_job_id_and_user_id_in_two_tenants_stay_apart | passed |  |
| test_a_same_tenant_user_who_did_not_ask_gets_nothing | passed |  |
| test_user_and_session_channels_never_cross | passed |  |
| test_ids_that_look_like_names_do_not_collide | passed |  |

## resilience

| check | outcome | reason |
| --- | --- | --- |
| test_a_centrifugo_restart_and_reconnect_storm_loses_and_duplicates_nothing | passed | 200 clients back 3s after the kill; reconnects recovered=200 not recovered=0 |
| test_recovery_after_a_centrifugo_restart_is_reported_as_recovered | passed |  |
| test_events_published_while_centrifugo_is_down_are_delivered | passed |  |
| test_killing_the_bridge_mid_stream_duplicates_nothing_and_resumes | passed | 377 published, 342 delivered once each, 35 lost while the bridge was down (7s from kill to ready) |
| test_the_report_states_the_durability_mode_that_ran | passed | events durability mode: core |
| test_events_published_while_the_bridge_is_down_are_delivered | not certified | not certified: durability mode core (loss accepted) |
| test_killing_every_bridge_pod_for_8s_loses_and_duplicates_no_final_event | not certified | not certified: durability mode core (loss accepted) |
| test_restarting_nats_resumes_delivery_without_duplicates | passed | delivery resumed 3s after NATS was ready |
| test_after_a_cache_restart_a_missed_message_is_recovered_or_reported_lost | passed | the history did not survive the cache restart: the client was told recovered=false and must refetch |
| test_a_job_started_before_a_cache_restart_still_notifies_its_user | passed |  |
| test_delivery_resumes_after_a_cache_restart_exactly_once | passed |  |

## upgrade

| check | outcome | reason |
| --- | --- | --- |
| test_history_and_running_jobs_survive_an_upgrade | not certified | no upgrade hook configured (prepare_old) |

## individual

| check | outcome | reason |
| --- | --- | --- |
| test_delivery_needs_only_nats_the_cache_and_centrifugo | passed |  |

## Not certified (never counted as passed)

- test_events_published_while_the_bridge_is_down_are_delivered: not certified: durability mode core (loss accepted)
- test_killing_every_bridge_pod_for_8s_loses_and_duplicates_no_final_event: not certified: durability mode core (loss accepted)
- test_history_and_running_jobs_survive_an_upgrade: no upgrade hook configured (prepare_old)
