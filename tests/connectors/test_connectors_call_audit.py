"""Intent before the call (fail closed), outcome after (durable retry, never re-run), stale-intent alert."""
import logging

import httpx
import pytest
from connectors_helpers import StubBroker, build
from test_connectors_harness import ME, Clock, manifest

from aiplane.connectors.calls import InMemoryCallLedger, OutcomeSpool
from aiplane.connectors.errors import AuditUnavailable, UpstreamError


class Flaky(InMemoryCallLedger):
    def __init__(self):
        super().__init__()
        self.fail_intent = self.fail_outcome = False

    async def intent(self, intent):
        if self.fail_intent:
            raise RuntimeError("db down SECRET")
        await super().intent(intent)

    async def outcome(self, outcome):
        if self.fail_outcome:
            raise RuntimeError("db down SECRET")
        await super().outcome(outcome)


def world(tmp_path, handler=None, **kw):
    traffic = []

    def serve(request):
        traffic.append(request)
        return (handler or (lambda r: httpx.Response(200, json={"rows": [{"id": "1", "t": "hello"}]})))(request)

    ledger, broker = Flaky(), StubBroker("TOKEN-XYZ")
    h, audit, *_ = build(
        manifest(auth_mode="api_key"), serve, broker=broker, ledger=ledger, spool=OutcomeSpool(tmp_path), **kw
    )
    return h, ledger, broker, traffic, audit


async def test_two_records_share_a_call_id_and_carry_no_secrets(tmp_path):
    h, ledger, _, traffic, _ = world(tmp_path)
    await h.invoke(ME, "c1", "find", {"q": "x"})
    (intent,), (outcome,) = ledger.intents, ledger.outcomes
    assert intent.call_id == outcome.call_id and intent.tenant_id == outcome.tenant_id == "t1"
    assert (intent.connector, intent.operation, intent.user_id, intent.connection_id) == ("demo", "find", "u1", "c1")
    assert outcome.outcome == "ok" and outcome.ts >= intent.ts and len(traffic) == 1
    assert "TOKEN-XYZ" not in intent.model_dump_json() + outcome.model_dump_json()


async def test_intent_failure_means_no_call_no_credential_and_a_clear_error(tmp_path, caplog):
    h, ledger, broker, traffic, audit = world(tmp_path)
    ledger.fail_intent = True
    with pytest.raises(AuditUnavailable) as err:
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert traffic == [] and broker.calls == [] and ledger.outcomes == []
    assert "SECRET" not in str(err.value) + caplog.text
    assert audit.records[0].detail == "audit_unavailable"
    ledger.fail_intent = False  # the breaker was not left half-open
    await h.invoke(ME, "c1", "find", {"q": "x"})
    assert len(traffic) == 1


async def test_outcome_failure_returns_the_result_and_retries_without_rerunning(tmp_path):
    h, ledger, _, traffic, _ = world(tmp_path)
    ledger.fail_outcome = True
    result = await h.invoke(ME, "c1", "find", {"q": "x"})
    assert result.passages[0].text == "hello" and ledger.outcomes == []
    assert await h.drain_outcomes() == 0  # still down: stays queued
    # a new process finds the same queue on disk
    ledger.fail_outcome = False
    h2, *_ = build(manifest(), None, ledger=ledger, spool=OutcomeSpool(tmp_path))
    assert await h2.drain_outcomes() == 1 and await h2.drain_outcomes() == 0
    assert [o.call_id for o in ledger.outcomes] == [ledger.intents[0].call_id] and len(traffic) == 1


async def test_a_replayed_outcome_is_not_written_twice(tmp_path):
    h, ledger, *_ = world(tmp_path)
    await h.invoke(ME, "c1", "find", {"q": "x"})
    await ledger.outcome(ledger.outcomes[0])
    assert len(ledger.outcomes) == 1


async def test_failed_call_still_gets_an_outcome_with_its_class(tmp_path):
    h, ledger, *_ = world(tmp_path, lambda r: httpx.Response(500))
    with pytest.raises(UpstreamError):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert [(o.outcome, o.detail) for o in ledger.outcomes] == [("error", "upstream_500")]


async def test_a_denied_call_makes_no_intent(tmp_path):
    h, ledger, _, traffic, audit = world(tmp_path)
    with pytest.raises(Exception):  # noqa: B017 - any denial
        await h.invoke(ME, "nope", "find", {"q": "x"})
    assert ledger.intents == [] and traffic == [] and len(audit.records) == 1


async def test_intent_without_outcome_alerts_after_the_threshold(tmp_path, caplog):
    clock = Clock()
    h, ledger, *_ = world(tmp_path, clock=clock, intent_alert_after_s=900)
    ledger.fail_outcome = True
    await h.invoke(ME, "c1", "find", {"q": "x"})
    call_id = ledger.intents[0].call_id
    clock.t += 899
    with caplog.at_level(logging.ERROR):
        assert await h.alert_stale_intents() == 0
        clock.t += 2
        assert await h.alert_stale_intents() == 1
    line = next(r.getMessage() for r in caplog.records if "connector_intent_without_outcome" in r.getMessage())
    assert call_id in line and "age_s=901" in line and "TOKEN" not in line and "SECRET" not in line
    assert caplog.records[-1].levelno == logging.ERROR


async def test_ledger_needs_a_spool():
    with pytest.raises(ValueError):
        build(manifest(), None, ledger=InMemoryCallLedger())
