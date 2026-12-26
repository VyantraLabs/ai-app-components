"""Who may act in a session."""
import pytest

from aiplane.agents import StaticSessionContext
from aiplane.core.access import NotSessionMember, require_member

SESSIONS = StaticSessionContext(None, audience=["u1"])


async def test_a_member_passes():
    await require_member(SESSIONS, "t1", "s1", "u1")


@pytest.mark.parametrize(("sessions", "user"), [
    (SESSIONS, "u2"),
    (StaticSessionContext(None), "u1"),
    (None, "u1"),
    (StaticSessionContext(None, audience=[""]), ""),
])
async def test_everyone_else_is_refused(sessions, user):
    with pytest.raises(NotSessionMember) as refused:
        await require_member(sessions, "t1", "secret-session", user)
    assert isinstance(refused.value, PermissionError) and "secret-session" not in str(refused.value)


async def test_a_port_error_propagates():
    class Down:
        async def audience(self, tenant_id, session_id):
            raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        await require_member(Down(), "t1", "s1", "u1")


async def test_a_refusal_is_audited_with_the_code_and_no_text():
    from aiplane.core import telemetry
    from aiplane.core.telemetry import AuditEmitter

    got = []

    class Sink:
        async def record(self, event):
            got.append(event)

    emitter = AuditEmitter([Sink()])
    telemetry.install(emitter)
    with pytest.raises(NotSessionMember):
        await require_member(SESSIONS, "t1", "s9", "u2")
    await emitter.aclose()
    e = got[0]
    assert (e.action, e.outcome, e.reason, e.target, e.user_id) == ("access.denied", "denied", "not_member", {"session_id": "s9"}, "u2")
