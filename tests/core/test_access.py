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
