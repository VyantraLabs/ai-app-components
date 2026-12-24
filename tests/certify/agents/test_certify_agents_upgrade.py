"""Upgrade: the old version with data in place (a conversation, the access rules), then the current one: same data, same rules."""
import pytest
from agents_kit import marker, wait_ready

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def has(prompts, phrase: str) -> bool:
    return any(phrase.casefold().rstrip(".") in p.casefold() for p in prompts)


def probe(chat, seen, token, cfg, conv):
    mk = marker()
    chat.answer(token, f"{cfg.chat.question} {mk}", cfg.chat.session, conversation=conv)
    return mk, seen.with_marker(mk)


def test_conversations_and_access_rules_survive_an_upgrade(chat, alice, bob, carol, seen, cfg, upgrade, visible, secret_texts):
    upgrade.prepare_old()   # the hook installs the old version with the seed contract in place
    wait_ready(chat, cfg.recovery_s)
    conv_a, conv_b = f"up-{marker()}", f"up-{marker()}"
    first_a, p_a = probe(chat, seen, alice, cfg, conv_a)
    first_b, p_b = probe(chat, seen, bob, cfg, conv_b)
    ensure(has(p_a, secret_texts[0]) and has(p_b, visible[0]) and not has(p_b, secret_texts[0]), "before the upgrade: the access rules do not hold")
    upgrade.upgrade()
    wait_ready(chat, cfg.recovery_s)
    for token, conv, first, who in ((alice, conv_a, first_a, "authorised"), (bob, conv_b, first_b, "unauthorised")):
        _, after = probe(chat, seen, token, cfg, conv)
        ensure(any("Conversation so far:" in p and first in p for p in after), f"the {who} user's conversation is not in place after the upgrade")
        ensure(has(after, visible[0]), f"after the upgrade the {who} user is shown no evidence")
    ensure(has(probe(chat, seen, alice, cfg, conv_a)[1], secret_texts[0]), "after the upgrade the authorised user lost the restricted evidence")
    ensure(not has(probe(chat, seen, bob, cfg, conv_b)[1], secret_texts[0]), "after the upgrade the unauthorised user is shown restricted evidence")
    ensure(chat.turn(carol, cfg.chat.question, cfg.chat.session).status_code == 403, "after the upgrade the other tenant's user is admitted to the session")
    ensure(chat.turn(carol, cfg.chat.question, cfg.chat.other_tenant_session).status_code == 200, "after the upgrade the other tenant's user is refused in her own session")
