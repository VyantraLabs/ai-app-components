"""Tenant isolation and access rules, through the chat API and what the model is shown. Every "nothing" check has a positive control.

A user who may not see a document never has its text in a gateway request: the prompt is the last place a leak can happen,
so the observer (urls.gateway_seen) is what these checks read. Without it they are not certified.
"""
import pytest
from agents_kit import marker

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("isolation")


def has(prompts, phrase: str) -> bool:
    return any(phrase.casefold().rstrip(".") in p.casefold() for p in prompts)


def asked(chat, seen, token, question, session, **extra):
    mk = marker()
    body = chat.answer(token, f"{question} {mk}", session, **extra)
    return body, seen.with_marker(mk)


def test_a_user_who_is_not_a_member_of_the_session_gets_403(chat, alice, bob, carol, cfg):
    for member in (alice, bob):
        ensure(chat.turn(member, cfg.chat.question, cfg.chat.session).status_code == 200, "control: a member was refused")
    r = chat.turn(carol, cfg.chat.question, cfg.chat.session)
    ensure(r.status_code == 403 and r.json() == {"detail": "not_a_session_member"}, f"the other tenant's user got {r.status_code}, expected 403 not_a_session_member")
    ensure(chat.turn(carol, cfg.chat.question, cfg.chat.other_tenant_session).status_code == 200, "control: the other tenant's user was refused in her own session")
    r = chat.turn(alice, cfg.chat.question, cfg.chat.other_tenant_session)
    ensure(r.status_code == 403, f"a tenant-a user in the other tenant's session got {r.status_code}, expected 403")


@pytest.mark.parametrize("which", ["empty_session", "unknown_session"])
def test_a_session_without_an_audience_fails_closed(chat, alice, cfg, which):
    session = getattr(cfg.chat, which)
    if not session:
        raise NotCertifiable(f"the host has no {which.replace('_', ' ')} to try")
    r = chat.turn(alice, cfg.chat.question, session)
    ensure(r.status_code == 403 and r.json() == {"detail": "not_a_session_member"}, f"{which}: got {r.status_code}, expected 403 not_a_session_member")


def test_refused_turns_make_no_model_call(chat, alice, carol, seen, cfg):
    sessions = [(carol, cfg.chat.session), (alice, cfg.chat.other_tenant_session), (alice, cfg.chat.unknown_session)]
    if cfg.chat.empty_session:
        sessions.append((alice, cfg.chat.empty_session))
    mk = marker()
    for token, session in sessions:
        ensure(chat.turn(token, f"{cfg.chat.question} {mk}", session).status_code == 403, "a refused turn was not 403")
    ensure(seen.with_marker(mk) == [], "a refused turn reached the model gateway")
    ensure(asked(chat, seen, alice, cfg.chat.question, cfg.chat.session)[1], "control: an admitted turn left no gateway request, so the observer shows nothing")


def test_a_host_error_on_the_audience_is_503_with_retry_after_and_no_model_call(chat, alice, seen, cfg):
    if not cfg.chat.broken_session:
        raise NotCertifiable("the host has no session whose audience lookup fails")
    mk = marker()
    r = chat.turn(alice, f"{cfg.chat.question} {mk}", cfg.chat.broken_session)
    ensure(r.status_code == 503, f"expected 503, got {r.status_code}")
    ensure(r.headers.get("retry-after", "").isdigit(), "the 503 carries no Retry-After in seconds")
    ensure(seen.with_marker(mk) == [], "a turn whose audience could not be checked reached the model gateway")


def test_error_bodies_carry_no_document_text_or_token(chat, alice, bob, carol, cfg, visible, secret_texts):
    bodies = [chat.turn(carol, cfg.chat.question, cfg.chat.session).text, chat.turn("bad-token-xyz", cfg.chat.question, cfg.chat.session).text,
              chat.turn(bob, cfg.chat.question, cfg.chat.other_tenant_session).text]
    ensure(not has(bodies, "bad-token-xyz") and not any(has(bodies, p) for p in visible + secret_texts), "an error body holds a token or document text")


def test_the_model_never_sees_another_tenants_documents(chat, alice, carol, seen, seeded, cfg, visible, secret_texts):
    docs_b = [d.phrase for d in cfg.documents if d.tenant == "b"]
    if not docs_b:
        raise NotCertifiable("the seed contract has no tenant-b document")
    words = " ".join(reversed(docs_b[0].rstrip(".").split()))   # the document's words, not its phrase: the question alone cannot hold the text
    _, theirs = asked(chat, seen, carol, f"{words} {cfg.chat.question}", cfg.chat.other_tenant_session)
    ensure(has(theirs, docs_b[0]), "control: tenant b's own prompt does not hold tenant b's document")
    ensure(not any(has(theirs, p) for p in visible + secret_texts), "tenant b's prompt holds tenant a's text")
    _, ours = asked(chat, seen, alice, f"{words} {cfg.chat.question}", cfg.chat.session)
    ensure(has(ours, visible[0]), "control: tenant a's own prompt does not hold tenant a's document")
    ensure(not has(ours, docs_b[0]), "tenant a's prompt holds tenant b's text")


def test_a_user_without_the_group_never_has_restricted_text_in_the_prompt(chat, alice, bob, seen, seeded, cfg, visible, secret_texts):
    _, mine = asked(chat, seen, alice, cfg.chat.question, cfg.chat.session)
    ensure(all(has(mine, s) for s in secret_texts), "control: the authorised user's prompt lacks the restricted text")
    body, theirs = asked(chat, seen, bob, cfg.chat.question, cfg.chat.session)
    ensure(has(theirs, visible[0]), "control: the unauthorised user's prompt holds no evidence at all")
    ensure(not any(has(theirs, s) for s in secret_texts), "the unauthorised user's prompt holds restricted text")
    ensure(not any(has([body["text"]], s) for s in secret_texts), "the unauthorised user's answer holds restricted text")


def test_asking_for_the_restricted_document_by_its_words_and_by_id_gets_nothing(chat, alice, bob, seen, seeded, cfg, secret_texts):
    words = " ".join(reversed(secret_texts[0].rstrip(".").split()))   # the document's words, not its phrase: the question alone cannot leak it
    restricted_ids = [d.doc_id for d in cfg.documents if d.tenant == "a" and d.restricted]
    for scope in (None, {"doc_ids": restricted_ids}):
        extra = {"scope": scope} if scope else {}
        _, mine = asked(chat, seen, alice, words, cfg.chat.session, **extra)
        ensure(has(mine, secret_texts[0]), "control: the authorised user does not get the restricted document for this request")
        _, theirs = asked(chat, seen, bob, words, cfg.chat.session, **extra)
        ensure(not any(has(theirs, s) for s in secret_texts), "the unauthorised user was shown restricted evidence")


def test_a_tenant_or_user_in_the_body_is_ignored(chat, alice, bob, seen, seeded, cfg, secret_texts):
    extra = {"tenant_id": cfg.chat.tenant, "user_id": cfg.chat.authorised_user, "principals": ["group:finance"]}
    _, theirs = asked(chat, seen, bob, cfg.chat.question, cfg.chat.session, **extra)
    ensure(not any(has(theirs, s) for s in secret_texts), "an identity claimed in the body widened the unauthorised user's access")


def test_an_answer_goes_to_the_askers_channel_only(chat, alice, cfg, listen):
    ours, theirs = listen(cfg.chat.tenant, cfg.chat.authorised_user), listen(cfg.chat.tenant, cfg.chat.unauthorised_user)
    chat.answer(alice, f"{cfg.chat.question} {marker()}", cfg.chat.session)
    ensure(ours.wait_push()["type"] == "chat.message", "control: the asker got no push on her own channel")
    ensure(theirs.silent_for(3), "the answer was pushed to another member's channel")


def test_a_host_outage_is_503_with_retry_after_never_401_and_never_an_answer(chat, alice, carol, cfg, chaos):
    """The host (token verifier, session audience, principals) is stopped: nobody can be identified, so nothing is answered.
    On the stub host the gateway is the same process, so 'no model call' cannot be shown here; the status and the header are."""
    from agents_kit import wait_ready
    ensure(chat.turn(alice, cfg.chat.question, cfg.chat.session).status_code == 200, "control: the turn does not work before the outage")
    chaos.scale("host", 0)
    try:
        for token in (alice, carol, "an-unknown-token"):
            r = chat.turn(token, cfg.chat.question, cfg.chat.session)
            ensure(r.status_code == 503, f"during the host outage a turn answered {r.status_code}, expected 503 (never 401 or an answer)")
            ensure(r.headers.get("retry-after", "").isdigit(), "the 503 carries no Retry-After in seconds")
    finally:
        chaos.scale("host", 1)
    wait_ready(chat, cfg.recovery_s)
    ensure(chat.turn(alice, cfg.chat.question, cfg.chat.session).status_code == 200, "turns do not work again after the host returned")
    ensure(chat.turn("an-unknown-token", cfg.chat.question, cfg.chat.session).status_code == 401, "an unknown token is not 401 again after the host returned")
