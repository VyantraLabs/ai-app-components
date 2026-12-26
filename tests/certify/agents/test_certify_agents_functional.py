"""Functional contract of the chat API: every route, the answer shape, the model call, the real-time delivery, success and error cases."""
import threading
import time

import httpx
import pytest
from agents_kit import marker

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")
ROUTES = {"session_context", "documents", "external", "long_task"}


def has(prompt: str, phrase: str) -> bool:
    return phrase.casefold().rstrip(".") in prompt.casefold()


def test_liveness_is_open(chat):
    r = chat.call("GET", "/healthz")
    ensure(r.status_code == 200 and r.json().get("status") == "ok", "GET /healthz is not 200 ok without a token")


def test_readiness_reports_every_check_ok(chat):
    r = chat.call("GET", "/readyz")
    body = r.json()
    ensure(r.status_code == 200 and body.get("status") == "ready", f"GET /readyz answered {r.status_code}, expected 200 ready")
    ensure(body["checks"] and set(body["checks"].values()) == {"ok"}, "a readiness check is not ok")


@pytest.mark.parametrize("who", ["alice", "bob"])
def test_a_session_member_gets_an_answer_of_the_documented_shape(chat, cfg, request, who):
    token = request.getfixturevalue(who)
    body = chat.answer(token, cfg.chat.question, cfg.chat.session)
    ensure(isinstance(body["text"], str) and body["text"], "answer.text is empty")
    ensure(body["route"] in ROUTES, "answer.route is not one of the documented routes")
    ensure(isinstance(body["citations"], list) and isinstance(body["grounded"], bool) and isinstance(body["tool_errors"], list), "answer fields have the wrong types")
    ensure(isinstance(body["model_calls"], int) and body["model_calls"] >= 0 and isinstance(body["cached"], bool), "model_calls or cached has the wrong type")


def test_a_turn_without_a_session_is_answered(chat, alice, cfg):
    ensure(chat.answer(alice, cfg.chat.question)["text"], "a turn without session_id got no answer")


def test_the_model_is_called_through_the_context_builder(chat, alice, seen, seeded, cfg, visible):
    mk = marker()
    body = chat.answer(alice, f"{cfg.chat.question} {mk}", cfg.chat.session)
    prompts = seen.with_marker(mk)
    ensure(len(prompts) == body["model_calls"] and prompts, f"the answer reports {body['model_calls']} model calls, the gateway saw {len(prompts)}")
    built = [p for p in prompts if "Evidence:" in p and all(has(p, v) for v in visible)]
    ensure(len(built) == 1, "no gateway request carries the built evidence block with the retrieved documents")
    ensure(mk in built[0], "the built prompt does not carry the question")


def test_earlier_turns_of_the_conversation_reach_the_next_prompt(chat, alice, seen, seeded, cfg):
    first, second, conv = marker(), marker(), f"conv-{marker()}"
    chat.answer(alice, f"{cfg.chat.question} {first}", cfg.chat.session, conversation=conv)
    chat.answer(alice, f"{cfg.chat.question} {second}", cfg.chat.session, conversation=conv)
    ensure(any("Conversation so far:" in p and first in p for p in seen.with_marker(second)), "the second turn's prompt does not hold the first turn")
    other = marker()
    chat.answer(alice, f"{cfg.chat.question} {other}", cfg.chat.session, conversation=f"conv-{marker()}")
    ensure(not any(first in p for p in seen.with_marker(other)), "a different conversation's prompt holds that history")


def test_the_answer_arrives_over_the_real_time_channel_of_the_asker(chat, alice, cfg, listen):
    lst = listen(cfg.chat.tenant, cfg.chat.authorised_user)
    body = chat.answer(alice, f"{cfg.chat.question} {marker()}", cfg.chat.session)
    push = lst.wait_push()
    ensure(push["type"] == "chat.message" and push["payload"]["answer"]["text"] == body["text"], "the pushed answer differs from the HTTP answer or has the wrong type")
    ensure(push["payload"]["user_id"] == cfg.chat.authorised_user and push["payload"]["session_id"] == cfg.chat.session, "the push names another user or session")


def test_interim_text_arrives_before_the_response_completes_and_spells_the_answer(chat, alice, cfg, listen):
    lst = listen(cfg.chat.tenant, cfg.chat.authorised_user, cfg.chat.session)
    done = {}

    def ask():
        done["body"] = chat.answer(alice, f"{cfg.chat.question} {marker()}", cfg.chat.session)
        done["at"] = time.monotonic()

    asking = threading.Thread(target=ask)
    asking.start()
    received = lst.wait_partials_done()
    asking.join(chat.timeout)
    ensure("body" in done, "the HTTP response did not complete")
    deltas = [(t, p) for t, p in received if not p["done"]]
    ensure(not any(p.get("failed") for _, p in received), "the stream was reported failed")
    if len(deltas) < 3:
        raise NotCertifiable("the answer streamed in fewer than 3 pieces: raise the gateway's answer length or lower its token rate to show the overlap")
    ensure(deltas[0][0] < done["at"], "the first interim text arrived only after the HTTP response")
    ordered = sorted(p["seq"] for _, p in received)
    ensure(ordered == list(range(len(ordered))) and [p["seq"] for _, p in received] == ordered, "partials are lost, repeated or out of order")
    ensure("".join(p["text"] for _, p in deltas) == done["body"]["text"], "the pieces do not spell the HTTP answer")
    ensure(len({p["turn_id"] for _, p in received}) == 1 and received[-1][1]["done"], "the pieces of one turn carry different turn ids or do not end with done")


@pytest.mark.parametrize("body", [
    {"message": "hi"},                                                    # conversation_id missing
    {"conversation_id": "c"},                                             # message missing
    {"conversation_id": "c", "message": 5},
    {"conversation_id": "c", "message": ["a"]},
    {"conversation_id": 7, "message": "hi"},
    {"conversation_id": "c", "message": "hi", "phase": "later"},
    {"conversation_id": "c", "message": "hi", "scope": "all"},
    {"conversation_id": "c", "message": "hi", "scope": {"doc_ids": "notes"}},
    {"conversation_id": "c", "message": "hi", "session_id": 5},
    [],
    "text",
], ids=["no-conversation", "no-message", "message-int", "message-list", "conversation-int", "bad-phase", "scope-string", "scope-doc-ids-string", "session-int", "list-body", "string-body"])
def test_invalid_bodies_are_422(chat, alice, body):
    r = chat.call("POST", "/v1/chat/turns", alice, json=body)
    ensure(r.status_code == 422, f"expected 422, got {r.status_code}")


def test_a_body_that_is_not_json_is_422(chat, alice):
    r = chat.call("POST", "/v1/chat/turns", alice, content=b"{not json", headers={"content-type": "application/json"})
    ensure(r.status_code == 422, f"expected 422, got {r.status_code}")


def test_an_unknown_persona_is_404(chat, alice, cfg):
    r = chat.turn(alice, "hi", cfg.chat.session, persona_id=f"nobody-{marker()}")
    ensure(r.status_code == 404, f"expected 404, got {r.status_code}")


def test_a_phase_other_than_live_is_accepted(chat, alice, cfg):
    for phase in ("pre", "post"):
        ensure(chat.turn(alice, cfg.chat.question, cfg.chat.session, phase=phase).status_code == 200, f"phase {phase!r} was refused")


@pytest.mark.parametrize("headers", [{}, {"authorization": ""}, {"authorization": "Bearer"}, {"authorization": "Basic YWxpY2U6eA=="}],
                         ids=["no-header", "empty", "bearer-only", "basic"])
def test_a_missing_or_malformed_credential_is_401(chat, cfg, headers):
    r = httpx.post(chat.base + "/v1/chat/turns", headers=headers, json={"conversation_id": "c", "message": "hi", "session_id": cfg.chat.session}, timeout=15)
    ensure(r.status_code == 401, f"expected 401, got {r.status_code}")


def test_an_unknown_token_is_401_and_never_echoed(chat, cfg):
    bad = f"not-a-token-{marker()}"
    r = chat.turn(bad, cfg.chat.question, cfg.chat.session)
    ensure(r.status_code == 401, f"expected 401, got {r.status_code}")
    ensure(bad not in r.text and "traceback" not in r.text.lower(), "the 401 body echoes the token or holds internals")


def test_other_methods_and_paths(chat, alice):
    ensure(chat.call("GET", "/v1/chat/turns", alice).status_code == 405, "GET /v1/chat/turns is not 405")
    ensure(chat.call("GET", "/v1/chat/nothing", alice).status_code == 404, "an unknown path is not 404")


def test_the_correlation_id_header(chat, alice, cfg):
    ensure(chat.turn(alice, cfg.chat.question, cfg.chat.session, headers={"X-Correlation-Id": f"certify-{marker()}"}).status_code == 200, "a valid correlation id was refused")
    ensure(chat.turn(alice, cfg.chat.question, cfg.chat.session, headers={"X-Correlation-Id": "bad id!"}).status_code == 422, "a malformed correlation id is not 422")


def test_the_session_token_budget_is_not_reachable_over_http(chat):
    raise NotCertifiable("the chat API has no budget or rate-limit response (no 429 path; SessionBudget only degrades insights inside the runtime): nothing to observe over HTTP")
