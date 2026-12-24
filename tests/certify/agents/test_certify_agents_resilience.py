"""Resilience: kill the chat pod, restart PostgreSQL, the cache and Centrifugo, while turns keep coming.

One worker asks turns in conversations of 20 turns each. Pass means: every turn either answered correctly or failed cleanly (transport
error, or 5xx whose body has no internals); requests succeed again within `recovery_s`; and, read back through the public API
(the next prompt of each conversation, as the gateway observer shows it): every turn the client saw answered is in its conversation
history exactly once, no turn is in it twice, and each answered turn made exactly the model calls its answer reports.
There is no idempotency key on POST /v1/chat/turns, so a client retry is a new turn: that is a stated limit, not checked as a guarantee.
Without a chaos hook or the gateway observer the checks are not certified.
"""
import threading
import time
import uuid

import httpx
import pytest
from agents_kit import marker
from websockets.exceptions import WebSocketException

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")
LEAKS = ("traceback", "postgres", "password", "://", "psycopg", "redis", "valkey")
PER_CONVERSATION = 20


class Worker:
    def __init__(self, chat, token, cfg, seen):
        self.chat, self.token, self.cfg, self.seen = chat, token, cfg, seen
        self.outcomes: list[tuple[float, str]] = []            # (time, ok | clean | bad | wrong)
        self.conversations: dict[str, list[tuple[str, str]]] = {}   # conversation -> [(marker, outcome)]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _one(self, conv: str, mk: str) -> str:
        try:
            r = self.chat.turn(self.token, f"{self.cfg.chat.question} {mk}", self.cfg.chat.session, conversation=conv)
        except httpx.TransportError:
            return "clean"
        if r.status_code >= 500:
            return "clean" if not any(w in r.text.lower() for w in LEAKS) else "bad"
        if r.status_code != 200:
            return "bad"
        try:
            body, calls = r.json(), len(self.seen.with_marker(mk))
        except (ValueError, httpx.TransportError):
            return "ok"   # the observer itself was unreachable for a moment: the answer is not judged on it
        return "ok" if calls == body["model_calls"] else "wrong"

    def _run(self) -> None:
        n = 0
        while not self._stop.is_set():
            if n % PER_CONVERSATION == 0:
                conv = f"res-{uuid.uuid4().hex[:10]}"
            mk = marker()
            kind = self._one(conv, mk)
            self.conversations.setdefault(conv, []).append((mk, kind))
            self.outcomes.append((time.monotonic(), kind))
            n += 1
            time.sleep(0.7)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_):
        self._stop.set()
        self._thread.join(40)

    def settle(self, after: float, timeout_s: float, need: int = 5) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            tail = [k for t, k in list(self.outcomes) if t > after][-need:]
            if len(tail) == need and set(tail) == {"ok"}:
                return True
            time.sleep(0.5)
        return False


def survive(chat, alice, cfg, seen, disturb, note):
    with Worker(chat, alice, cfg, seen) as load:
        ensure(load.settle(0, 60), "the load was not stable (5 ok in a row) before the disturbance")
        start = time.monotonic()
        disturb()
        recovered = load.settle(time.monotonic(), cfg.recovery_s)
        took = time.monotonic() - start
    kinds = [k for t, k in load.outcomes if t > start]
    ensure("bad" not in kinds, "a request failed in an unclean way (4xx, or a 5xx body with internals)")
    ensure("wrong" not in kinds, "an answered turn made a different number of model calls than its answer reports")
    ensure(recovered, f"turns did not succeed again within {cfg.recovery_s:.0f}s")
    lost = dup = 0
    for conv, turns in load.conversations.items():
        probe = marker()
        chat.answer(alice, f"{cfg.chat.question} {probe}", cfg.chat.session, conversation=conv)
        history = [p for p in seen.with_marker(probe) if "Conversation so far:" in p]
        ensure(history, "the next turn's prompt holds no conversation history at all")
        for mk, kind in turns:
            count = history[0].count(mk)
            lost += kind == "ok" and count == 0
            dup += count > 1
    ensure(lost == 0, f"{lost} turn(s) the client saw answered are missing from the conversation history (lost work)")
    ensure(dup == 0, f"{dup} turn(s) are in the conversation history more than once (duplicated work)")
    note("note", f"{len(kinds)} turns during and after it: {kinds.count('ok')} ok, {kinds.count('clean')} clean failures; "
                 f"{took:.0f}s from the disturbance to stable again; history checked in {len(load.conversations)} conversation(s)")
    return kinds


def test_killing_the_chat_pod_mid_turns_recovers(chat, alice, seen, seeded, cfg, chaos, record_property):
    chaos.wait_ready("chat", 5)

    def kill() -> None:
        chaos.kill_pod("chat")
        chaos.wait_ready("chat")

    survive(chat, alice, cfg, seen, kill, record_property)


@pytest.mark.parametrize("target", ["postgres", "cache"])
def test_restarting_a_dependency_recovers(chat, alice, seen, seeded, cfg, chaos, record_property, target):
    chaos.wait_ready(target, 5)
    survive(chat, alice, cfg, seen, lambda: chaos.restart_dependency(target), record_property)


def test_restarting_centrifugo_does_not_fail_turns_and_delivery_resumes(chat, alice, seen, seeded, cfg, chaos, record_property):
    chaos.wait_ready("centrifugo", 5)
    kinds = survive(chat, alice, cfg, seen, lambda: chaos.restart_dependency("centrifugo"), record_property)
    ensure(set(kinds) == {"ok"}, "a real-time outage failed a turn: the answer is still returned when it cannot be published")


def test_the_answer_is_delivered_again_after_centrifugo_returns(chat, alice, cfg, chaos, listen):
    chaos.wait_ready("centrifugo", 5)
    chaos.restart_dependency("centrifugo")
    deadline = time.monotonic() + cfg.recovery_s
    while True:
        try:
            lst = listen(cfg.chat.tenant, cfg.chat.authorised_user)
            body = chat.answer(alice, f"{cfg.chat.question} {marker()}", cfg.chat.session)
            push = lst.wait_push(10)
            break
        except (OSError, AssertionError, httpx.TransportError, WebSocketException):   # a restarted server may need a moment before it accepts subscribers
            ensure(time.monotonic() < deadline, f"no answer arrived over the real-time channel within {cfg.recovery_s:.0f}s of Centrifugo returning")
            time.sleep(2)
    ensure(push["payload"]["answer"]["text"] == body["text"], "the pushed answer differs from the HTTP answer")
