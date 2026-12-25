"""DEPLOYED mode: the job API's GET /v1/sessions/{id}/transcript, HTTP only. The transcripts are seeded through the transcriber and
store (see tests/certify/README.md, speech seed contract); nothing here writes. No engine is involved."""
import re

import httpx
import pytest
from speech_kit import LEAKS, TRANSCRIPT_KEYS, texts

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")


def test_health_is_open_and_readiness_is_200(api):
    ensure(httpx.get(api.base + "/healthz", timeout=10).status_code == 200, "/healthz not 200")
    ensure(httpx.get(api.base + "/readyz", timeout=10).status_code == 200, "/readyz not 200")


def test_a_member_gets_exactly_the_live_final_transcript_in_start_order(api, alice, bob, seeded, contract):
    r = api.transcript(contract.member_session, alice)
    ensure(r.status_code == 200 and r.headers["content-type"].startswith("application/json"), "member did not get JSON 200")
    ensure(set(r.json()) == {"segments"}, "body is not {segments: [...]}")
    rows = r.json()["segments"]
    ensure(texts(rows) == contract.visible, "the transcript is not exactly the seeded live finals in order")
    ensure([x["start_ms"] for x in rows] == sorted(x["start_ms"] for x in rows), "not in start order")
    ensure(all(set(x) == TRANSCRIPT_KEYS for x in rows), "a segment does not carry exactly the documented fields")
    ensure(all(x["source"] == "primary" and x["pass"] == "live" and x["is_final"] for x in rows), "a non-primary, non-live or non-final row is shown")
    ensure(all(re.fullmatch(r"seg_[0-9a-f]{24}", x["segment_id"]) for x in rows), "segment ids are not the deterministic form")
    ensure(len({x["segment_id"] for x in rows}) == len(rows), "duplicate segment ids")
    ensure(all(x["session_id"] == contract.member_session and x["tenant_id"] == "acme" for x in rows), "a row names another session or tenant")
    ensure(api.rows(contract.member_session, bob) == rows, "two members of the session see different transcripts")


def test_excluded_corrected_and_retracted_rows_are_never_shown(api, alice, seeded, contract):
    shown = " ".join(texts(api.rows(contract.member_session, alice)))
    ensure(contract.visible[0] in shown, "positive control: the visible text is missing")
    for hidden in contract.hidden:
        ensure(hidden not in shown, "a hidden (excluded, corrected-pass or retracted) row is shown")


def test_a_session_without_segments_gives_an_empty_list_to_its_audience(api, contract, seeded):
    # the stub host's s-empty has no members, so it cannot show an empty transcript to anyone: that needs a host with such a session
    raise NotCertifiable("the stub host has no session with members and no segments (s-empty has an empty audience)")


@pytest.mark.parametrize("header", [None, "", "Bearer", "Basic YWxpY2U6eA==", "Bearer not-a-token", "bearer"])
def test_missing_or_bad_credentials_are_401_without_echoing_them(api, contract, header):
    headers = {} if header is None else {"authorization": header}
    r = httpx.get(f"{api.base}/v1/sessions/{contract.member_session}/transcript", headers=headers, timeout=10)
    ensure(r.status_code == 401, f"expected 401, got {r.status_code}")
    ensure("not-a-token" not in r.text and "YWxpY2U6eA" not in r.text, "the credential is echoed")
    ensure(not any(w in r.text.lower() for w in LEAKS), "the 401 body carries internals")


def test_a_user_who_is_not_in_the_audience_gets_403_not_a_member(api, alice, bob, contract):
    for who in (alice, bob):
        r = api.transcript(contract.empty_session, who)
        ensure(r.status_code == 403 and r.json()["detail"] == "not_a_session_member", f"expected 403 not_a_session_member, got {r.status_code}")


def test_an_unknown_session_looks_the_same_as_one_the_user_may_not_read(api, alice, contract):
    a = api.transcript("no-such-session-xyz", alice)
    b = api.transcript(contract.empty_session, alice)
    ensure(a.status_code == b.status_code == 403 and a.json() == b.json(), "an unknown session is distinguishable from a forbidden one")


def test_a_role_without_the_transcript_channel_gets_403(api, contract):
    if not contract.no_channel_token:
        raise NotCertifiable("no speech.no_channel_token: the stub host has no user whose role lacks the transcript channel")
    r = api.transcript(contract.member_session, contract.no_channel_token)
    ensure(r.status_code == 403 and r.json()["detail"] == "no_transcript_channel", "expected 403 no_transcript_channel")


def test_other_methods_and_paths_are_refused(api, alice, contract):
    base = f"{api.base}/v1/sessions/{contract.member_session}"
    h = {"authorization": f"Bearer {alice}"}
    for method in ("POST", "PUT", "DELETE", "PATCH"):
        ensure(httpx.request(method, base + "/transcript", headers=h, timeout=10).status_code == 405, f"{method} is not 405")
    ensure(httpx.get(base + "/transcripts", headers=h, timeout=10).status_code == 404, "an unknown sub-path is not 404")
    ensure(httpx.get(base + "/transcript/extra", headers=h, timeout=10).status_code == 404, "an extra path segment is not 404")


def test_error_bodies_carry_no_transcript_text(api, alice, bob, carol, contract):
    bodies = [api.transcript(contract.empty_session, alice).text, api.transcript(contract.member_session, None).text,
              api.transcript(contract.member_session, carol).text]
    for text in contract.visible + contract.hidden + [contract.decoy]:
        ensure(not any(text in b for b in bodies), "an error body carries transcript text")
