from __future__ import annotations

import asyncio
import io
import json
import urllib.error
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch

import pytest

from yanshi import (
    CapabilityBinding,
    ControlFail,
    DecideContext,
    EffectOutcome,
    KernelClient,
    KernelStatusError,
    KernelTransportError,
    define_capability,
    is_status,
    match_effect_outcome,
    new_input_id,
)
from yanshi.wire import decode_message

VECTORS = json.loads((Path(__file__).resolve().parents[3] / "testdata/control/contract.json").read_bytes())
SEQ = 9007199254740993


def test_control_contract() -> None:
    client = KernelClient("https://example.invalid")

    def respond(req, **kwargs):
        case = {
            "/v1/sessions/s1": "session",
            "/v1/targets": "targets",
            "/v1/sessions/s1/events": "events",
            "/v1/sessions/s1/inputs?input_id=i1": "hit",
            "/v1/sessions/s1/inputs?input_id=missing": "miss",
            "/v1/sessions/s1/inputs?input_id=duplicate": "error",
        }[req.selector]
        body = io.BytesIO(json.dumps(VECTORS[case]).encode())
        if case == "error":
            raise urllib.error.HTTPError(req.full_url, 409, "Conflict", {}, body)
        return body

    with patch("yanshi.client._NO_REDIRECT_OPENER.open", side_effect=respond):
        session = client.get_session("s1")
        assert "parent" not in session and session["seq"] == SEQ
        execution, = session["executions"]
        assert execution["execEpoch"] == 2**64 - 1 and execution["stateRev"] == SEQ - 1
        assert [wait["effectId"] for wait in execution["waitingAll"]] == ["a", "b"]
        assert client.list_targets()[0]["maxRevisions"] == 2**64 - 1
        audit = decode_message(VECTORS["audit"], "ListEventsResponse")
        assert audit["nextAfter"] == 2**53 - 1 and audit["auditThrough"] == 2**64 - 1
        page = client.list_events("s1")
        assert page["nextAfter"] == page["events"][0]["seq"] == SEQ
        assert page["supersededExecs"] == ["e0", "e2"]
        assert client.get_input_status("s1", "missing") == {"found": False, "asOfSeq": str(SEQ)}
        hit = decode_message(client.get_input_status("s1", "i1"), "InputStatusResponse")
        assert hit["found"] and hit["execEpoch"] == 2**64 - 1
        assert hit["asOfSeq"] == SEQ and hit["acceptedSeq"] == SEQ - 1
        assert hit["effects"]["dispatchedPending"] == 1
        assert hit["effects"]["conflictedReview"] == 0
        assert hit["sinceAcceptance"]["attemptsWithoutPriorSuspend"] == 2
        assert hit["sinceAcceptance"]["effects"]["dispatchedPending"] == 0
        assert hit["sinceAcceptance"]["effects"]["conflictedReview"] == 0
        with pytest.raises(KernelStatusError) as exc:
            client.get_input_status("s1", "duplicate")
        err = exc.value
        assert (err.status, err.code, err.reason) == (409, "conflict", "input_accepted_more_than_once")
        assert VECTORS["error"]["error"] not in str(err)
        assert is_status(err, "conflict", "input_accepted_more_than_once") and is_status(err, "conflict")
        assert not is_status(err, "conflict", "wrong") and not is_status(err, "")
        assert asyncio.run(client.aget_input_status("s1", "i1")) == VECTORS["hit"]
        assert not hasattr(KernelClient, "input_status")
        assert not hasattr(KernelClient, "ainput_status")


def test_keyed_text_and_input_evidence() -> None:
    client = KernelClient("https://example.invalid")
    key = new_input_id()
    assert key.startswith("in_") and key != new_input_id()
    with patch.object(client, "_request_json", return_value={"execId": "e1"}) as post:
        assert client.submit_text("s1", "hello", input_id=key) == "e1"
        assert asyncio.run(client.asubmit_text("s1", "hello", input_id=key)) == "e1"
        assert [c.kwargs["body"] for c in post.call_args_list] == [{"inputId": key, "text": "hello"}] * 2
        client.submit_text("s1", "hello")
        assert post.call_args.kwargs["body"]["inputId"].startswith("in_")
        with pytest.raises(ValueError):
            client.submit_text("s1", "hello", input_id="")
    for doc in [
        VECTORS["hit"] | {"sinceAcceptance": {}},
        VECTORS["miss"] | {"effects": {}},
        VECTORS["hit"] | {"inputId": "other"},
        VECTORS["hit"] | {"effects": {}},
        VECTORS["hit"] | {"effects": {k: v for k, v in VECTORS["hit"]["effects"].items() if k != "conflictedReview"}},
        VECTORS["hit"] | {"acceptedSeq": "0"},
    ]:
        with patch.object(client, "_request_json", return_value=doc), pytest.raises(KernelTransportError):
            client.get_input_status("s1", "i1")


def test_unauthorized_status_classification() -> None:
    client = KernelClient("https://example.invalid", token="bad")

    def respond(req, **kwargs):
        body = io.BytesIO(json.dumps({"error": "invalid token", "code": "unauthenticated"}).encode())
        raise urllib.error.HTTPError(
            req.full_url,
            401,
            "Unauthorized",
            {"Content-Type": "application/json"},
            body,
        )

    with patch("yanshi.client._NO_REDIRECT_OPENER.open", side_effect=respond):
        with pytest.raises(KernelStatusError) as exc:
            client.get_session("s1")
    err = exc.value
    assert (err.status, err.code, err.reason) == (401, "unauthenticated", "")
    assert "invalid token" not in str(err)
    assert is_status(err, "unauthenticated") is True


def test_effect_outcome_and_control_sum_types() -> None:
    for knowledge, expected in [
        ("OUTCOME_KNOWLEDGE_PENDING", "pending"),
        ("OUTCOME_KNOWLEDGE_SUCCEEDED", "succeeded"),
        ("OUTCOME_KNOWLEDGE_FAILED_CONFIRMED", "failed"),
        ("OUTCOME_KNOWLEDGE_UNKNOWN", "unknown"),
        ("OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW", "conflicted"),
    ]:
        outcome = EffectOutcome(effect_id="eff1", outcome_knowledge=knowledge)
        got = match_effect_outcome(
            outcome,
            pending=lambda _: "pending",
            succeeded=lambda _, __: "succeeded",
            failed_confirmed=lambda _: "failed",
            unknown=lambda _: "unknown",
            conflicted_review=lambda _: "conflicted",
        )
        assert got == expected
    with pytest.raises(ValueError):
        EffectOutcome(effect_id="eff1", outcome_knowledge="OUTCOME_KNOWLEDGE_UNSPECIFIED").classify()
    assert ControlFail(failure_code="boom").to_proto_json() == {
        "kind": "EXECUTION_CONTROL_KIND_FAIL",
        "failureCode": "boom",
    }


def test_define_capability_derives_projection_and_checks_versions() -> None:
    @dataclass
    class Transfer:
        amount: str
        to: str

    spec = define_capability(
        "transfer",
        "",
        lambda p: CapabilityBinding(
            recipient="bank",
            resource=p.to,
            texts=(f"Transfer {p.amount}",),
            artifact_refs=("artifact://memo",),
            external_urls=("https://bank.example/tx",),
            data_labels=("financial",),
        ),
    )
    ctx = DecideContext.from_payload(
        {
            "sessionId": "s1",
            "execId": "e1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "factsThrough": "0",
            "capabilities": [{"capabilityId": "transfer", "capabilityVersion": "v2"}],
        }
    )
    intent = spec.intent("i1", Transfer(amount="500", to="acct-1"), ctx=ctx)
    assert intent["capabilityVersion"] == "v2"
    assert intent["recipient"] == "bank"
    assert intent["resource"] == "acct-1"
    assert len(intent["safetyProjection"]["payloadSha256"]) == 64
    assert intent["artifactRefs"] == ["artifact://memo"]
    assert intent["dataLabels"] == ["financial"]

    with pytest.raises(ValueError, match="resolved version"):
        spec.intent("i1", Transfer(amount="1", to="a"))

    pinned = define_capability("transfer", "v1", lambda p: CapabilityBinding(recipient="bank", resource=p.to))
    with pytest.raises(ValueError, match="version mismatch"):
        pinned.intent("i1", Transfer(amount="1", to="a"), ctx=ctx)
