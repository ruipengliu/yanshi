from __future__ import annotations

import asyncio
import io
import json
import urllib.error
from pathlib import Path
from unittest.mock import patch

import pytest

from yanshi import KernelClient, KernelStatusError, KernelTransportError, is_status, new_input_id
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
        raw = client.get_session("s1")
        assert raw["parent"] is None and raw["seq"] == SEQ
        session = decode_message(raw, "GetSessionResponse")
        assert session["seq"] == SEQ
        execution, = session["executions"]
        assert execution["execEpoch"] == 2**64 - 1 and execution["stateRev"] == SEQ - 1
        assert execution["waiting"] == execution["waitingAll"][0]
        assert [wait["effectId"] for wait in execution["waitingAll"]] == ["a", "b"]
        assert client.list_targets()[0]["max_revisions"] == 2**64 - 1
        audit = decode_message(VECTORS["audit"], "ListEventsResponse")
        assert audit["nextAfter"] == 2**53 - 1 and audit["auditThrough"] == 2**64 - 1
        events = client.list_events("s1")
        assert events["next_after"] == SEQ
        page = decode_message(events, "ListEventsResponse")
        assert page["nextAfter"] == page["events"][0]["seq"] == SEQ
        assert page["supersededExecs"] == ["e0", "e2"]
        assert client.get_input_status("s1", "missing") == {"found": False, "as_of_seq": str(SEQ)}
        hit = decode_message(client.input_status("s1", "i1"), "InputStatusResponse")
        assert hit["found"] and hit["execEpoch"] == 2**64 - 1
        assert hit["asOfSeq"] == SEQ and hit["acceptedSeq"] == SEQ - 1
        assert hit["calls"]["writesWithoutResult"] == 1
        assert hit["sinceAcceptance"]["attemptsWithoutPriorSuspend"] == 2
        assert hit["sinceAcceptance"]["calls"]["writesWithoutResult"] == 0
        with pytest.raises(KernelStatusError) as exc:
            client.get_input_status("s1", "duplicate")
        err = exc.value
        assert (err.status, err.code, err.reason) == (409, "conflict", "input_accepted_more_than_once")
        assert VECTORS["error"]["error"] not in str(err)
        assert is_status(err, "conflict", "input_accepted_more_than_once") and is_status(err, "conflict")
        assert not is_status(err, "conflict", "wrong") and not is_status(err, "")
        assert asyncio.run(client.ainput_status("s1", "i1")) == VECTORS["hit"]


def test_keyed_text_and_input_evidence() -> None:
    client = KernelClient("https://example.invalid")
    key = new_input_id()
    assert key.startswith("in_") and key != new_input_id()
    with patch.object(client, "_request_json", return_value={"exec_id": "e1"}) as post:
        assert client.submit_text("s1", "hello", input_id=key) == "e1"
        assert asyncio.run(client.asubmit_text("s1", "hello", input_id=key)) == "e1"
        assert [c.kwargs["body"] for c in post.call_args_list] == [{"input_id": key, "text": "hello"}] * 2
        client.submit_text("s1", "hello")
        assert post.call_args.kwargs["body"]["input_id"].startswith("in_")
        with pytest.raises(ValueError):
            client.submit_text("s1", "hello", input_id="")
    for doc in [
        VECTORS["hit"] | {"since_acceptance": {}},
        VECTORS["miss"] | {"calls": {}},
        VECTORS["hit"] | {"input_id": "other"},
        VECTORS["hit"] | {"calls": {}},
        VECTORS["hit"] | {"accepted_seq": "0"},
    ]:
        with patch.object(client, "_request_json", return_value=doc), pytest.raises(KernelTransportError):
            client.input_status("s1", "i1")
