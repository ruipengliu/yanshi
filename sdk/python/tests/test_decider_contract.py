"""Run the kernel's shared v2 contract cases through the ASGI endpoints."""

import json
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from yanshi import DecideContext, DeciderApp

CASES = Path(__file__).resolve().parents[3] / "testdata" / "decider"


@pytest.mark.parametrize("case", json.loads((CASES / "negotiation.json").read_text()), ids=lambda case: case["name"])
def test_negotiation_contract(case: dict) -> None:
    tier = case.get("tier", "TIER_L0_MEDIATED")
    mandatory = case.get("mandatory", [])
    app = DeciderApp(
        guarantee_tier=tier, supported_mandatory_kinds=mandatory, mandatory_validator=lambda _: True
    )
    body = json.dumps(case["request"]).encode().ljust(case.get("bytes", 0))
    with TestClient(app) as client:
        res = client.post("/negotiate", content=body, headers={"Content-Type": "application/json"})
    assert res.status_code == case["status"]
    if res.status_code not in (200, 422):
        return
    out = res.json()
    assert out["protocolMajor"] == 1 and out.get("protocolMinor", 0) == 0
    assert out["guaranteeTier"] == tier
    assert out.get("rejectionCode", "") == case.get("code", "")
    if res.status_code == 200:
        assert out.get("supportedMandatoryKinds", []) == mandatory
        assert out.get("requiredSemantics", []) == case["request"].get("requiredSemantics", [])


@pytest.mark.parametrize("case", json.loads((CASES / "decide.json").read_text()), ids=lambda case: case["name"])
def test_decide_contract(case: dict) -> None:
    invoked = []

    def decide(ctx):
        invoked.append(ctx.exec_id)
        return ctx.proposal().done()

    with TestClient(DeciderApp(decide)) as client:
        res = client.post("/decide", json=case["request"])
    assert (res.status_code, invoked) == (case["status"], ["x"] if case["status"] == 200 else [])


REQUEST = {"sessionId": "s", "execId": "x", "bizVersion": "v1", "execEpoch": "1", "stateRev": "3"}


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("patch", [
    {"execId": "foreign"},
    {"execEpoch": "2"},
    {"expectedStateRev": "2"},
    {"consumedSeq": "1"},
    {"barrier": "COMMIT_BARRIER_UNSPECIFIED"},
    {"control": {"kind": 0}},
    {"unknown": True},
    {"mandatory": [{"kind": "unknown", "version": 1}]},
    {"intents": [{"intentId": "i", "kind": "EFFECT_KIND_CAPABILITY"}]},
    {"intents": [{"intentId": "i", "kind": "EFFECT_KIND_CANCEL"}]},
    {"intents": [{"intentId": "i", "kind": "EFFECT_KIND_OUTPUT", "sourceDependencies": [{}]}]},
    {"newExactSnapshot": "YQ==", "newExactSnapshotArtifactRef": "ref"},
    None,
])
def test_invalid_proposal_never_emitted(stream: bool, patch: dict | None) -> None:
    async def decide(ctx, draft):
        await draft.send_delta("ok")
        if patch is None:
            raise RuntimeError("sensitive_decider_error")
        return {**ctx.proposal().done().build(), **patch}

    with TestClient(DeciderApp(decide), raise_server_exceptions=False) as client:
        accept = "application/x-ndjson" if stream else "application/json"
        res = client.post("/decide", json=REQUEST, headers={"Accept": accept})
    assert "sensitive_decider_error" not in res.text
    if stream:
        assert res.status_code == 200
        assert [json.loads(line) for line in res.text.splitlines()] == [{"delta": {"text": "ok"}}]
    else:
        assert res.status_code == 500


def test_constraints_require_registered_kind_version_and_positive_validator() -> None:
    rule = {"kind": "a", "version": 1}
    request = {**REQUEST, "factsThrough": "1", "newFacts": [
        {"sessionId": "s", "seq": "1", "envelope": {"mandatory": [rule]}}
    ]}
    calls = []

    def decide(ctx):
        calls.append("decision")
        return {**ctx.proposal().done().build(), "mandatory": [rule]}

    def validate(constraint):
        calls.append(constraint["kind"])
        return constraint == {"kind": "a", "version": 1}

    with TestClient(DeciderApp(decide, supported_mandatory_kinds=["a"], mandatory_validator=validate)) as client:
        assert client.post("/decide", json=request).status_code == 200
        assert calls == ["a", "decision", "a"]
        calls.clear()
        rule["version"] = 2
        assert client.post("/decide", json=request).status_code == 422
        assert calls == ["a"]
        rule["kind"] = "other"
        assert client.post("/decide", json=request).status_code == 422
        assert calls == ["a"]


def test_decider_does_not_promise_unhandled_constraints() -> None:
    with TestClient(DeciderApp(supported_mandatory_kinds=["a"])) as client:
        res = client.post("/negotiate", json={"protocolMajor": 1, "supportedMandatoryKinds": ["a"]})
        assert res.status_code == 503


@pytest.mark.parametrize("case", json.loads((CASES / "stream.json").read_text()), ids=lambda case: case["name"])
def test_draft_response_contract(case: dict) -> None:
    overflow = False

    async def decide(ctx, draft):
        nonlocal overflow
        await draft.send_delta("ok")
        if size := case.get("size"):
            try:
                await draft.send_delta("x" * size)
            except ValueError:
                overflow = True
        return ctx.proposal().done()

    with TestClient(DeciderApp(decide)) as client:
        res = client.post("/decide", json=REQUEST, headers={"Accept": case["accept"]})
    assert res.status_code == 200
    assert len(res.content) <= 8 * 1024 * 1024
    assert (res.headers["content-type"] == "application/x-ndjson") == case["stream"]
    assert (b'"proposalId"' in res.content) == case["terminal"]
    assert overflow == case.get("overflow", False)


def test_stream_seals_after_callback() -> None:
    import asyncio

    saved = []

    async def decide(ctx, draft):
        await draft.send_delta("initial")
        saved.append(draft)
        return ctx.proposal().done()

    with TestClient(DeciderApp(decide)) as client:
        res = client.post("/decide", json=REQUEST, headers={"Accept": "application/x-ndjson"})
    assert b'"proposal"' in res.content
    with pytest.raises(RuntimeError):
        asyncio.run(saved[0].send_delta("late"))


@pytest.mark.parametrize("case", json.loads((CASES / "results.json").read_text()), ids=lambda case: case["name"])
def test_successful_inline_result(case: dict) -> None:
    facts = [
        {"sessionId": "s", "seq": i, "effectEvidenceRecorded": event}
        for i, event in enumerate(case["evidence"], 1)
    ]
    ctx = DecideContext.from_payload({
        **REQUEST, "factsThrough": len(facts), "newFacts": facts, "effectResults": case["results"]
    })
    assert (ctx.successful_inline_result("pay") is not None) == case["accepted"]
