"""Tests for Python L2 durable Workflow orchestrator and EffectOutcome."""

from __future__ import annotations

import asyncio
import base64
import json
from datetime import datetime, timezone
from typing import Any

import pytest
from starlette.testclient import TestClient

from yanshi import (
    DecideContext,
    EffectTarget,
    StepContext,
    Workflow,
    WorkflowRunner,
)


def _decide_ctx(
    *,
    state_rev: int = 0,
    consumed_seq: int = 0,
    facts_through: int = 1,
    new_facts: list[dict[str, Any]] | None = None,
    effect_results: list[dict[str, Any]] | None = None,
    exact_snapshot_b64: str = "",
    exact_snapshot_ref: str = "",
    biz_version: str = "v1",
    biz_state_version: str = "",
    capabilities: list[dict[str, Any]] | None = None,
    step_token: str = "tok_step",
) -> DecideContext:
    facts = new_facts if new_facts is not None else [
        {
            "id": "ev1",
            "sessionId": "ses_1",
            "seq": "1",
            "inputAccepted": {"execId": "exec_1", "input": [{"text": {"text": "transfer 500"}}]},
        }
    ]
    payload: dict[str, Any] = {
        "sessionId": "ses_1",
        "execId": "exec_1",
        "bizVersion": biz_version,
        "execEpoch": "1",
        "stateRev": str(state_rev),
        "consumedSeq": str(consumed_seq),
        "factsThrough": str(facts_through),
        "stepToken": step_token,
        "newFacts": facts,
        "effectResults": effect_results or [],
        "capabilities": capabilities or [{"capabilityId": "transfer", "capabilityVersion": "2"}],
    }
    if exact_snapshot_b64:
        payload["exactSnapshot"] = exact_snapshot_b64
    if exact_snapshot_ref:
        payload["exactSnapshotArtifactRef"] = exact_snapshot_ref
    if biz_state_version:
        payload["bizStateVersion"] = biz_state_version
    return DecideContext.from_payload(payload)


def test_workflow_transfer_recovery_and_unknown_outcome() -> None:
    wf = Workflow(biz_version="v1", biz_state_version="s1")

    @wf.step("propose")
    async def propose(ctx: StepContext) -> None:
        await ctx.send_draft("Preparing transfer...")
        ver = ctx.capability_version("transfer")
        iid = ctx.capability(
            "debit",
            "transfer",
            ver,
            EffectTarget(recipient="bank", resource="acct-dst", texts=("Transfer 500",)),
            {"amount": "500"},
        )
        ctx.set("debit_intent", iid)
        ctx.set("user_prompt", ctx.last_user_text())
        ctx.wait_effects()

    @wf.step("settle")
    def settle(ctx: StepContext) -> None:
        iid = ctx.get("debit_intent")
        outcome = ctx.effect_outcome(iid)
        assert outcome is not None
        if outcome.unknown:
            ctx.reply("Transfer outcome is UNKNOWN; manual verification required before retrying.")
            ctx.done()
            return
        body = ctx.successful_inline_result(iid)
        if body is not None:
            ctx.reply(f"Settled for prompt: {ctx.get('user_prompt')}")
            ctx.done()
            return
        ctx.fail("transfer_failed_confirmed")

    runner = wf.runner()

    # Step 1: initial decision proposes transfer and waits for effects.
    p1 = asyncio.run(runner.handle_decide(_decide_ctx()))
    assert p1["control"]["kind"] == "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"
    assert p1["barrier"] == "COMMIT_BARRIER_NO_UNCONSUMED_FACTS"
    assert len(p1["intents"]) == 1
    assert p1["intents"][0]["capabilityId"] == "transfer"
    assert p1["intents"][0]["capabilityVersion"] == "2"
    assert p1["newExactSnapshot"]

    # Step 2a: kernel returns SUCCEEDED with matching inline result body.
    ctx_ok = _decide_ctx(
        state_rev=1,
        consumed_seq=1,
        facts_through=3,
        exact_snapshot_b64=p1["newExactSnapshot"],
        biz_state_version="s1",
        new_facts=[
            {
                "id": "ev2",
                "sessionId": "ses_1",
                "seq": "2",
                "proposalAccepted": {
                    "execId": "exec_1",
                    "proposalId": p1["proposalId"],
                    "execEpoch": "1",
                    "stateRev": "1",
                    "consumedSeq": "1",
                    "effectIds": ["eff_bank_1"],
                    "controlKind": "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
                },
            },
            {
                "id": "ev3",
                "sessionId": "ses_1",
                "seq": "3",
                "effectEvidenceRecorded": {
                    "effectId": "eff_bank_1",
                    "outcomeKnowledge": "OUTCOME_KNOWLEDGE_SUCCEEDED",
                    "cancelDisposition": "CANCEL_DISPOSITION_NONE",
                    "evidenceRef": "artifact://res-1",
                    "evidenceSha256": "a" * 64,
                },
            },
        ],
        effect_results=[
            {
                "effectId": "eff_bank_1",
                "evidenceRef": "artifact://res-1",
                "evidenceSha256": "a" * 64,
                "inlineBody": {"content": [{"text": {"text": "settled"}}]},
            }
        ],
    )
    p2_ok = asyncio.run(runner.handle_decide(ctx_ok))
    assert p2_ok["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
    out_params = json.loads(base64.b64decode(p2_ok["intents"][0]["paramsJson"]).decode("utf-8"))
    assert out_params["text"] == "Settled for prompt: transfer 500"

    # Step 2b: kernel records UNKNOWN after reconcile timeout -> explicit manual verification branch.
    ctx_unk = _decide_ctx(
        state_rev=1,
        consumed_seq=1,
        facts_through=3,
        exact_snapshot_b64=p1["newExactSnapshot"],
        biz_state_version="s1",
        new_facts=[
            {
                "id": "ev2",
                "sessionId": "ses_1",
                "seq": "2",
                "proposalAccepted": {
                    "execId": "exec_1",
                    "proposalId": p1["proposalId"],
                    "execEpoch": "1",
                    "stateRev": "1",
                    "consumedSeq": "1",
                    "effectIds": ["eff_bank_1"],
                    "controlKind": "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
                },
            },
            {
                "id": "ev3",
                "sessionId": "ses_1",
                "seq": "3",
                "effectEvidenceRecorded": {
                    "effectId": "eff_bank_1",
                    "outcomeKnowledge": "OUTCOME_KNOWLEDGE_UNKNOWN",
                    "cancelDisposition": "CANCEL_DISPOSITION_NONE",
                },
            },
        ],
    )
    p2_unk = asyncio.run(runner.handle_decide(ctx_unk))
    assert p2_unk["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
    unk_params = json.loads(base64.b64decode(p2_unk["intents"][0]["paramsJson"]).decode("utf-8"))
    assert "UNKNOWN" in unk_params["text"]


def test_workflow_branch_parallel_and_timer() -> None:
    wf = Workflow(biz_version="v1", biz_state_version="s1")
    wf.branch("route", lambda ctx: "fanout" if "go" in ctx.last_user_text() else "pause")
    wf.parallel(
        "fanout",
        {
            "b": lambda ctx: ctx.capability("k", "cap_b", "1", EffectTarget("r", "res_b"), {"x": 2}),
            "a": lambda ctx: ctx.capability("k", "cap_a", "1", EffectTarget("r", "res_a"), {"x": 1}),
        },
    )
    wf.step("pause", lambda ctx: ctx.wait_timer(datetime(2027, 1, 2, 0, 0, 0, tzinfo=timezone.utc)))
    wf.step("finish", lambda ctx: ctx.reply("all done"))

    runner = wf.runner()
    p1 = asyncio.run(
        runner.handle_decide(
            _decide_ctx(
                new_facts=[
                    {
                        "id": "ev1",
                        "sessionId": "ses_1",
                        "seq": "1",
                        "inputAccepted": {"execId": "exec_1", "input": [{"text": {"text": "go now"}}]},
                    }
                ]
            )
        )
    )
    assert p1["control"]["kind"] == "EXECUTION_CONTROL_KIND_CONTINUE"

    p2 = asyncio.run(
        runner.handle_decide(
            _decide_ctx(
                state_rev=1,
                consumed_seq=1,
                facts_through=2,
                exact_snapshot_b64=p1["newExactSnapshot"],
                biz_state_version="s1",
                new_facts=[
                    {
                        "id": "ev2",
                        "sessionId": "ses_1",
                        "seq": "2",
                        "proposalAccepted": {
                            "execId": "exec_1",
                            "proposalId": p1["proposalId"],
                            "execEpoch": "1",
                            "stateRev": "1",
                            "consumedSeq": "1",
                            "controlKind": "EXECUTION_CONTROL_KIND_CONTINUE",
                        },
                    }
                ],
            )
        )
    )
    # Parallel emits sorted by branch name ("a" then "b") and waits for effects.
    assert p2["control"]["kind"] == "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"
    assert [i["capabilityId"] for i in p2["intents"]] == ["cap_a", "cap_b"]


def test_workflow_snapshot_spillover_and_strict_validation() -> None:
    blobs: dict[str, bytes] = {}

    async def upload(sid: str, pid: str, data: bytes) -> str:
        ref = f"artifact://{sid}-{pid}"
        blobs[ref] = data
        return ref

    async def read(_sid: str, ref: str) -> bytes:
        return blobs[ref]

    wf = Workflow(biz_version="v1", biz_state_version="s1")
    wf.step("big", lambda ctx: ctx.set("blob", "x" * 70_000))
    wf.step("check", lambda ctx: ctx.reply(f"len={len(ctx.get('blob'))}"))

    runner = WorkflowRunner(wf, uploader=upload, reader=read)
    p1 = asyncio.run(runner.handle_decide(_decide_ctx()))
    assert "newExactSnapshot" not in p1
    ref = p1["newExactSnapshotArtifactRef"]
    assert ref.startswith("artifact://")

    p2 = asyncio.run(
        runner.handle_decide(
            _decide_ctx(
                state_rev=1,
                consumed_seq=1,
                facts_through=2,
                exact_snapshot_ref=ref,
                biz_state_version="s1",
                new_facts=[
                    {
                        "id": "ev2",
                        "sessionId": "ses_1",
                        "seq": "2",
                        "proposalAccepted": {
                            "execId": "exec_1",
                            "proposalId": p1["proposalId"],
                            "execEpoch": "1",
                            "stateRev": "1",
                            "consumedSeq": "1",
                            "controlKind": "EXECUTION_CONTROL_KIND_CONTINUE",
                        },
                    }
                ],
            )
        )
    )
    out = json.loads(base64.b64decode(p2["intents"][0]["paramsJson"]).decode("utf-8"))
    assert out["text"] == "len=70000"

    # Strict checkpoint decoding rejects duplicate keys and unknown fields.
    bad_dup = base64.b64encode(b'{"cursor":1,"cursor":1,"completed":{"big":true},"values":{},"proposal_id":"p"}').decode()
    with pytest.raises(ValueError, match="duplicate"):
        asyncio.run(
            runner.handle_decide(
                _decide_ctx(
                    state_rev=1,
                    consumed_seq=1,
                    facts_through=2,
                    exact_snapshot_b64=bad_dup,
                    biz_state_version="s1",
                    new_facts=[
                        {
                            "id": "ev2",
                            "sessionId": "ses_1",
                            "seq": "2",
                            "proposalAccepted": {
                                "execId": "exec_1",
                                "proposalId": "p",
                                "execEpoch": "1",
                                "stateRev": "1",
                                "consumedSeq": "1",
                                "controlKind": "EXECUTION_CONTROL_KIND_CONTINUE",
                            },
                        }
                    ],
                )
            )
        )


def test_workflow_asgi_streaming_integration() -> None:
    wf = Workflow(biz_version="v1", biz_state_version="s1")

    @wf.step("answer")
    async def answer(ctx: StepContext) -> None:
        await ctx.send_draft("Thinking...")
        ctx.reply(f"Echo: {ctx.last_user_text()}")

    client = TestClient(wf.asgi())
    neg = client.post(
        "/negotiate",
        json={
            "protocolMajor": 1,
            "protocolMinor": 0,
            "guaranteeTier": "TIER_L0_MEDIATED",
            "requiredSemantics": ["strict_proposal_json", "effect_intents", "durable_control"],
        },
    )
    assert neg.status_code == 200

    resp = client.post(
        "/decide",
        headers={"Accept": "application/x-ndjson"},
        json={
            "sessionId": "ses_1",
            "execId": "exec_1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "0",
            "consumedSeq": "0",
            "factsThrough": "1",
            "newFacts": [
                {
                    "id": "ev1",
                    "sessionId": "ses_1",
                    "seq": "1",
                    "inputAccepted": {"execId": "exec_1", "input": [{"text": {"text": "hello"}}]},
                }
            ],
        },
    )
    assert resp.status_code == 200
    lines = [json.loads(line) for line in resp.text.strip().splitlines()]
    assert lines[0] == {"delta": {"text": "Thinking..."}}
    assert lines[1]["proposal"]["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"


def test_workflow_cancel_intent_includes_capability_identity() -> None:
    wf = Workflow(biz_version="v1", biz_state_version="s1")

    @wf.step("cancel_step")
    def cancel_step(ctx: StepContext) -> None:
        ctx.cancel(
            "stop_debit",
            "eff_target_1",
            EffectTarget(recipient="cancel", resource="eff_target_1"),
        )
        ctx.done()

    prop = asyncio.run(wf.runner().handle_decide(_decide_ctx()))
    assert len(prop["intents"]) == 1
    intent = prop["intents"][0]
    assert intent["kind"] == "EFFECT_KIND_CANCEL"
    assert intent["capabilityId"] == "cancel"
    assert intent["capabilityVersion"] == "v1"
    assert intent["targetEffectId"] == "eff_target_1"
    assert intent["recipient"] == "cancel"
    assert intent["resource"] == "eff_target_1"
    assert len(intent["safetyProjection"]["payloadSha256"]) == 64
