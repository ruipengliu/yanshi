"""Cross-language SSOT golden contract tests for effects, errors, and workflow transitions."""

from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path
from typing import Any

import pytest

from yanshi import (
    DecideContext,
    EffectOutcome,
    Workflow,
    WorkflowRunner,
    cancel_intent,
    match_effect_outcome,
    output_intent,
)
from yanshi.workflow import _stable_id

REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_testdata(*parts: str) -> dict[str, Any]:
    return json.loads((REPO_ROOT / "testdata" / Path(*parts)).read_text(encoding="utf-8"))


def test_effect_outcomes_golden_contract() -> None:
    doc = _load_testdata("effects", "outcomes.json")

    for st in doc["outcome_states"]:
        outcome = EffectOutcome(effect_id="eff_state", outcome_knowledge=st["proto"])
        matched = match_effect_outcome(
            outcome,
            pending=lambda _: "pending",
            succeeded=lambda _, __: "succeeded",
            failed_confirmed=lambda _: "failed_confirmed",
            unknown=lambda _: "unknown",
            conflicted_review=lambda _: "conflicted_review",
        )
        assert matched == st["name"]

    for tc in doc["inline_completeness"]:
        inline_body = None
        if tc["has_body"]:
            inline_body = {
                "isError": tc["is_error"],
                "truncated": tc["truncated"],
                "content": [{"text": {"text": "ok"}}],
            }
        ctx = DecideContext.from_payload(
            {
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
                        "effectEvidenceRecorded": {
                            "effectId": tc["effect_id"],
                            "outcomeKnowledge": tc["knowledge"],
                            "evidenceRef": tc["evidence_ref"],
                            "evidenceSha256": tc["evidence_sha256"],
                        },
                    }
                ],
                "effectResults": [
                    {
                        "effectId": tc["effect_id"],
                        "evidenceRef": tc["evidence_ref"],
                        "evidenceSha256": tc["evidence_sha256"],
                        "inlineOmitted": tc["inline_omitted"],
                        **({"inlineBody": inline_body} if inline_body is not None else {}),
                    }
                ],
            }
        )
        got = ctx.successful_inline_result(tc["effect_id"])
        assert (got is not None) is tc["want_complete"], tc["name"]


def test_workflow_transitions_golden_contract() -> None:
    doc = _load_testdata("workflow", "transitions.json")

    for tc in doc["stable_ids"]:
        ctx = DecideContext.from_payload(
            {
                "sessionId": "ses_1",
                "execId": tc["exec_id"],
                "bizVersion": "v1",
                "execEpoch": "1",
                "stateRev": str(tc["state_rev"]),
                "consumedSeq": "0",
                "factsThrough": "0",
            }
        )
        assert _stable_id(tc["prefix"], ctx, *tc["keys"]) == tc["want_id"], tc["name"]

    wf = Workflow(biz_version="v1", biz_state_version="v1").step("s1", lambda s: s.done())
    runner = WorkflowRunner(wf)
    for tc in doc["invalid_checkpoints"]:
        encoded = base64.b64encode(tc["json"].encode("utf-8")).decode("ascii")
        ctx = DecideContext.from_payload(
            {
                "sessionId": "ses_1",
                "execId": "exec_1",
                "bizVersion": "v1",
                "bizStateVersion": "v1",
                "execEpoch": "1",
                "stateRev": "1",
                "consumedSeq": "0",
                "factsThrough": "0",
                "exactSnapshot": encoded,
            }
        )
        with pytest.raises(ValueError):
            asyncio.run(runner.handle_decide(ctx))


def test_error_codes_golden_contract_schema() -> None:
    doc = _load_testdata("errors", "codes.json")
    seen: set[str] = set()
    for row in doc["codes"]:
        assert row["key"] not in seen
        seen.add(row["key"])
        assert 400 <= row["http_status"] <= 599
        assert row["http_code"]
        assert isinstance(row["retryable"], bool)


def test_decider_last_user_text_and_cancel_intent_golden_contract() -> None:
    doc = _load_testdata("decider", "last_user_text.json")
    for tc in doc["last_user_text_cases"]:
        ctx = DecideContext.from_payload(tc["request"])
        assert ctx.last_user_text() == tc["want"], tc["name"]

    c = doc["cancel_intent_case"]
    assert cancel_intent(c["intent_id"], c["target_effect_id"]) == c["want"]

    # Whitespace-only strings are preserved (len > 0), empty strings skipped, non-strings ignored.
    ctx_edge = DecideContext(
        raw={},
        session_id="s1",
        exec_id="e1",
        biz_version="v1",
        consumed_seq=0,
        exec_epoch=1,
        state_rev=0,
        facts_through=1,
        step_token="",
        new_facts=[
            {
                "inputAccepted": {
                    "input": [
                        {"text": {"text": ""}},
                        {"text": {"text": " "}},
                        {"text": {"text": 123}},
                        {"text": {"text": "tail"}},
                    ]
                }
            }
        ],
        effect_results=[],
    )
    assert ctx_edge.last_user_text() == " \ntail"

    # Voice residue parameter speech_text must not exist on output_intent.
    with pytest.raises(TypeError):
        output_intent("o1", "hello", speech_text="legacy")  # type: ignore[call-arg]
