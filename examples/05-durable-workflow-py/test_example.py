"""Smoke test guarding examples/05-durable-workflow-py in CI."""

from __future__ import annotations

import base64
import importlib.util
import json
from pathlib import Path

from starlette.testclient import TestClient


def _load_app():
    path = Path(__file__).parent / "app.py"
    spec = importlib.util.spec_from_file_location("example05_app", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.app


def test_durable_workflow_py_example() -> None:
    client = TestClient(_load_app())
    neg = client.post("/negotiate", json={"protocolMajor": 1, "guaranteeTier": "TIER_L0_MEDIATED"})
    assert neg.status_code == 200

    # Step 1: propose transfer and stream draft delta.
    r1 = client.post(
        "/decide",
        headers={"Accept": "application/x-ndjson"},
        json={
            "sessionId": "demo-wf-1",
            "execId": "exec-1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "0",
            "factsThrough": "1",
            "consumedSeq": "0",
            "capabilities": [{"capabilityId": "transfer", "capabilityVersion": "2"}],
            "newFacts": [
                {
                    "sessionId": "demo-wf-1",
                    "seq": "1",
                    "inputAccepted": {"execId": "exec-1", "input": [{"text": {"text": "Pay vendor 500"}}]},
                }
            ],
        },
    )
    assert r1.status_code == 200
    lines = [json.loads(line) for line in r1.text.splitlines() if line.strip()]
    assert lines[0] == {"delta": {"text": "Submitting transfer for approval... "}}
    p1 = lines[-1]["proposal"]
    assert p1["control"]["kind"] == "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"
    assert p1["intents"][0]["capabilityId"] == "transfer"
    assert p1["intents"][0]["capabilityVersion"] == "2"

    # Step 2a: settled receipt.
    r2_ok = client.post(
        "/decide",
        json={
            "sessionId": "demo-wf-1",
            "execId": "exec-1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "1",
            "factsThrough": "3",
            "consumedSeq": "1",
            "exactSnapshot": p1["newExactSnapshot"],
            "bizStateVersion": "transfer-v1",
            "newFacts": [
                {
                    "sessionId": "demo-wf-1",
                    "seq": "2",
                    "proposalAccepted": {
                        "execId": "exec-1",
                        "proposalId": p1["proposalId"],
                        "execEpoch": "1",
                        "stateRev": "1",
                        "consumedSeq": "1",
                        "effectIds": ["eff-bank-1"],
                        "controlKind": "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
                    },
                },
                {
                    "sessionId": "demo-wf-1",
                    "seq": "3",
                    "effectEvidenceRecorded": {
                        "effectId": "eff-bank-1",
                        "outcomeKnowledge": "OUTCOME_KNOWLEDGE_SUCCEEDED",
                        "cancelDisposition": "CANCEL_DISPOSITION_NONE",
                        "evidenceRef": "artifact://receipt-1",
                        "evidenceSha256": "b" * 64,
                    },
                },
            ],
            "effectResults": [
                {
                    "effectId": "eff-bank-1",
                    "evidenceRef": "artifact://receipt-1",
                    "evidenceSha256": "b" * 64,
                    "inlineBody": {"content": [{"text": {"text": "settled"}}]},
                }
            ],
        },
    )
    assert r2_ok.status_code == 200
    p2_ok = r2_ok.json()
    assert p2_ok["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
    ok_text = json.loads(base64.b64decode(p2_ok["intents"][0]["paramsJson"]).decode("utf-8"))["text"]
    assert "settled" in ok_text.lower()

    # Step 2b: UNKNOWN outcome after reconcile timeout -> explicit manual check response.
    r2_unk = client.post(
        "/decide",
        json={
            "sessionId": "demo-wf-1",
            "execId": "exec-1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "1",
            "factsThrough": "3",
            "consumedSeq": "1",
            "exactSnapshot": p1["newExactSnapshot"],
            "bizStateVersion": "transfer-v1",
            "newFacts": [
                {
                    "sessionId": "demo-wf-1",
                    "seq": "2",
                    "proposalAccepted": {
                        "execId": "exec-1",
                        "proposalId": p1["proposalId"],
                        "execEpoch": "1",
                        "stateRev": "1",
                        "consumedSeq": "1",
                        "effectIds": ["eff-bank-1"],
                        "controlKind": "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
                    },
                },
                {
                    "sessionId": "demo-wf-1",
                    "seq": "3",
                    "effectEvidenceRecorded": {
                        "effectId": "eff-bank-1",
                        "outcomeKnowledge": "OUTCOME_KNOWLEDGE_UNKNOWN",
                        "cancelDisposition": "CANCEL_DISPOSITION_NONE",
                    },
                },
            ],
        },
    )
    assert r2_unk.status_code == 200
    p2_unk = r2_unk.json()
    assert p2_unk["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
    unk_text = json.loads(base64.b64decode(p2_unk["intents"][0]["paramsJson"]).decode("utf-8"))["text"]
    assert "UNKNOWN" in unk_text
