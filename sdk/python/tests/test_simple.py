"""Unit tests for the progressive SimpleAgent Python helper."""

from __future__ import annotations

import json

from starlette.testclient import TestClient

import yanshi
import yanshi.simple as yanshi_simple
from yanshi import DraftStream, SimpleAgent


def test_latest_user_text_removed() -> None:
    assert not hasattr(yanshi, "latest_user_text")
    assert not hasattr(yanshi_simple, "latest_user_text")


def test_simple_agent_streams_draft_and_commits_output() -> None:
    agent = SimpleAgent()

    @agent.on_message
    async def handle(text: str, draft: DraftStream) -> str:
        await draft.send_delta("working... ")
        return f"reply:{text}"

    client = TestClient(agent.asgi())
    neg = client.post("/negotiate", json={"protocolMajor": 1, "guaranteeTier": "TIER_L0_MEDIATED"})
    assert neg.status_code == 200
    assert neg.json()["guaranteeTier"] == "TIER_L0_MEDIATED"

    decide_req = {
        "sessionId": "s1",
        "execId": "e1",
        "bizVersion": "v1",
        "execEpoch": "1",
        "stateRev": "0",
        "factsThrough": "1",
        "consumedSeq": "0",
        "newFacts": [
            {
                "sessionId": "s1",
                "seq": "1",
                "inputAccepted": {"execId": "e1", "input": [{"text": {"text": "he"}}, {"text": {"text": "llo"}}]},
            }
        ],
    }
    resp = client.post("/decide", json=decide_req, headers={"Accept": "application/x-ndjson"})
    assert resp.status_code == 200
    lines = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
    assert lines[0] == {"delta": {"text": "working... "}}
    proposal = lines[-1]["proposal"]
    assert proposal["intents"][0]["kind"] == "EFFECT_KIND_OUTPUT"
    assert proposal["intents"][0]["recipient"] == "end_user"
    assert proposal["intents"][0]["safetyProjection"]["texts"] == ["reply:he\nllo"]
    assert proposal["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
