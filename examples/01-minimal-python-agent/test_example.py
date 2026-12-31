"""Smoke test guarding examples/01-minimal-python-agent in CI."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

from starlette.testclient import TestClient


def _load_app():
    path = Path(__file__).parent / "app.py"
    spec = importlib.util.spec_from_file_location("example01_app", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.app


def test_minimal_python_agent_example() -> None:
    client = TestClient(_load_app())
    neg = client.post("/negotiate", json={"protocolMajor": 1, "guaranteeTier": "TIER_L0_MEDIATED"})
    assert neg.status_code == 200

    resp = client.post(
        "/decide",
        headers={"Accept": "application/x-ndjson"},
        json={
            "sessionId": "demo-1",
            "execId": "exec-1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "0",
            "factsThrough": "1",
            "consumedSeq": "0",
            "newFacts": [
                {
                    "sessionId": "demo-1",
                    "seq": "1",
                    "inputAccepted": {"execId": "exec-1", "input": [{"text": {"text": "ping"}}]},
                }
            ],
        },
    )
    assert resp.status_code == 200
    lines = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
    assert lines[0] == {"delta": {"text": "Processing request... "}}
    assert lines[-1]["proposal"]["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
