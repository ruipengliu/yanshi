"""Unit and live conformance tests for the async pure-L0 ``yanshi`` Python SDK."""

from __future__ import annotations

import json
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import uvicorn
from starlette.testclient import TestClient

from yanshi import (
    DecideContext,
    DeciderApp,
    DraftStream,
    ModelGatewayClient,
    capability_intent,
    child_execution_intent,
    interaction_intent,
    jcs_sha256,
    output_intent,
    tool,
)


def _start_app(app: DeciderApp) -> tuple[str, uvicorn.Server, threading.Thread]:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while not server.started and time.time() < deadline:
        time.sleep(0.05)
    assert server.started
    return f"http://127.0.0.1:{port}", server, thread


def _post_json(url: str, payload: dict[str, object], headers: dict[str, str] | None = None) -> tuple[int, str, str]:
    req_headers = {"Content-Type": "application/json"}
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=req_headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.headers.get("content-type", ""), resp.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        return err.code, err.headers.get("content-type", ""), err.read().decode("utf-8")


def test_tool_schema_and_jcs_binding() -> None:
    @tool(version="v2", idempotent=True)
    def lookup_order(order_id: str, include_items: bool = False, tags: list[str] | None = None) -> str:
        """Fetch an order by ID."""
        return order_id

    spec = lookup_order.yanshi_tool
    assert spec.name == "lookup_order"
    assert spec.version == "v2"
    assert spec.idempotent is True
    assert spec.input_schema["required"] == ["order_id"]
    assert spec.input_schema["properties"]["include_items"] == {"type": "boolean"}
    assert spec.input_schema["properties"]["tags"] == {"type": "array", "items": {"type": "string"}}

    intent = spec.to_intent("i1", {"order_id": "A1", "b": 2}, recipient="orders")
    _, d1 = jcs_sha256({"b": 2, "order_id": "A1"})
    assert intent["kind"] == "EFFECT_KIND_CAPABILITY"
    assert intent["safetyProjection"]["payloadSha256"] == d1

    assert output_intent("o1", "hello")["kind"] == "EFFECT_KIND_OUTPUT"
    assert capability_intent("c1", "ping", {"n": 1})["kind"] == "EFFECT_KIND_CAPABILITY"
    assert interaction_intent("x1", {"q": "ok?"})["kind"] == "EFFECT_KIND_INTERACTION"
    assert child_execution_intent("k1", "helper", {"task": "run"})["kind"] == "EFFECT_KIND_CHILD_EXECUTION"


def test_decider_app_negotiate_unary_and_ndjson() -> None:
    app = DeciderApp()

    @app.decide
    async def handle(ctx: DecideContext, draft: DraftStream):
        txt = ctx.last_user_text() or "empty"
        await draft.send_delta(text="Hello ", reasoning="plan")
        await draft.send_delta(text=txt)
        return ctx.proposal().reply(f"Hello {txt}").done()

    base, server, thread = _start_app(app)
    try:
        code, _, body = _post_json(
            f"{base}/negotiate",
            {"protocolMajor": 2, "protocolMinor": 0, "guaranteeTier": "TIER_L0_MEDIATED"},
        )
        assert code == 200
        assert json.loads(body)["guaranteeTier"] == "TIER_L0_MEDIATED"

        code, _, body = _post_json(f"{base}/negotiate", {"protocolMajor": 1})
        assert code == 422
        assert json.loads(body)["rejectionCode"] == "unsupported_protocol"

        decide_req = {
            "sessionId": "s1",
            "execId": "e1",
            "execEpoch": "1",
            "bizVersion": "v1",
            "consumedSeq": "1",
            "stateRev": "0",
            "factsThrough": "2",
            "newFacts": [{"sessionId": "s1", "seq": "2", "inputAccepted": {"input": [{"text": {"text": "world"}}]}}],
        }

        code, _, body = _post_json(f"{base}/decide", decide_req)
        assert code == 200
        prop = json.loads(body)
        assert prop["execId"] == "e1"
        assert prop["control"]["kind"] == "EXECUTION_CONTROL_KIND_DONE"
        assert len(prop["intents"]) == 1

        code, ct, body = _post_json(f"{base}/decide", decide_req, headers={"Accept": "application/x-ndjson"})
        assert code == 200
        assert "application/x-ndjson" in ct
        lines = [json.loads(line) for line in body.strip().splitlines()]
        assert lines[0] == {"delta": {"text": "Hello ", "reasoning": "plan"}}
        assert lines[1] == {"delta": {"text": "world"}}
        assert lines[2]["proposal"]["execId"] == "e1"
    finally:
        server.should_exit = True
        thread.join(timeout=5)


def test_decider_rejects_malformed_requests() -> None:
    def unexpected_handler(ctx: DecideContext):
        pytest.fail("malformed request reached the handler")

    cases = {
        "negotiate": [
            b'{"protocolMajor":2,"unknown":true}',
            b'{"protocolMajor":2,"protocolMajor":2}',
            b'{"protocolMajor":2,"protocol_major":2}',
            b'{"protocolMajor":2,"protocolMinor":NaN}',
            b'{"protocolMajor":2,"protocolMinor":4294967296}',
            b'{"protocolMajor":2,"guaranteeTier":999}',
            b'{"protocolMajor":2,"requiredSemantics":[{}]}',
        ],
        "decide": [
            b'{"newFacts":[{"inputAccepted":{"unknown":true}}]}',
            b'{"execId":"a","execId":"b"}',
            b'{"newFacts":[{"seq":1,"seq":1}]}',
            b'{"execEpoch":"1","exec_epoch":"1"}',
            b'{"stateRev":NaN}',
            b'{"newFacts":[{"decisionMade":{"confidence":Infinity}}]}',
            b'{"newFacts":[{"envelope":{"provenance":"UNKNOWN"}}]}',
            b'{"newFacts":[{"callTranscript":{"playback":999}}]}',
            b'{"newFacts":[{"inputAccepted":{},"executionStarted":{}}]}',
            b'{"execEpoch":"18446744073709551616"}',
            b'{"stateRev":true}',
            b'{"factsThrough":1.5}',
            b'{"allowedModels":"wrong"}',
        ],
    }
    with TestClient(DeciderApp(unexpected_handler)) as client:
        for route, bodies in cases.items():
            for body in bodies:
                response = client.post(f"/{route}", content=body, headers={"Content-Type": "application/json"})
                assert response.status_code == 400, (route, body)


def test_decide_context_validates_and_normalizes_payload() -> None:
    payload = {
        "session_id": "s", "exec_id": "e", "exec_epoch": "2", "biz_version": "v1", "facts_through": "1",
        "new_facts": [{"session_id": "s", "seq": "1", "call_transcript": {"playback": 1}}],
    }
    ctx = DecideContext.from_payload(payload)
    assert ctx.raw is payload
    assert ctx.exec_id == "e" and ctx.exec_epoch == 2
    assert ctx.new_facts == [{"sessionId": "s", "seq": 1, "callTranscript": {"playback": "PLAYBACK_CONFIRMED"}}]
    for invalid in ({"execEpoch": -1}, {"stateRev": "1e0"}, {"newFacts": [{"inputAccepted": {}, "callEnded": {}}]}):
        with pytest.raises(ValueError):
            DecideContext.from_payload({**payload, **invalid})


def test_model_gateway_client_forwards_step_token_and_traceparent() -> None:
    captured: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            captured["path"] = self.path
            captured["auth"] = self.headers.get("Authorization", "")
            captured["tp"] = self.headers.get("traceparent", "")
            body = json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            return

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        gw = ModelGatewayClient(f"http://127.0.0.1:{srv.server_port}")
        tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        res = gw.chat_completions(
            step_token="st_123",
            model="echo/any",
            messages=[{"role": "user", "content": "hi"}],
            traceparent=tp,
        )
        assert res["choices"][0]["message"]["content"] == "ok"
        assert captured == {
            "path": "/v2/model/chat/completions",
            "auth": "Bearer st_123",
            "tp": tp,
        }
    finally:
        srv.shutdown()
        srv.server_close()
        t.join()


def test_async_decider_ergonomics_and_model_stream() -> None:
    import asyncio
    import base64

    from yanshi import HTTPExecutionChecker

    # Enriched DecideContext + ProposalBuilder state/wait_timer/continue_step
    ctx = DecideContext.from_payload(
        {
            "sessionId": "s1",
            "execId": "e1",
            "execEpoch": "1",
            "stateRev": "2",
            "factsThrough": "4",
            "bizVersion": "v1",
            "newFacts": [{"sessionId": "s1", "seq": "3"}, {"sessionId": "s1", "seq": "4"}],
            "exactSnapshot": base64.b64encode(b"snap-bytes").decode("ascii"),
            "bizStateVersion": "v3",
            "capabilities": [{"capabilityId": "c1", "capabilityVersion": "1"}],
            "validSummaries": [{"summaryId": "sum1", "fromSeq": "1", "throughSeq": "2"}],
            "activeDataLabels": ["pii"],
            "supersededFacts": [{"fromSeq": "1", "throughSeq": "2"}],
        }
    )
    assert ctx.exact_snapshot == b"snap-bytes"
    assert ctx.biz_state_version == "v3"
    assert ctx.capabilities[0]["capabilityId"] == "c1"
    assert ctx.valid_summaries[0]["summaryId"] == "sum1"
    assert ctx.active_data_labels == ["pii"]
    assert ctx.superseded_facts == [{"fromSeq": 1, "throughSeq": 2}]

    prop_timer = ctx.proposal().state(b"next", biz_state_version="v4").wait_timer("2026-12-26T00:00:00Z").build()
    assert base64.b64decode(prop_timer["newExactSnapshot"]) == b"next"
    assert prop_timer["bizStateVersion"] == "v4"
    assert prop_timer["control"] == {"kind": "EXECUTION_CONTROL_KIND_WAIT_TIMER", "resumeAt": "2026-12-26T00:00:00Z"}

    prop_cont = ctx.proposal().state(artifact_ref="artifact://x").continue_step().build()
    assert prop_cont["newExactSnapshotArtifactRef"] == "artifact://x"
    assert prop_cont["control"] == {"kind": "EXECUTION_CONTROL_KIND_CONTINUE"}

    # Body limit enforcement (413)
    def ok_handler(c: DecideContext):
        return c.proposal().done()

    with TestClient(DeciderApp(ok_handler, max_body_bytes=64)) as client:
        resp = client.post("/decide", content=b"{" + b" " * 100 + b"}", headers={"Content-Type": "application/json"})
        assert resp.status_code == 413

    # SSE model gateway + acheck_execution
    class SSEHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            if self.path == "/v2/internal/effects/check-execution":
                body = json.dumps(
                    {
                        "requestId": "chk1",
                        "authorized": True,
                        "revocationEpoch": 1,
                        "validUntil": "2026-12-26T00:00:00Z",
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n')
            self.wfile.write(b": keepalive\n\n")
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"!"}}]}\n\n')
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()

        def log_message(self, format: str, *args: object) -> None:
            return

    srv = HTTPServer(("127.0.0.1", 0), SSEHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        gw = ModelGatewayClient(base)
        checker = HTTPExecutionChecker(f"{base}/v2/internal/effects/check-execution", "tok")

        async def run() -> None:
            chunks = [
                c
                async for c in gw.astream_chat_completions(
                    step_token="st",
                    model="echo/any",
                    messages=[{"role": "user", "content": "hi"}],
                )
            ]
            assert [c["choices"][0]["delta"]["content"] for c in chunks] == ["hi", "!"]
            chk = await checker.acheck_execution({"requestId": "chk1"})
            assert chk["authorized"] is True

        asyncio.run(run())
    finally:
        srv.shutdown()
        srv.server_close()
        t.join()


def test_live_yanshi_conformance_against_python_decider() -> None:
    app = DeciderApp()

    @app.decide
    async def handle(ctx: DecideContext, draft: DraftStream):
        reply = f"python-ok: {ctx.last_user_text()}"
        await draft.send_delta(text=reply)
        return ctx.proposal().reply(reply).done()

    base, server, thread = _start_app(app)
    try:
        repo_root = Path(__file__).resolve().parents[3]
        proc = subprocess.run(
            ["go", "run", "./cmd/yanshi", "conformance", "-decider-url", base],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert proc.returncode == 0, f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        assert "[PASS] negotiate" in proc.stdout
        assert "[PASS] single_turn_execution" in proc.stdout
        assert "[PASS] idempotent_decide_replay" in proc.stdout
        assert "[PASS] multi_turn_followup" in proc.stdout
        assert "[PASS] step_token_model_gate" in proc.stdout
    finally:
        server.should_exit = True
        thread.join(timeout=5)


def test_proposal_builder_default_barrier_upgrades() -> None:
    ctx = DecideContext.from_payload(
        {
            "sessionId": "s1",
            "execId": "e1",
            "bizVersion": "v1",
            "execEpoch": "1",
            "stateRev": "2",
            "consumedSeq": "5",
            "factsThrough": "5",
        }
    )
    assert ctx.proposal().reply("ok").done().build()["barrier"] == "COMMIT_BARRIER_NO_UNCONSUMED_FACTS"
    assert ctx.proposal().wait_effects().build()["barrier"] == "COMMIT_BARRIER_NO_UNCONSUMED_FACTS"
    assert ctx.proposal().wait_timer("2026-01-01T00:00:00Z").build()["barrier"] == "COMMIT_BARRIER_NO_UNCONSUMED_FACTS"
    assert (
        ctx.proposal().reply("step").continue_step().build()["barrier"]
        == "COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS"
    )
    assert ctx.proposal().state(b"snap").continue_step().build()["barrier"] == "COMMIT_BARRIER_STATE_ONLY"
    assert (
        ctx.proposal().with_barrier("COMMIT_BARRIER_STATE_ONLY").done().build()["barrier"]
        == "COMMIT_BARRIER_STATE_ONLY"
    )


def test_model_gateway_rejects_redirect_inline_error_and_missing_done() -> None:
    import asyncio

    from yanshi.modelgw import ModelGatewayError

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            if self.path.startswith("/redirect"):
                self.send_response(307)
                self.send_header("Location", "http://127.0.0.1:1/leak")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            if self.path.startswith("/inline-err"):
                self.wfile.write(b'data: {"error":{"code":"upstream","message":"boom"}}\n\n')
            else:
                self.wfile.write(b'data: {"choices":[{"delta":{"content":"part"}}]}\n\n')
            self.wfile.flush()

        def log_message(self, format: str, *args: object) -> None:
            return

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        with pytest.raises(ModelGatewayError, match="redirect"):
            ModelGatewayClient(f"{base}/redirect").chat_completions(
                step_token="secret", model="m", messages=[{"role": "user", "content": "hi"}]
            )

        async def collect(prefix: str) -> None:
            gw = ModelGatewayClient(f"{base}/{prefix}")
            async for _ in gw.astream_chat_completions(
                step_token="secret", model="m", messages=[{"role": "user", "content": "hi"}]
            ):
                pass

        with pytest.raises(ModelGatewayError, match="boom"):
            asyncio.run(collect("inline-err"))
        with pytest.raises(ModelGatewayError, match="DONE"):
            asyncio.run(collect("truncated"))
    finally:
        srv.shutdown()
        srv.server_close()
        t.join()


