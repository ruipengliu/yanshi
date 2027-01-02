"""Unit tests for the zero-dependency Python device node SDK."""

from __future__ import annotations

import asyncio
import json

from yanshi import NODE_SDK_VERSION, MemoryNodeLedger, NodeClient, NodeFailedConfirmedError, NodeLedgerRecord
from yanshi._proto_wire import decode_message_binary, encode_message


class FakeWS:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.inbox: asyncio.Queue[bytes] = asyncio.Queue()
        self.closed = False
        self.sent_events: list[asyncio.Event] = []

    async def send_binary(self, payload: bytes) -> None:
        self.sent.append(decode_message_binary("NodeMessage", payload))
        for ev in list(self.sent_events):
            ev.set()

    async def recv_binary(self) -> bytes:
        item = await self.inbox.get()
        if item == b"__CLOSE__":
            raise RuntimeError("closed")
        return item

    async def close(self) -> None:
        self.closed = True
        await self.inbox.put(b"__CLOSE__")

    async def deliver(self, msg: dict) -> None:
        await self.inbox.put(encode_message("GatewayMessage", msg))

    async def wait_sent(self, predicate, timeout: float = 2.0) -> dict:
        ev = asyncio.Event()
        self.sent_events.append(ev)
        try:
            deadline = asyncio.get_running_loop().time() + timeout
            while True:
                for m in self.sent:
                    if predicate(m):
                        return m
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise TimeoutError("timed out waiting for NodeMessage")
                ev.clear()
                await asyncio.wait_for(ev.wait(), timeout=remaining)
        finally:
            self.sent_events.remove(ev)


def test_proto3_wire_roundtrip() -> None:
    msg = {
        "hello": {
            "nodeId": "py-node-1",
            "businessLine": "acme",
            "endUser": "alice",
            "kind": "python",
            "capabilities": [
                {
                    "name": "ping",
                    "description": "Echo ping",
                    "paramsSchemaJson": b'{"type":"object"}',
                    "idempotent": True,
                    "risk": "RISK_LOW",
                    "timeoutSeconds": 10,
                }
            ],
            "dispatchFeatures": {
                "supportedVersions": [1],
                "approvalProof": True,
                "executionProof": True,
                "onlineExecutionCheck": True,
            },
        }
    }
    raw = encode_message("NodeMessage", msg)
    decoded = decode_message_binary("NodeMessage", raw)
    assert decoded["hello"]["nodeId"] == "py-node-1"
    assert decoded["hello"]["capabilities"][0]["name"] == "ping"
    assert decoded["hello"]["capabilities"][0]["idempotent"] is True
    assert decoded["hello"]["capabilities"][0]["risk"] == "RISK_LOW"
    assert decoded["hello"]["dispatchFeatures"]["supportedVersions"] == [1]


def test_memory_node_ledger_lifecycle() -> None:
    ledger = MemoryNodeLedger()
    claimed, existing = ledger.claim_started(
        "c1", NodeLedgerRecord(state="started", session_id="s1", updated_at=10.0, first_started_at=10.0)
    )
    assert claimed is True and existing is None
    ledger.complete_started("c1", NodeLedgerRecord(state="done", session_id="s1", updated_at=20.0))
    claimed2, existing2 = ledger.claim_started(
        "c1", NodeLedgerRecord(state="started", session_id="s1", updated_at=30.0)
    )
    assert claimed2 is False and existing2 is not None and existing2.state == "done"

    ledger.put("c2", NodeLedgerRecord(state="done", session_id="s2", updated_at=100.0))
    ledger.forget("s1")
    assert ledger.get("c1") is None
    assert ledger.get("c2") is not None

    ledger.prune(200.0)
    assert ledger.get("c2") is None


def test_node_client_dispatch_dedup_cancel_and_forget() -> None:
    async def scenario() -> None:
        ws = FakeWS()

        async def ws_factory(_url: str) -> FakeWS:
            return ws

        ledger = MemoryNodeLedger()
        node = NodeClient(
            url="ws://example.invalid/v1/connect",
            node_id="py-node-1",
            business_line="demo",
            end_user="alice",
            ledger=ledger,
            ws_factory=ws_factory,
        )

        calls = 0
        slow_started = asyncio.Event()
        cancel_seen = asyncio.Event()

        @node.capability("echo", idempotent=True)
        async def echo(params_json: str) -> str:
            nonlocal calls
            calls += 1
            data = json.loads(params_json)
            return f"echo:{data['v']}"

        @node.capability("fail_confirmed")
        def fail_confirmed(_params_json: str) -> str:
            raise NodeFailedConfirmedError("bad input")

        @node.capability("slow")
        async def slow(_params_json: str, ctx) -> str:
            slow_started.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancel_seen.set()
                raise
            return "never"

        node.start()
        hello_msg = await ws.wait_sent(lambda m: "hello" in m)
        assert hello_msg["hello"]["nodeId"] == "py-node-1"
        assert NODE_SDK_VERSION == "0.2.0"
        assert hello_msg["hello"]["sdkVersion"] == "0.2.0"
        assert len(hello_msg["hello"]["capabilities"]) == 3

        await ws.deliver({"welcome": {"nodeId": "py-node-1", "label": "workstation"}})
        await node.wait_connected(timeout=2.0)

        # Invoke + duplicate redelivery -> executes once, replays cached result.
        inv = {
            "invoke": {
                "callId": "call-1",
                "sessionId": "sess-1",
                "execId": "exec-1",
                "capability": "echo",
                "paramsJson": b'{"v":"hello"}',
            }
        }
        await ws.deliver(inv)
        res1 = await ws.wait_sent(lambda m: "result" in m and m["result"]["callId"] == "call-1")
        assert res1["result"]["content"][0]["text"]["text"] == "echo:hello"
        assert calls == 1

        ws.sent.clear()
        await ws.deliver(inv)
        res2 = await ws.wait_sent(lambda m: "result" in m and m["result"]["callId"] == "call-1")
        assert res2["result"]["content"][0]["text"]["text"] == "echo:hello"
        assert calls == 1

        # Confirmed failure reports FAILED_CONFIRMED.
        await ws.deliver(
            {
                "invoke": {
                    "callId": "call-err",
                    "sessionId": "sess-1",
                    "execId": "exec-1",
                    "capability": "fail_confirmed",
                    "paramsJson": b"{}",
                }
            }
        )
        res_err = await ws.wait_sent(lambda m: "result" in m and m["result"]["callId"] == "call-err")
        assert res_err["result"]["isError"] is True
        assert res_err["result"]["outcomeKnowledge"] == "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED"

        # Cancel aborts in-flight capability.
        await ws.deliver(
            {
                "invoke": {
                    "callId": "call-slow",
                    "sessionId": "sess-1",
                    "execId": "exec-1",
                    "capability": "slow",
                    "paramsJson": b"{}",
                }
            }
        )
        await asyncio.wait_for(slow_started.wait(), timeout=2.0)
        await ws.deliver({"cancel": {"callId": "call-slow"}})
        await asyncio.wait_for(cancel_seen.wait(), timeout=2.0)

        # ForgetSession purges ledger and replies with ForgetSessionAck.
        assert ledger.get("call-1") is not None
        await ws.deliver({"forgetSession": {"callId": "f-1", "sessionId": "sess-1"}})
        ack = await ws.wait_sent(lambda m: "forgetAck" in m and m["forgetAck"]["callId"] == "f-1")
        assert ack["forgetAck"]["callId"] == "f-1"
        assert ledger.get("call-1") is None

        await node.close()

    asyncio.run(scenario())


def test_memory_node_ledger_fencing() -> None:
    ledger = MemoryNodeLedger()
    claimed, _ = ledger.claim_started(
        "c-fence",
        NodeLedgerRecord(
            state="started",
            session_id="s1",
            updated_at=10.0,
            first_started_at=10.0,
            dispatch_epoch=2,
            delivery_no=3,
            command_binding_sha256="b1",
        ),
    )
    assert claimed is True

    # Older delivery cannot claim or complete over a newer epoch/delivery.
    stale_claimed, existing = ledger.claim_started(
        "c-fence",
        NodeLedgerRecord(
            state="started",
            session_id="s1",
            updated_at=11.0,
            dispatch_epoch=2,
            delivery_no=2,
            command_binding_sha256="b1",
        ),
    )
    assert stale_claimed is False
    assert existing is not None and existing.delivery_no == 3

    import pytest

    with pytest.raises(RuntimeError, match="node ledger claim lost"):
        ledger.complete_started(
            "c-fence",
            NodeLedgerRecord(
                state="done",
                session_id="s1",
                updated_at=12.0,
                dispatch_epoch=1,
                delivery_no=9,
                command_binding_sha256="b1",
            ),
        )
    rec = ledger.get("c-fence")
    assert rec is not None and rec.state == "started"

    ledger.complete_started(
        "c-fence",
        NodeLedgerRecord(
            state="done",
            session_id="s1",
            updated_at=13.0,
            dispatch_epoch=2,
            delivery_no=3,
            command_binding_sha256="b1",
        ),
    )
    rec = ledger.get("c-fence")
    assert rec is not None and rec.state == "done"


def test_ws_xor_mask_and_rfc6455_control_frame_validation() -> None:
    import pytest
    from yanshi._ws import AsyncWebSocket, WebSocketError, _xor_mask

    mask = b"\x37\xfa\x21\x3d"
    for payload in (b"", b"a", b"Hello", b"0123456789abcdef" * 1024):
        masked = _xor_mask(payload, mask)
        expected = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        assert masked == expected
        assert _xor_mask(masked, mask) == payload

    # Fragmented Ping control frame (FIN=0, opcode=0x9) must be rejected per RFC 6455.
    async def check_invalid(raw_frame: bytes) -> None:
        reader = asyncio.StreamReader()
        reader.feed_data(raw_frame)
        reader.feed_eof()
        ws = AsyncWebSocket(reader, None)  # type: ignore[arg-type]
        with pytest.raises(WebSocketError):
            await ws.recv_binary()

    asyncio.run(check_invalid(bytes([0x09, 0x00])))
    # Non-zero RSV1 bit must be rejected.
    asyncio.run(check_invalid(bytes([0xC2, 0x00])))
