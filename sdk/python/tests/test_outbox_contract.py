from __future__ import annotations

import asyncio
import inspect
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from yanshi.outbox import (
    AsyncOutboxClient,
    AsyncOutboxConsumer,
    MemoryCheckpointStore,
    OutboxClient,
    OutboxConsumer,
    OutboxDeletedError,
    OutboxEpochError,
    OutboxError,
    OutboxExpiredError,
    OutboxPartitionError,
)

VECTORS = json.loads((Path(__file__).resolve().parents[3] / "testdata/outbox/contract.json").read_text())
ERRORS = {
    "deleted": OutboxDeletedError, "epoch": OutboxEpochError, "expired": OutboxExpiredError,
    "partition": OutboxPartitionError, "generic": OutboxError,
}


@pytest.fixture(scope="module")
def endpoint() -> Iterator[tuple[str, dict[str, Any]]]:
    state: dict[str, Any] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            case = state["case"]
            if "status" in case:
                state["paths"].append(url.path)
                status = case["status"]
                data = (case["raw"] + " " * case.get("pad", 0)).encode(case.get("encoding", "utf-8"))
            else:
                status = 200
                state["filters"].append(parse_qs(url.query).get("kinds"))
                if url.path == "/v1/outbox/partitions":
                    data = json.dumps(case["discovery"]).encode()
                else:
                    state["paths"].append((url.path, parse_qs(url.query).get("token")))
                    data = json.dumps(case.get("page", {})).encode()
            self.send_response(status)
            if status == 307:
                self.send_header("Location", "/redirect")
            if case.get("truncated"):
                self.send_header("Content-Length", str(len(data) + 1))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", state
        finally:
            server.shutdown()
            thread.join()


def run(result: Any) -> Any:
    return asyncio.run(result) if inspect.isawaitable(result) else result


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("case", VECTORS["poll"], ids=lambda case: case["name"])
def test_poll_contract(endpoint, asynchronous: bool, case: dict[str, Any]) -> None:
    base, state = endpoint
    state.update(case=case, paths=[], filters=[])
    store = MemoryCheckpointStore({"p": "old"})
    consumer = (
        AsyncOutboxConsumer(AsyncOutboxClient(base, "bl", kinds=case.get("kinds")), store, limit=2)
        if asynchronous else OutboxConsumer(OutboxClient(base, "bl", kinds=case.get("kinds")), store, limit=2)
    )
    calls = []

    def handle(partition: str, events: list[dict[str, Any]]) -> None:
        calls.append(partition)
        if case.get("retry") and len(calls) == 1:
            raise RuntimeError("handler aborted")
        if events[0]["kind"] == "session_closed":
            assert events[0]["seq"] == 9007199254740993
        # 业务方可逐条取走事件，交付数以原始批次为准。
        events.clear()

    if case.get("retry"):
        with pytest.raises(RuntimeError, match="handler aborted"):
            run(consumer.poll_once(handle))
        assert store.cursors == {"p": "old"}
    if case.get("invalid"):
        with pytest.raises(OutboxError):
            run(consumer.poll_once(handle))
        assert not calls
    else:
        assert run(consumer.poll_once(handle)) == case["delivered"]
    assert state["paths"] == [("/v1/outbox/partitions/p/events", ["old"])] * case["reads"]
    if not case.get("kinds"):
        assert state["filters"] and all(kinds == VECTORS["defaultKinds"] for kinds in state["filters"])
    assert store.cursors == {"p": case["cursor"]}


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("case", VECTORS["errors"], ids=lambda case: case["name"])
def test_error_contract(endpoint, asynchronous: bool, case: dict[str, Any]) -> None:
    base, state = endpoint
    state.update(case=case, paths=[])
    client = (AsyncOutboxClient if asynchronous else OutboxClient)(base, "bl")
    with pytest.raises(OutboxError) as exc:
        if case["op"] == "facts":
            run(client.facts("p", "head", "s"))
        elif case["op"] == "account":
            run(client.account("p", "head", "owner"))
        else:
            run(client.read("p", "old"))
    assert type(exc.value) is ERRORS[case["want"]]
    assert "private-marker" not in str(exc.value)
    assert len(state["paths"]) == 1


@pytest.mark.parametrize("cls", [OutboxClient, AsyncOutboxClient])
def test_endpoint_and_error_privacy(cls) -> None:
    for endpoint in ("https://private-marker@host", "https://host?private-marker", "https://host#private-marker"):
        with pytest.raises(ValueError):
            cls(endpoint, "bl")

    def token() -> str:
        raise ValueError("private-marker")

    with pytest.raises(OutboxError) as exc:
        run(cls("https://example.invalid", "bl", bearer=token).discover())
    assert "private-marker" not in str(exc.value)
    assert exc.value.__cause__ is None


@pytest.mark.parametrize("encoding", ["utf-16", "utf-32"])
@pytest.mark.parametrize("status", [200, 404])
def test_outbox_rejects_non_utf8(endpoint, encoding: str, status: int) -> None:
    base, state = endpoint
    raw = '{"code":"not_found","reason":"outbox_session_not_found"}' if status == 404 else '{"throughSeq":"123"}'
    state.update(case={"status": status, "raw": raw, "encoding": encoding}, paths=[])
    with pytest.raises(OutboxError) as exc:
        OutboxClient(base, "bl").facts("p", "head", "s")
    assert type(exc.value) is OutboxError


@pytest.mark.parametrize("cls", [OutboxClient, AsyncOutboxClient])
@pytest.mark.parametrize("bad_token", [None, "", "   ", "\t\n", 123])
def test_outbox_rejects_blank_or_non_string_bearer(endpoint, cls, bad_token: Any) -> None:
    base, state = endpoint
    state.update(case={"status": 200, "raw": "{}"}, paths=[])
    with pytest.raises(OutboxError, match="^outbox credential provider failed$") as exc:
        run(cls(base, "bl", bearer=lambda: bad_token).discover())
    assert exc.value.__cause__ is None
    assert state["paths"] == []


@pytest.mark.parametrize("bad_token", [None, "", "   ", 123])
def test_async_outbox_rejects_blank_or_non_string_async_bearer(endpoint, bad_token: Any) -> None:
    base, state = endpoint
    state.update(case={"status": 200, "raw": "{}"}, paths=[])

    async def _bearer() -> Any:
        return bad_token

    with pytest.raises(OutboxError, match="^outbox credential provider failed$") as exc:
        run(AsyncOutboxClient(base, "bl", bearer=_bearer).discover())
    assert exc.value.__cause__ is None
    assert state["paths"] == []
