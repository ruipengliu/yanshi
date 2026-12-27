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
    OutboxError,
    OutboxExpiredError,
)

V = json.loads((Path(__file__).resolve().parents[3] / "testdata/outbox/recovery.json").read_text())


@pytest.fixture(scope="module")
def server() -> Iterator[tuple[str, dict[str, Any]]]:
    state: dict[str, Any] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            q = dict((k, v[0]) for k, v in parse_qs(url.query).items())
            case = state["case"]
            code = 200
            if url.path == "/v2/outbox/partitions":
                body = V["view"]
                if case.get("cursor") and not state["expired"]:
                    body = dict(body, partitions=[dict(body["partitions"][0], recoveryToken="obsolete")])
            elif url.path.endswith("/events"):
                state["reads"].append(q.get("token"))
                if q.get("token") == "old":
                    state["expired"] = True
                    code, body = case["status"], case["error"]
                else:
                    body = V["page"]
            else:
                i = len(state["calls"])
                state["calls"].append(q)
                if i >= len(V["pages"]):
                    code, body = 500, {}
                else:
                    page = case if case.get("index") == i else V["pages"][i]
                    code, body = page.get("status", 200), page["response"]
            self.send_response(code)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{http.server_port}", state
        finally:
            http.shutdown()
            thread.join()


class Replica:
    def __init__(self) -> None:
        self.gone: list[str] = []
        self.applied: list[int] = []
        self.through = 0

    def next_account(self, after: str) -> str:
        return "u" if not after else ""

    def next_known_session(self, after: str) -> str:
        return {"": "t", "t": "z"}.get(after, "")

    def through_seq(self, sid: str) -> int:
        return self.through if sid == "s" else 0

    def apply_facts(self, sid: str, facts: list[dict[str, Any]], through: int) -> None:
        assert sid == "s"
        self.through = through
        self.applied.extend(f["seq"] for f in facts)

    def confirm_deletion(self, sid: str) -> None:
        self.gone.append(sid)


class AsyncReplica(Replica):
    async def confirm_deletion(self, sid: str) -> None:
        await asyncio.sleep(0)
        super().confirm_deletion(sid)


def run(value: Any) -> Any:
    return asyncio.run(value) if inspect.isawaitable(value) else value


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("case", V["starts"] + V["invalid"], ids=lambda case: case["name"])
def test_recovery_contract(server, asynchronous: bool, case: dict[str, Any]) -> None:
    base, state = server
    state.update(case=case, expired=False, reads=[], calls=[])
    ckpt = MemoryCheckpointStore()
    if case.get("cursor"):
        ckpt.save("p", case["cursor"])
    replica = AsyncReplica() if asynchronous else Replica()
    consumer = (
        AsyncOutboxConsumer(AsyncOutboxClient(base, "bl"), ckpt, limit=2, recovery=replica)
        if asynchronous else OutboxConsumer(OutboxClient(base, "bl"), ckpt, limit=2, recovery=replica)
    )
    delivered: list[str] = []

    def poll() -> int:
        return run(consumer.poll_once(lambda _, events: delivered.extend(e["envelopeId"] for e in events)))

    if "index" in case:
        with pytest.raises(OutboxError):
            poll()
        assert len(state["calls"]) == case["index"] + 1
        assert not state["reads"] and not delivered and not ckpt.load("p") and not replica.gone
    else:
        assert poll() == 0
        assert ckpt.load("p") == "safe"
        assert replica.gone == ["z"] and replica.through == 4 and replica.applied == [2, 3]
        assert poll() == 1 and delivered == ["d"] and ckpt.load("p") == "next"
        assert state["reads"] == (["old", "safe"] if case["cursor"] else ["safe"])
        assert len(state["calls"]) == len(V["pages"])
    for q, page in zip(state["calls"], V["pages"]):
        assert q["token"] == "safe"
        for key, field in (("end_user", "owner"), ("session_id", "session"), ("after_session", "afterSession"),
                           ("after_seq", "after"), ("snapshot_seq", "snapshot")):
            assert q.get(key) == page.get(field)


def test_uninitialized_consumer_requires_explicit_policy(server) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])
    consumer = OutboxConsumer(OutboxClient(base, "bl"), MemoryCheckpointStore())
    with pytest.raises(OutboxError):
        consumer.poll_once(lambda _, __: None)
    assert not state["reads"] and not state["calls"]


def test_sync_consumer_rejects_unawaited_handler(server) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])
    ckpt = MemoryCheckpointStore({"p": "safe"})

    async def handle(_handle: str, _events: list[dict[str, Any]]) -> None:
        raise RuntimeError("handler not committed")

    with pytest.raises(OutboxError):
        OutboxConsumer(OutboxClient(base, "bl"), ckpt).poll_once(handle)
    assert ckpt.load("p") == "safe"


@pytest.mark.parametrize("asynchronous", [False, True])
def test_lazy_handler_never_acknowledges_a_page(server, asynchronous: bool) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])
    ckpt = MemoryCheckpointStore({"p": "safe"})
    consumer = (
        AsyncOutboxConsumer(AsyncOutboxClient(base, "bl"), ckpt)
        if asynchronous else OutboxConsumer(OutboxClient(base, "bl"), ckpt)
    )

    def deferred(_handle: str, events: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        yield from events

    with pytest.raises(OutboxError):
        run(consumer.poll_once(deferred))
    assert ckpt.load("p") == "safe"


def test_async_handler_cannot_return_an_unfinished_coroutine(server) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])
    ckpt = MemoryCheckpointStore({"p": "safe"})

    async def handle(_handle: str, _events: list[dict[str, Any]]) -> Any:
        return asyncio.sleep(0)

    with pytest.raises(OutboxError):
        asyncio.run(AsyncOutboxConsumer(AsyncOutboxClient(base, "bl"), ckpt).poll_once(handle))
    assert ckpt.load("p") == "safe"


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("step", ["apply_facts", "confirm_deletion"])
def test_recovery_waits_for_application_writes(server, asynchronous: bool, step: str) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])
    ckpt = MemoryCheckpointStore()
    replica = Replica()

    def deferred(*_args: Any) -> Iterator[None]:
        yield None

    setattr(replica, step, deferred)
    consumer = (
        AsyncOutboxConsumer(AsyncOutboxClient(base, "bl"), ckpt, 2, recovery=replica)
        if asynchronous else OutboxConsumer(OutboxClient(base, "bl"), ckpt, 2, recovery=replica)
    )
    with pytest.raises(OutboxError, match="writes must complete"):
        run(consumer.poll_once(lambda _, __: None))
    assert len(state["calls"]) == (3 if step == "apply_facts" else len(V["pages"]))
    assert ckpt.load("p") == ""


def test_cancelled_delivery_retains_checkpoint(server) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])
    ckpt = MemoryCheckpointStore({"p": "safe"})
    consumer = AsyncOutboxConsumer(AsyncOutboxClient(base, "bl"), ckpt)
    seen = []

    async def scenario() -> None:
        entered = asyncio.Event()
        committed = asyncio.Event()

        async def handler(_handle: str, events: list[dict[str, Any]]) -> None:
            seen.extend(e["envelopeId"] for e in events)
            entered.set()
            await committed.wait()

        poll = asyncio.create_task(consumer.poll_once(handler))
        async with asyncio.timeout(5):
            await entered.wait()
            poll.cancel()
            with pytest.raises(asyncio.CancelledError):
                await poll
        assert ckpt.load("p") == "safe"
        committed.set()
        assert await consumer.poll_once(handler) == 1

    asyncio.run(scenario())
    assert ckpt.load("p") == "next"
    assert state["reads"] == ["safe", "safe"] and seen == ["d", "d"]


def test_async_store_failure_does_not_restart_recovery(server) -> None:
    base, state = server
    state.update(case={}, expired=False, reads=[], calls=[])

    class Store:
        attempts = 0
        token = "safe"

        async def load(self, handle: str) -> str:
            return self.token

        async def save(self, handle: str, token: str) -> None:
            self.attempts += 1
            await asyncio.sleep(0)
            if self.attempts == 1:
                raise OutboxExpiredError("application write failed")
            self.token = token

    store = Store()
    consumer = AsyncOutboxConsumer(AsyncOutboxClient(base, "bl"), store, recovery=Replica())
    seen = []

    async def handle(_handle: str, events: list[dict[str, Any]]) -> None:
        seen.extend(e["envelopeId"] for e in events)

    with pytest.raises(OutboxExpiredError, match="application write failed"):
        asyncio.run(consumer.poll_once(handle))
    assert store.token == "safe"
    assert asyncio.run(consumer.poll_once(handle)) == 1
    assert state["reads"] == ["safe", "safe"] and seen == ["d", "d"]
    assert store.token == "next" and not state["calls"]
