"""Resumable Outbox v2 HTTP client and consumer for Python."""

from __future__ import annotations

import asyncio
import copy
import inspect
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from http.client import HTTPResponse
from typing import Any, Callable, Protocol

from .wire import decode_message, load_json

_HANDLE_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_MAX_BODY = 64 << 20


class OutboxError(RuntimeError):
    """Base error for Outbox v2 HTTP operations."""


class OutboxEpochError(OutboxError):
    """Outbox stream epoch changed; consumer must rebuild from recovery endpoints."""


class OutboxExpiredError(OutboxError):
    """Consumer cursor fell behind the retention floor and must recover."""


class OutboxPartitionError(OutboxError):
    """Partition handle is unknown or no longer served."""


class OutboxDeletedError(OutboxError):
    """The owning partition confirmed this session is unavailable to this subscriber."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def _read_body(response: HTTPResponse, limit: int) -> bytes:
    # 定长 read 可能在连接提前关闭时只返回前缀。即使前缀是合法 JSON 也不能认作完整回执。
    raw = response.read(limit + 1)
    if len(raw) > limit or response.length not in (0, None):
        raise ValueError
    return raw


def _http_error(exc: urllib.error.HTTPError, point_read: bool) -> OutboxError:
    generic = OutboxError(f"outbox HTTP {exc.code}")
    if exc.code not in (404, 410):
        return generic
    try:
        detail = load_json(_read_body(exc.fp, 4096))
        if not isinstance(detail, dict) or not all(isinstance(v, str) for v in detail.values()):
            return generic
    except Exception:
        return generic
    code, reason = detail.get("code"), detail.get("reason")
    if exc.code == 410 and code == "gone":
        if reason == "outbox_epoch_changed":
            return OutboxEpochError(reason)
        if reason == "outbox_cursor_expired":
            return OutboxExpiredError(reason)
    if exc.code == 404 and code == "not_found":
        if reason == "outbox_unknown_partition":
            return OutboxPartitionError(reason)
        if point_read and reason == "outbox_session_not_found":
            return OutboxDeletedError(reason)
    return generic


def _ready_handles(view: dict[str, Any]) -> list[str]:
    parts = view.get("partitions", [])
    if not view.get("topologyVersion") or not parts or view.get("singlePartition", False) != (len(parts) == 1):
        raise OutboxError("invalid outbox discovery")
    seen: set[str] = set()
    ready = []
    for part in parts:
        handle = part.get("handle", "")
        if not _HANDLE_RE.fullmatch(handle) or handle in seen:
            raise OutboxError("invalid partition handle")
        seen.add(handle)
        if part.get("status") == "OUTBOX_PARTITION_STATUS_READY" and part.get("recoveryToken"):
            ready.append(handle)
        elif part.get("status") != "OUTBOX_PARTITION_STATUS_UNAVAILABLE" or part.get("recoveryToken"):
            raise OutboxError("invalid partition status")
    return ready


_EVENT_KINDS = frozenset({
    "execution_completed", "execution_failed", "approval_requested", "session_closed",
    "interaction_pending", "effect_unknown", "effect_reconciled", "effect_reconciled_after_close",
})


def _valid_envelope(event: dict[str, Any], line: str) -> bool:
    if event.get("businessLine") != line or not event.get("envelopeId") or not event.get("sessionId"):
        return False
    if any(isinstance(v, str) and "\x00" in v for v in event.values()):
        return False
    kind = event.get("kind")
    if kind == "session_deleted":
        return not any(event.get(k) for k in (
            "seq", "endUser", "execId", "effectId", "proposalId", "targetId", "targetVersion",
        ))
    if not event.get("seq") or event.get("deletionRequestId"):
        return False
    if kind == "output_delivered":
        return all(event.get(k) for k in ("execId", "proposalId", "effectId")) and not event.get("reason")
    if kind == "output_blocked":
        return bool(event.get("execId") and event.get("reason"))
    return kind in _EVENT_KINDS and not event.get("reason") and not event.get("proposalId")


class OutboxClient:
    """HTTP client targeting Yanshi Outbox v2 partition discovery, read, and recovery routes."""

    def __init__(
        self,
        base_url: str,
        business_line: str,
        kinds: list[str] | None = None,
        bearer: Callable[[], str] | None = None,
        timeout: float = 15.0,
    ) -> None:
        try:
            parsed = urllib.parse.urlsplit(base_url)
            valid = (
                parsed.scheme in ("http", "https") and parsed.hostname and parsed.username is None
                and "?" not in base_url and "#" not in base_url and parsed.port != 0
            )
        except ValueError:
            valid = False
        if not valid or not business_line:
            raise ValueError("invalid outbox base_url or business_line")
        self._base_url = base_url.rstrip("/")
        self._business_line = business_line
        self._kinds = list(kinds or [])
        self._bearer = bearer
        self._timeout = timeout

    def discover(self) -> dict[str, Any]:
        """List available and temporarily unavailable Outbox v2 partitions."""
        return self._get("", "", [])

    def read(self, handle: str, token: str = "", limit: int = 0) -> dict[str, Any]:
        """Read a page of committed envelopes for one partition handle."""
        params: list[tuple[str, str]] = []
        if token:
            params.append(("token", token))
        if limit:
            params.append(("limit", str(limit)))
        page = self._get(handle, "events", params)
        if not page.get("nextToken"):
            raise OutboxError("missing next token")
        for event in page.get("events", []):
            if not _valid_envelope(event, self._business_line):
                raise OutboxError("invalid outbox envelope")
        return page

    def account(self, handle: str, head: str, end_user: str, after_session: str = "", limit: int = 0) -> dict[str, Any]:
        """Enumerate sessions belonging to an end user for partition recovery."""
        params: list[tuple[str, str]] = [("end_user", end_user)]
        if head:
            params.append(("token", head))
        if after_session:
            params.append(("after_session", after_session))
        if limit:
            params.append(("limit", str(limit)))
        return self._get(handle, "recovery", params)

    def facts(
        self, handle: str, head: str, session_id: str, after_seq: int = 0, snapshot_seq: int = 0, limit: int = 0
    ) -> dict[str, Any]:
        """Read point-in-time session events for Outbox v2 recovery."""
        params: list[tuple[str, str]] = [("session_id", session_id), ("after_seq", str(after_seq))]
        if head:
            params.append(("token", head))
        if snapshot_seq > 0:
            params.append(("snapshot_seq", str(snapshot_seq)))
        if limit:
            params.append(("limit", str(limit)))
        return self._get(handle, "recovery", params)

    def _get(
        self,
        handle: str,
        operation: str,
        params: list[tuple[str, str]],
    ) -> dict[str, Any]:
        path = f"{self._base_url}/v2/outbox/partitions"
        if operation:
            if not _HANDLE_RE.fullmatch(handle):
                raise ValueError("invalid partition handle")
            path = f"{path}/{handle}/{operation}"
        query = list(params)
        query.append(("business_line", self._business_line))
        for kind in self._kinds:
            query.append(("kinds", kind))
        url = f"{path}?{urllib.parse.urlencode(query)}"
        headers: dict[str, str] = {}
        if self._bearer is not None:
            try:
                headers["Authorization"] = f"Bearer {self._bearer()}"
            except Exception:
                raise OutboxError("outbox credential provider failed") from None
        try:
            req = urllib.request.Request(url, headers=headers, method="GET")
            with urllib.request.build_opener(_NoRedirect).open(req, timeout=self._timeout) as resp:
                if resp.status != 200:
                    raise ValueError
                raw = _read_body(resp, _MAX_BODY)
        except urllib.error.HTTPError as exc:
            with exc:
                raise _http_error(exc, any(k == "session_id" for k, _ in params)) from None
        except Exception:
            raise OutboxError("outbox transport or response failed") from None
        schema = {"": "DiscoverOutboxResponse", "events": "ReadOutboxResponse", "recovery": "RecoverOutboxResponse"}
        try:
            return decode_message(load_json(raw), schema[operation])
        except (ValueError, TypeError, RecursionError, OverflowError):
            raise OutboxError("invalid outbox response") from None


class AsyncOutboxClient:
    """Async wrapper over ``OutboxClient`` running stdlib HTTP calls off the event loop."""

    def __init__(
        self,
        base_url: str,
        business_line: str,
        kinds: list[str] | None = None,
        bearer: Callable[[], Any] | None = None,
        timeout: float = 15.0,
    ) -> None:
        self._sync = OutboxClient(
            base_url=base_url,
            business_line=business_line,
            kinds=kinds,
            bearer=None,
            timeout=timeout,
        )
        self._bearer = bearer

    async def _client(self) -> OutboxClient:
        if self._bearer is None:
            return self._sync
        try:
            token = self._bearer()
            if inspect.isawaitable(token):
                token = await token
            value = str(token)
        except Exception:
            raise OutboxError("outbox credential provider failed") from None
        # 每个并发请求独占自己的凭据，复用同步客户端的协议检查。
        client = copy.copy(self._sync)
        client._bearer = lambda: value
        return client

    async def discover(self) -> dict[str, Any]:
        """List available and temporarily unavailable Outbox v2 partitions."""
        return await asyncio.to_thread((await self._client()).discover)

    async def read(self, handle: str, token: str = "", limit: int = 0) -> dict[str, Any]:
        """Read a page of committed envelopes for one partition handle."""
        return await asyncio.to_thread((await self._client()).read, handle, token, limit)

    async def account(
        self, handle: str, head: str, end_user: str, after_session: str = "", limit: int = 0
    ) -> dict[str, Any]:
        """Enumerate sessions belonging to an end user for partition recovery."""
        return await asyncio.to_thread((await self._client()).account, handle, head, end_user, after_session, limit)

    async def facts(
        self, handle: str, head: str, session_id: str, after_seq: int = 0, snapshot_seq: int = 0, limit: int = 0
    ) -> dict[str, Any]:
        """Read point-in-time session events for Outbox v2 recovery."""
        return await asyncio.to_thread((await self._client()).facts, handle, head, session_id, after_seq, snapshot_seq, limit)


class CheckpointStore(Protocol):
    """Durable store tracking the latest committed cursor token per partition handle."""

    def load(self, handle: str) -> str: ...
    def save(self, handle: str, token: str) -> None: ...


class AsyncCheckpointStore(Protocol):
    """Sync or async store tracking the latest committed cursor token per partition handle."""

    def load(self, handle: str) -> Any: ...
    def save(self, handle: str, token: str) -> Any: ...


@dataclass
class MemoryCheckpointStore:
    """In-memory checkpoint store suitable for tests and ephemeral workers."""

    cursors: dict[str, str] = field(default_factory=dict)

    def load(self, handle: str) -> str:
        return self.cursors.get(handle, "")

    def save(self, handle: str, token: str) -> None:
        self.cursors[handle] = token


class OutboxConsumer:
    """Polls all discovered Outbox v2 partitions and advances checkpoints after handler success."""

    def __init__(self, client: OutboxClient, checkpoints: CheckpointStore, limit: int = 100) -> None:
        if not 1 <= limit <= 200:
            raise ValueError("invalid outbox page size")
        self._client = client
        self._checkpoints = checkpoints
        self._limit = limit

    def poll_once(self, handle_events: Callable[[str, list[dict[str, Any]]], None]) -> int:
        """Poll each available partition once, returning total delivered envelopes."""
        disc = self._client.discover()
        delivered = 0
        for handle in _ready_handles(disc):
            token = self._checkpoints.load(handle)
            page = self._client.read(handle, token=token, limit=self._limit)
            events = list(page.get("events", []))
            if events:
                handle_events(handle, events)
                delivered += len(events)
            self._checkpoints.save(handle, page["nextToken"])
        return delivered


class AsyncOutboxConsumer:
    """Async Outbox v2 consumer supporting sync or async handlers and checkpoint stores."""

    def __init__(self, client: AsyncOutboxClient, checkpoints: AsyncCheckpointStore, limit: int = 100) -> None:
        if not 1 <= limit <= 200:
            raise ValueError("invalid outbox page size")
        self._client = client
        self._checkpoints = checkpoints
        self._limit = limit

    async def poll_once(self, handle_events: Callable[[str, list[dict[str, Any]]], Any]) -> int:
        """Poll each available partition once without blocking the event loop."""
        disc = await self._client.discover()
        delivered = 0
        for handle in _ready_handles(disc):
            token = self._checkpoints.load(handle)
            if inspect.isawaitable(token):
                token = await token
            page = await self._client.read(handle, token=token, limit=self._limit)
            events = list(page.get("events", []))
            if events:
                res = handle_events(handle, events)
                if inspect.isawaitable(res):
                    await res
                delivered += len(events)
            saved = self._checkpoints.save(handle, page["nextToken"])
            if inspect.isawaitable(saved):
                await saved
        return delivered
