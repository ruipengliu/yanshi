"""Resumable Outbox v2 HTTP client and consumer for Python."""

from __future__ import annotations

import asyncio
import inspect
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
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
    """Requested session was deleted."""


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
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or not business_line:
            raise ValueError("invalid outbox base_url or business_line")
        self._base_url = base_url.rstrip("/")
        self._business_line = business_line
        self._kinds = list(kinds or [])
        self._bearer = bearer
        self._timeout = timeout

    def discover(self) -> dict[str, Any]:
        """List available and temporarily unavailable Outbox v2 partitions."""
        return decode_message(self._get("", "", []), "DiscoverOutboxResponse")

    def read(self, handle: str, token: str = "", limit: int = 0) -> dict[str, Any]:
        """Read a page of committed envelopes for one partition handle."""
        params: list[tuple[str, str]] = []
        if token:
            params.append(("token", token))
        if limit:
            params.append(("limit", str(limit)))
        return decode_message(self._get(handle, "events", params), "ReadOutboxResponse")

    def account(self, handle: str, head: str, end_user: str, after_session: str = "", limit: int = 0) -> dict[str, Any]:
        """Enumerate sessions belonging to an end user for partition recovery."""
        params: list[tuple[str, str]] = [("end_user", end_user)]
        if head:
            params.append(("token", head))
        if after_session:
            params.append(("after_session", after_session))
        if limit:
            params.append(("limit", str(limit)))
        return decode_message(self._get(handle, "recovery", params), "RecoverOutboxResponse")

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
        return decode_message(self._get(handle, "recovery", params), "RecoverOutboxResponse")

    def _get(
        self,
        handle: str,
        operation: str,
        params: list[tuple[str, str]],
        *,
        bearer_token: str | None = None,
    ) -> Any:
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
        if bearer_token is not None:
            if bearer_token:
                headers["Authorization"] = f"Bearer {bearer_token}"
        elif self._bearer is not None:
            headers["Authorization"] = f"Bearer {self._bearer()}"
        req = urllib.request.Request(url, headers=headers, method="GET")
        is_point_read = any(k == "session_id" for k, _ in params)
        try:
            with urllib.request.urlopen(req, timeout=self._timeout) as resp:  # noqa: S310
                raw = resp.read(_MAX_BODY + 1)
                if len(raw) > _MAX_BODY:
                    raise OutboxError("outbox response exceeded maximum size")
                return load_json(raw)
        except urllib.error.HTTPError as exc:
            body_raw = exc.read(4096)
            detail: dict[str, Any] = {}
            try:
                parsed = load_json(body_raw)
                if isinstance(parsed, dict):
                    detail = parsed
            except Exception:
                pass
            if exc.code == 410 and detail.get("reason") == "outbox_epoch_changed":
                raise OutboxEpochError("outbox_epoch_changed") from exc
            if exc.code == 410 and detail.get("reason") == "outbox_cursor_expired":
                raise OutboxExpiredError("outbox_cursor_expired") from exc
            if exc.code == 404 and detail.get("error") == "outbox_unknown_partition":
                raise OutboxPartitionError("outbox_unknown_partition") from exc
            if exc.code == 404 and is_point_read and detail.get("code") == "not_found":
                raise OutboxDeletedError("outbox_session_not_found") from exc
            raise OutboxError(f"outbox HTTP {exc.code}") from exc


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

    async def _resolve_bearer(self) -> str | None:
        if self._bearer is None:
            return None
        token = self._bearer()
        if inspect.isawaitable(token):
            token = await token
        return str(token)

    async def discover(self) -> dict[str, Any]:
        """List available and temporarily unavailable Outbox v2 partitions."""
        token = await self._resolve_bearer()
        return decode_message(await asyncio.to_thread(self._sync._get, "", "", [], bearer_token=token), "DiscoverOutboxResponse")

    async def read(self, handle: str, token: str = "", limit: int = 0) -> dict[str, Any]:
        """Read a page of committed envelopes for one partition handle."""
        params: list[tuple[str, str]] = []
        if token:
            params.append(("token", token))
        if limit:
            params.append(("limit", str(limit)))
        bearer_tok = await self._resolve_bearer()
        return decode_message(
            await asyncio.to_thread(self._sync._get, handle, "events", params, bearer_token=bearer_tok),
            "ReadOutboxResponse",
        )

    async def account(
        self, handle: str, head: str, end_user: str, after_session: str = "", limit: int = 0
    ) -> dict[str, Any]:
        """Enumerate sessions belonging to an end user for partition recovery."""
        params: list[tuple[str, str]] = [("end_user", end_user)]
        if head:
            params.append(("token", head))
        if after_session:
            params.append(("after_session", after_session))
        if limit:
            params.append(("limit", str(limit)))
        bearer_tok = await self._resolve_bearer()
        return decode_message(
            await asyncio.to_thread(self._sync._get, handle, "recovery", params, bearer_token=bearer_tok),
            "RecoverOutboxResponse",
        )

    async def facts(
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
        bearer_tok = await self._resolve_bearer()
        return decode_message(
            await asyncio.to_thread(self._sync._get, handle, "recovery", params, bearer_token=bearer_tok),
            "RecoverOutboxResponse",
        )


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
        self._client = client
        self._checkpoints = checkpoints
        self._limit = limit

    def poll_once(self, handle_events: Callable[[str, list[dict[str, Any]]], None]) -> int:
        """Poll each available partition once, returning total delivered envelopes."""
        disc = self._client.discover()
        delivered = 0
        for part in disc.get("partitions", []):
            handle = part.get("handle", "")
            if not handle:
                continue
            token = self._checkpoints.load(handle)
            page = self._client.read(handle, token=token, limit=self._limit)
            events = list(page.get("events", []))
            if events:
                handle_events(handle, events)
                delivered += len(events)
            next_token = page.get("nextToken", "")
            if next_token:
                self._checkpoints.save(handle, next_token)
        return delivered


class AsyncOutboxConsumer:
    """Async Outbox v2 consumer supporting sync or async handlers and checkpoint stores."""

    def __init__(self, client: AsyncOutboxClient, checkpoints: AsyncCheckpointStore, limit: int = 100) -> None:
        self._client = client
        self._checkpoints = checkpoints
        self._limit = limit

    async def poll_once(self, handle_events: Callable[[str, list[dict[str, Any]]], Any]) -> int:
        """Poll each available partition once without blocking the event loop."""
        disc = await self._client.discover()
        delivered = 0
        for part in disc.get("partitions", []):
            handle = part.get("handle", "")
            if not handle:
                continue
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
            next_token = page.get("nextToken", "")
            if next_token:
                saved = self._checkpoints.save(handle, next_token)
                if inspect.isawaitable(saved):
                    await saved
        return delivered
