"""Resumable Outbox v2 HTTP client and consumer for Python."""

from __future__ import annotations

import asyncio
import copy
import inspect
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Awaitable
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


def _ready_heads(view: dict[str, Any]) -> dict[str, str]:
    parts = view.get("partitions", [])
    if not view.get("topologyVersion") or not parts or view.get("singlePartition", False) != (len(parts) == 1):
        raise OutboxError("invalid outbox discovery")
    seen: set[str] = set()
    ready = {}
    for part in parts:
        handle = part.get("handle", "")
        if not _HANDLE_RE.fullmatch(handle) or handle in seen:
            raise OutboxError("invalid partition handle")
        seen.add(handle)
        if part.get("status") == "OUTBOX_PARTITION_STATUS_READY" and part.get("recoveryToken"):
            ready[handle] = part["recoveryToken"]
        elif part.get("status") != "OUTBOX_PARTITION_STATUS_UNAVAILABLE" or part.get("recoveryToken"):
            raise OutboxError("invalid partition status")
    return ready


_DEFAULT_KINDS = ("execution_completed", "execution_failed", "approval_requested", "session_closed", "session_deleted")
_EVENT_KINDS = frozenset({
    *_DEFAULT_KINDS,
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


def _page_limit(params: list[tuple[str, str]], limit: int) -> int:
    if type(limit) is not int or limit < 0:
        raise OutboxError("invalid outbox page size")
    if limit:
        params.append(("limit", str(limit)))
    return limit or 100


def _check_account(page: dict[str, Any], after: str, limit: int) -> None:
    if len(page.get("sessionIds", [])) > limit:
        raise OutboxError("oversized outbox directory")
    if any(page.get(k) for k in ("facts", "throughSeq", "snapshotSeq", "more", "outOfPartition")):
        raise OutboxError("unexpected session data")
    last = after
    for sid in page.get("sessionIds", []):
        if sid <= last or "\0" in sid:
            raise OutboxError("unordered outbox session list")
        last = sid
    cursor = page.get("nextSession", "")
    if cursor and (cursor <= after or cursor < last or "\0" in cursor):
        raise OutboxError("invalid outbox session cursor")


def _check_facts(page: dict[str, Any], sid: str, after: int, pinned: int, limit: int) -> None:
    if page.get("sessionIds") or page.get("nextSession"):
        raise OutboxError("unexpected account data")
    through, snapshot = page.get("throughSeq", 0), page.get("snapshotSeq", 0)
    more = page.get("more", False)
    if page.get("outOfPartition"):
        if pinned or through or snapshot or more or page.get("facts"):
            raise OutboxError("conflicting outbox partition response")
        return
    if (
        not snapshot or not after <= through <= snapshot or through - after > limit or (pinned and pinned != snapshot)
        or more != (through < snapshot) or (more and after == through)
    ):
        raise OutboxError("invalid outbox fact scan progress")
    for fact in page.get("facts", []):
        seq = fact.get("seq", 0)
        if fact.get("sessionId") != sid or not after < seq <= through:
            raise OutboxError("unordered outbox fact page")
        after = seq


class OutboxClient:
    """HTTP client for Outbox v2 partition discovery, reads, and recovery.

    An empty filter selects execution completion and failure, approval requests,
    session closure and deletion. An unexpected kind invalidates the entire page.
    """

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
        self._kinds = tuple(sorted({kind for value in kinds or _DEFAULT_KINDS for kind in value.split(",")}))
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
        size = _page_limit(params, limit)
        page = self._get(handle, "events", params)
        if len(page.get("events", [])) > size:
            raise OutboxError("oversized outbox page")
        if not page.get("nextToken"):
            raise OutboxError("missing next token")
        for event in page.get("events", []):
            if event.get("kind") not in self._kinds or not _valid_envelope(event, self._business_line):
                raise OutboxError("invalid outbox envelope")
        return page

    def account(self, handle: str, head: str, end_user: str, after_session: str = "", limit: int = 0) -> dict[str, Any]:
        """Enumerate sessions belonging to an end user for partition recovery."""
        params: list[tuple[str, str]] = [("end_user", end_user)]
        if head:
            params.append(("token", head))
        if after_session:
            params.append(("after_session", after_session))
        size = _page_limit(params, limit)
        page = self._get(handle, "recovery", params)
        _check_account(page, after_session, size)
        return page

    def facts(
        self, handle: str, head: str, session_id: str, after_seq: int = 0, snapshot_seq: int = 0, limit: int = 0
    ) -> dict[str, Any]:
        """Read point-in-time session events for Outbox v2 recovery."""
        if any(type(seq) is not int or not 0 <= seq < 2**64 for seq in (after_seq, snapshot_seq)):
            raise OutboxError("invalid outbox sequence")
        params: list[tuple[str, str]] = [("session_id", session_id), ("after_seq", str(after_seq))]
        if head:
            params.append(("token", head))
        if snapshot_seq > 0:
            params.append(("snapshot_seq", str(snapshot_seq)))
        size = _page_limit(params, limit)
        page = self._get(handle, "recovery", params)
        _check_facts(page, session_id, after_seq, snapshot_seq, size)
        return page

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

    def load(self, handle: str) -> str | Awaitable[str]: ...
    def save(self, handle: str, token: str) -> None | Awaitable[None]: ...


@dataclass
class MemoryCheckpointStore:
    """In-memory checkpoint store suitable for tests and ephemeral workers."""

    cursors: dict[str, str] = field(default_factory=dict)

    def load(self, handle: str) -> str:
        return self.cursors.get(handle, "")

    def save(self, handle: str, token: str) -> None:
        self.cursors[handle] = token


class OutboxRecovery(Protocol):
    """Application-owned recovery state for one subscriber.

    Enumerate all accounts (including retired accounts) and known session IDs in
    increasing, immutable order. Return an empty string at the end of each list.
    Return zero for an unseen session and None for a confirmed deletion. Commit
    each fact page and its scan position atomically, including empty pages.
    Operations must be idempotent across retries and overlapping live events.
    The async consumer also accepts awaitable results for every method.
    """

    def next_account(self, after: str) -> str | Awaitable[str]: ...
    def next_known_session(self, after: str) -> str | Awaitable[str]: ...
    def through_seq(self, session_id: str) -> int | None | Awaitable[int | None]: ...
    def apply_facts(
        self, session_id: str, facts: list[dict[str, Any]], through_seq: int
    ) -> None | Awaitable[None]: ...
    def confirm_deletion(self, session_id: str) -> None | Awaitable[None]: ...


def _sync(value: Any) -> Any:
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise OutboxError("awaitable callback requires AsyncOutboxConsumer")
    return value


async def _resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


def _completed(value: Any) -> None:
    # 生成器尚未执行，协程也可能又返回一层待执行操作。两者都不能用来确认交付。
    if value is not None:
        if inspect.iscoroutine(value):
            value.close()
        raise OutboxError("outbox writes must complete and return None")


def _next_id(value: str, after: str) -> str:
    if not isinstance(value, str) or (value and (value <= after or "\0" in value)):
        raise OutboxError("invalid recovery directory position")
    return value


def _cursor(value: str, retained: bool, recovery: OutboxRecovery | None) -> str:
    if not isinstance(value, str) or (not value and not retained and recovery is None):
        raise OutboxError("no outbox cursor: configure recovery or explicitly start from retained events")
    return value


class OutboxConsumer:
    """Poll partitions with at-least-once delivery and a single writer per checkpoint.

    With recovery configured, a missing or expired cursor triggers an account
    scan and confirmation of known sessions before the next poll. Set
    start_from_retained=True only for a feed that can tolerate missing history.
    That mode never silently restarts an expired cursor. Handlers must deduplicate
    events by envelope ID if persisting the cursor fails after delivery.
    Handlers, recovery writes and checkpoint saves must return None or raise.
    """

    def __init__(
        self, client: OutboxClient, checkpoints: CheckpointStore, limit: int = 100, *,
        recovery: OutboxRecovery | None = None, start_from_retained: bool = False,
    ) -> None:
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("invalid outbox page size")
        if type(start_from_retained) is not bool or (start_from_retained and recovery is not None):
            raise ValueError("choose a single outbox recovery mode")
        self._client = client
        self._checkpoints = checkpoints
        self._limit = limit
        self._recovery = recovery
        self._retained = start_from_retained

    def poll_once(self, handle_events: Callable[[str, list[dict[str, Any]]], None]) -> int:
        """Recover or poll each ready partition once, returning live envelopes delivered."""
        disc = self._client.discover()
        delivered = 0
        for handle, head in _ready_heads(disc).items():
            token = _cursor(_sync(self._checkpoints.load(handle)), self._retained, self._recovery)
            if not token and self._recovery is not None:
                self._recover(handle, head, self._recovery)
                continue
            try:
                page = self._client.read(handle, token=token, limit=self._limit)
            except (OutboxExpiredError, OutboxEpochError, OutboxPartitionError):
                if self._recovery is None:
                    raise
                # 当前发现结果可能已经过时，重查后只处理仍可用的分区。
                current = _ready_heads(self._client.discover()).get(handle)
                if current:
                    self._recover(handle, current, self._recovery)
                continue
            events = page.get("events", [])
            if events:
                count = len(events)
                _completed(_sync(handle_events(handle, events)))
                delivered += count
            _completed(_sync(self._checkpoints.save(handle, page["nextToken"])))
        return delivered

    def _recover(self, handle: str, head: str, target: OutboxRecovery) -> None:
        def recover_session(sid: str) -> None:
            after = _sync(target.through_seq(sid))
            if after is None:
                return
            snapshot = 0
            while True:
                try:
                    page = self._client.facts(handle, head, sid, after, snapshot, self._limit)
                except OutboxDeletedError:
                    _completed(_sync(target.confirm_deletion(sid)))
                    return
                if page.get("outOfPartition"):
                    return
                after, snapshot = page["throughSeq"], page["snapshotSeq"]
                _completed(_sync(target.apply_facts(sid, page.get("facts", []), after)))
                if not page.get("more"):
                    return

        owner = ""
        while owner := _next_id(_sync(target.next_account(owner)), owner):
            cursor = ""
            while True:
                page = self._client.account(handle, head, owner, cursor, self._limit)
                for sid in page.get("sessionIds", []):
                    recover_session(sid)
                cursor = page.get("nextSession", "")
                if not cursor:
                    break
        # 未出现在账户列表里不足以证明删除。确认完已知会话才能提交安全起点。
        known = ""
        while known := _next_id(_sync(target.next_known_session(known)), known):
            recover_session(known)
        _completed(_sync(self._checkpoints.save(handle, head)))


class AsyncOutboxConsumer:
    """Async OutboxConsumer accepting synchronous and asynchronous application callbacks.

    Handlers, recovery writes and checkpoint saves must resolve to None or raise.
    """

    def __init__(
        self, client: AsyncOutboxClient, checkpoints: AsyncCheckpointStore, limit: int = 100, *,
        recovery: OutboxRecovery | None = None, start_from_retained: bool = False,
    ) -> None:
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("invalid outbox page size")
        if type(start_from_retained) is not bool or (start_from_retained and recovery is not None):
            raise ValueError("choose a single outbox recovery mode")
        self._client = client
        self._checkpoints = checkpoints
        self._limit = limit
        self._recovery = recovery
        self._retained = start_from_retained

    async def poll_once(
        self, handle_events: Callable[[str, list[dict[str, Any]]], None | Awaitable[None]]
    ) -> int:
        """Recover or poll each ready partition once, returning live envelopes delivered."""
        disc = await self._client.discover()
        delivered = 0
        for handle, head in _ready_heads(disc).items():
            token = _cursor(await _resolve(self._checkpoints.load(handle)), self._retained, self._recovery)
            if not token and self._recovery is not None:
                await self._recover(handle, head, self._recovery)
                continue
            try:
                page = await self._client.read(handle, token=token, limit=self._limit)
            except (OutboxExpiredError, OutboxEpochError, OutboxPartitionError):
                if self._recovery is None:
                    raise
                # 当前发现结果可能已经过时，重查后只处理仍可用的分区。
                current = _ready_heads(await self._client.discover()).get(handle)
                if current:
                    await self._recover(handle, current, self._recovery)
                continue
            events = page.get("events", [])
            if events:
                count = len(events)
                _completed(await _resolve(handle_events(handle, events)))
                delivered += count
            _completed(await _resolve(self._checkpoints.save(handle, page["nextToken"])))
        return delivered

    async def _recover(self, handle: str, head: str, target: OutboxRecovery) -> None:
        async def recover_session(sid: str) -> None:
            after = await _resolve(target.through_seq(sid))
            if after is None:
                return
            snapshot = 0
            while True:
                try:
                    page = await self._client.facts(handle, head, sid, after, snapshot, self._limit)
                except OutboxDeletedError:
                    _completed(await _resolve(target.confirm_deletion(sid)))
                    return
                if page.get("outOfPartition"):
                    return
                after, snapshot = page["throughSeq"], page["snapshotSeq"]
                _completed(await _resolve(target.apply_facts(sid, page.get("facts", []), after)))
                if not page.get("more"):
                    return

        owner = ""
        while owner := _next_id(await _resolve(target.next_account(owner)), owner):
            cursor = ""
            while True:
                page = await self._client.account(handle, head, owner, cursor, self._limit)
                for sid in page.get("sessionIds", []):
                    await recover_session(sid)
                cursor = page.get("nextSession", "")
                if not cursor:
                    break
        # 未出现在账户列表里不足以证明删除。确认完已知会话才能提交安全起点。
        known = ""
        while known := _next_id(await _resolve(target.next_known_session(known)), known):
            await recover_session(known)
        _completed(await _resolve(self._checkpoints.save(handle, head)))
