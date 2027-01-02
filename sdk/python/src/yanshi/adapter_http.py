"""ASGI Yanshi v1 server for external Yanshi controlled effect adapters.

Implements Yanshi's ``/v1/adapter/*`` JSON (ProtoJSON) contract:
- ``POST /v1/adapter/descriptors``
- ``POST /v1/adapter/prepare``
- ``POST /v1/adapter/controlled-dispatch`` (verified via ``ProofGuard`` before executing business logic)
- ``POST /v1/adapter/reconcile``
- ``POST /v1/adapter/cancel``

Requests carrying ``application/x-protobuf`` receive ``415 Unsupported Media Type`` so Go's
``httpadapter.Client`` automatically negotiates and caches ProtoJSON (``application/json``).
"""

from __future__ import annotations

import asyncio
import hmac
import inspect
import json
from typing import Any, Awaitable, Callable

from .adapter import (
    AdapterAuthError,
    ApprovalExpiredError,
    ControlledDecision,
    ControlledExpectation,
    DispatchDeadlineError,
    ExecutionDeniedError,
    InvalidBindingError,
    InvalidTokenError,
    ProofGuard,
    ReplayConflictError,
)
from .wire import decode_message, load_json

ADAPTER_TOKEN_HEADER = b"x-yanshi-adapter-token"
DEFAULT_MAX_BODY_BYTES = 2 << 20

PrepareFn = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
DispatchFn = Callable[
    [dict[str, Any], ControlledDecision],
    dict[str, Any] | Awaitable[dict[str, Any]],
]
ReconcileFn = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
CancelFn = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
ExpectationFn = Callable[[dict[str, Any]], ControlledExpectation]


class AdapterApp:
    """ASGI application serving Yanshi's external Yanshi v1 controlled effect adapter endpoints."""

    def __init__(
        self,
        *,
        descriptors: list[dict[str, Any]],
        guard: ProofGuard,
        expectation: ExpectationFn,
        on_dispatch: DispatchFn,
        on_prepare: PrepareFn | None = None,
        on_reconcile: ReconcileFn | None = None,
        on_cancel: CancelFn | None = None,
        token: str = "",
        max_body_bytes: int = DEFAULT_MAX_BODY_BYTES,
    ) -> None:
        self._descriptors = list(descriptors)
        self._guard = guard
        self._expectation = expectation
        self._on_dispatch = on_dispatch
        self._on_prepare = on_prepare
        self._on_reconcile = on_reconcile
        self._on_cancel = on_cancel
        self._token = token.encode("utf-8") if token else b""
        self._max_body_bytes = max_body_bytes

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        if scope.get("type") != "http":
            return
        method = str(scope.get("method", "")).upper()
        path = str(scope.get("path", ""))
        headers = {bytes(k).lower(): bytes(v) for k, v in scope.get("headers", [])}

        if method == "GET" and path == "/readyz":
            await _send_json(send, 200, {"status": "ok"})
            return
        if not path.startswith("/v1/adapter/"):
            await _send_json(send, 404, {"error": "not_found"})
            return
        if method != "POST":
            await _send_json(
                send,
                405,
                {"error": "method_not_allowed"},
                extra_headers=[(b"allow", b"POST")],
            )
            return
        if self._token:
            got = headers.get(ADAPTER_TOKEN_HEADER, b"")
            if not hmac.compare_digest(got, self._token):
                await _send_json(send, 401, {"error": "unauthorized"})
                return

        endpoint = path[len("/v1/adapter/") :]
        ctype = headers.get(b"content-type", b"").decode("latin1").split(";", 1)[0].strip().lower()
        if ctype and ctype != "application/json":
            await _send_json(send, 415, {"error": "application/json required"})
            return

        body = await _read_body(receive, self._max_body_bytes)
        if body is None:
            await _send_json(send, 413, {"error": "request body too large"})
            return

        if endpoint == "descriptors":
            await _send_json(send, 200, self._descriptors)
            return

        try:
            payload = load_json(body) if body else {}
        except Exception:
            await _send_json(send, 400, {"error": "invalid json"})
            return
        if not isinstance(payload, dict):
            await _send_json(send, 400, {"error": "request body must be a JSON object"})
            return

        try:
            if endpoint == "prepare":
                if self._on_prepare is None:
                    await _send_json(send, 400, {"error": "prepare not supported"})
                    return
                req = decode_message(payload, "PrepareRequest")
                resp = await _maybe_await(self._on_prepare(req))
                await _send_json(send, 200, resp)
                return

            if endpoint == "controlled-dispatch":
                req = decode_message(payload, "ControlledDispatch")
                expected = self._expectation(req)
                if hasattr(self._guard, "aauthorize_controlled"):
                    decision = await _maybe_await(self._guard.aauthorize_controlled(req, expected))
                elif hasattr(self._guard, "verify_controlled_dispatch"):
                    decision = await _maybe_await(self._guard.verify_controlled_dispatch(req, expected))
                else:
                    decision = await asyncio.to_thread(self._guard.authorize_controlled, req, expected)
                resp = await _maybe_await(self._on_dispatch(req, decision))
                await _send_json(send, 200, resp)
                return

            if endpoint == "reconcile":
                if self._on_reconcile is None:
                    await _send_json(send, 400, {"error": "reconcile not supported"})
                    return
                req = decode_message(payload, "ReconcileRequest")
                resp = await _maybe_await(self._on_reconcile(req))
                await _send_json(send, 200, resp)
                return

            if endpoint == "cancel":
                if self._on_cancel is None:
                    await _send_json(send, 400, {"error": "cancel not supported"})
                    return
                req = decode_message(payload, "CancelEffectRequest")
                resp = await _maybe_await(self._on_cancel(req))
                await _send_json(send, 200, resp)
                return

            await _send_json(send, 404, {"error": "unknown adapter endpoint"})
        except ReplayConflictError:
            await _send_json(send, 409, {"error": "replay_conflict"})
        except DispatchDeadlineError:
            await _send_json(send, 410, {"error": "dispatch_deadline_exceeded"})
        except (InvalidTokenError, ApprovalExpiredError):
            await _send_json(send, 401, {"error": "invalid_token"})
        except (ExecutionDeniedError, InvalidBindingError, AdapterAuthError):
            await _send_json(send, 403, {"error": "execution_denied"})
        except ValueError:
            await _send_json(send, 400, {"error": "invalid_request"})


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def _read_body(
    receive: Callable[[], Awaitable[dict[str, Any]]],
    max_bytes: int,
) -> bytes | None:
    chunks: list[bytes] = []
    total = 0
    while True:
        event = await receive()
        if event.get("type") != "http.request":
            break
        chunk = bytes(event.get("body", b""))
        total += len(chunk)
        if total > max_bytes:
            return None
        chunks.append(chunk)
        if not event.get("more_body", False):
            break
    return b"".join(chunks)


async def _send_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    payload: Any,
    *,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"cache-control", b"no-store"),
        (b"content-length", str(len(raw)).encode("ascii")),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": headers,
        }
    )
    await send({"type": "http.response.body", "body": raw, "more_body": False})
