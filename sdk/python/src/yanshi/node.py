"""Async Python device node SDK for Yanshi v1 WebSocket (/v1/connect) protocol.

Exposes local Python functions as Yanshi device capabilities with:
- zero new third-party dependencies (pure stdlib asyncio RFC 6455 WebSocket + proto3 wire codec);
- ``call_id``-deduplicated execution backed by a pluggable ``NodeLedger``;
- cooperative cancellation on ``GatewayMessage.cancel``;
- ``ForgetSession`` / ``ForgetSessionAck`` support for session erasure;
- optional Fail-Closed controlled dispatch verification using ``ProofGuard`` + WebSocket execution check.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import inspect
import json
import random
import time
from typing import Any, Protocol
import uuid

from ._adapter_proof import ControlledExpectation, ProofGuard
from ._proto_wire import decode_message_binary, encode_message, to_protojson_compatible
from ._ws import AsyncWebSocket
from .adapter import (
    HTTPJWKSVerifier,
    JWKSVerifier,
    ReceiptDeduper,
    compute_digest_binding,
)

NODE_SDK_VERSION = "0.1.0"
DEFAULT_NODE_LEDGER_RETENTION_SECONDS = 7 * 24 * 60 * 60


class NodeFailedConfirmedError(Exception):
    """Sentinel error proving the capability failed before causing external side effects."""


@dataclass(frozen=True)
class NodeInvocationContext:
    """Context passed to a Python device capability handler."""

    call_id: str
    session_id: str
    exec_id: str
    capability: str
    deadline: float | None
    cancelled: asyncio.Event


@dataclass
class NodeLedgerRecord:
    """Per-call_id durable record maintained by NodeLedger."""

    state: str  # "new" | "started" | "done"
    session_id: str
    updated_at: float
    first_started_at: float | None = None
    effect_id: str = ""
    dispatch_epoch: int = 0
    delivery_no: int = 0
    execution_jti: str = ""
    approval_jti: str = ""
    command_binding_sha256: str = ""
    result: dict[str, Any] | None = None


class NodeLedger(Protocol):
    """Durable per-call_id ledger preventing duplicate side effects across reconnects."""

    def get(self, call_id: str) -> NodeLedgerRecord | None: ...
    def claim_started(
        self, call_id: str, record: NodeLedgerRecord
    ) -> tuple[bool, NodeLedgerRecord | None]: ...
    def complete_started(self, call_id: str, record: NodeLedgerRecord) -> None: ...
    def put(self, call_id: str, record: NodeLedgerRecord) -> None: ...
    def forget(self, session_id: str) -> None: ...
    def prune(self, before: float) -> None: ...


class MemoryNodeLedger:
    """In-memory NodeLedger suitable for development, tests, and ephemeral workers."""

    def __init__(self) -> None:
        self._records: dict[str, NodeLedgerRecord] = {}

    def get(self, call_id: str) -> NodeLedgerRecord | None:
        rec = self._records.get(call_id)
        if rec is None:
            return None
        return NodeLedgerRecord(**rec.__dict__)

    def claim_started(
        self, call_id: str, record: NodeLedgerRecord
    ) -> tuple[bool, NodeLedgerRecord | None]:
        existing = self._records.get(call_id)
        if existing is not None:
            if existing.state == "done":
                return False, NodeLedgerRecord(**existing.__dict__)
            if existing.state == "started":
                same_binding = (
                    existing.session_id == record.session_id
                    and existing.effect_id == record.effect_id
                    and existing.command_binding_sha256 == record.command_binding_sha256
                )
                monotonic = (
                    record.dispatch_epoch > existing.dispatch_epoch
                    or (
                        record.dispatch_epoch == existing.dispatch_epoch
                        and record.delivery_no > existing.delivery_no
                    )
                    or (existing.dispatch_epoch == 0 and record.dispatch_epoch == 0)
                )
                if not same_binding or not monotonic:
                    return False, NodeLedgerRecord(**existing.__dict__)
                merged = NodeLedgerRecord(**record.__dict__)
                if existing.first_started_at is not None:
                    merged.first_started_at = existing.first_started_at
                self._records[call_id] = merged
                return True, NodeLedgerRecord(**existing.__dict__)
        self._records[call_id] = NodeLedgerRecord(**record.__dict__)
        return True, None

    def complete_started(self, call_id: str, record: NodeLedgerRecord) -> None:
        existing = self._records.get(call_id)
        if existing is not None:
            if existing.state == "done":
                raise RuntimeError("node ledger claim lost")
            if existing.state == "started":
                same_owner = (
                    existing.session_id == record.session_id
                    and existing.effect_id == record.effect_id
                    and existing.dispatch_epoch == record.dispatch_epoch
                    and existing.delivery_no == record.delivery_no
                    and existing.command_binding_sha256 == record.command_binding_sha256
                )
                if not same_owner:
                    raise RuntimeError("node ledger claim lost")
        self._records[call_id] = NodeLedgerRecord(**record.__dict__)

    def put(self, call_id: str, record: NodeLedgerRecord) -> None:
        self._records[call_id] = NodeLedgerRecord(**record.__dict__)

    def forget(self, session_id: str) -> None:
        for cid in [k for k, v in self._records.items() if v.session_id == session_id]:
            del self._records[cid]

    def prune(self, before: float) -> None:
        for cid in [k for k, v in self._records.items() if v.updated_at < before]:
            del self._records[cid]


@dataclass
class NodeControlledConfig:
    """Fail-Closed controlled dispatch verification settings for a Python NodeClient."""

    verifier: JWKSVerifier | None = None
    jwks_url: str = ""
    domain: str = ""
    audience: str = "node"
    node_id: str = ""
    policy_version: str = ""
    max_check_window: float = 2.0
    deduper: ReceiptDeduper | None = None


@dataclass
class _RegisteredCapability:
    spec: dict[str, Any]
    handler: Callable[..., Any]


def _text_result(
    call_id: str, text: str, *, is_error: bool = False, outcome: str | None = None
) -> dict[str, Any]:
    res: dict[str, Any] = {
        "callId": call_id,
        "isError": is_error,
        "content": [{"text": {"text": text}}],
    }
    if outcome is not None:
        res["outcomeKnowledge"] = outcome
    return res


def _parse_rfc3339(ts: str | None) -> float | None:
    if not ts:
        return None
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _controlled_binding_sha256(d: dict[str, Any]) -> str:
    r = d.get("request") or {}
    c = d.get("command") or {}
    arr = [
        r.get("effectId", ""),
        r.get("paramsSha256", ""),
        c.get("projectionSha256", ""),
        r.get("capabilityId", ""),
        r.get("capabilityVersion", ""),
        c.get("operation", ""),
        c.get("recipient", ""),
        c.get("resource", ""),
        c.get("sessionId", ""),
        c.get("businessLine", ""),
        c.get("endUser", ""),
        c.get("execId", ""),
        c.get("adapterId", ""),
        c.get("receiverId", ""),
        c.get("canonicalizerVersion", ""),
        c.get("policyVersion", ""),
    ]
    raw = json.dumps(arr, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class _WSExecutionChecker:
    """Bridges synchronous ProofGuard.check_execution onto the active asyncio WebSocket."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        send_check: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]],
        timeout: float = 10.0,
    ) -> None:
        self._loop = loop
        self._send_check = send_check
        self._timeout = timeout

    def check_execution(self, request: dict[str, Any]) -> dict[str, Any]:
        fut = asyncio.run_coroutine_threadsafe(self._send_check(request), self._loop)
        return fut.result(timeout=self._timeout)


class NodeClient:
    """Async device node client connecting to Yanshi's ``/v1/connect`` WebSocket endpoint."""

    def __init__(
        self,
        *,
        url: str,
        node_id: str,
        token: str | Callable[[], str | Awaitable[str]] = "",
        business_line: str = "",
        end_user: str = "",
        label: str = "",
        kind: str = "python",
        host_app: str = "",
        ledger: NodeLedger | None = None,
        controlled: NodeControlledConfig | None = None,
        now: Callable[[], float] | None = None,
        reconnect_base: float = 0.5,
        reconnect_max: float = 30.0,
        on_connected: Callable[[str], Any] | None = None,
        on_error: Callable[[Exception], Any] | None = None,
        ws_factory: Callable[[str], Awaitable[Any]] | None = None,
    ) -> None:
        if not url:
            raise ValueError("NodeClient requires url")
        if not node_id:
            raise ValueError("NodeClient requires node_id")
        self._url = url
        self._node_id = node_id
        self._token = token
        self._business_line = business_line
        self._end_user = end_user
        self._label = label
        self._kind = kind
        self._host_app = host_app
        self._ledger: NodeLedger = ledger or MemoryNodeLedger()
        self._controlled = controlled
        self._now = now or time.time
        self._reconnect_base = reconnect_base
        self._reconnect_max = reconnect_max
        self._on_connected = on_connected
        self._on_error = on_error
        self._ws_factory = ws_factory or AsyncWebSocket.connect

        self._caps: dict[str, _RegisteredCapability] = {}
        self._inflight: dict[str, tuple[asyncio.Task[Any], asyncio.Event, str]] = {}
        self._forgotten: set[str] = set()
        self._check_waiters: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._ws: Any = None
        self._run_task: asyncio.Task[None] | None = None
        self._closed = False
        self._connected_event = asyncio.Event()

    def register(
        self,
        name: str,
        handler: Callable[..., Any],
        *,
        description: str = "",
        params_schema: dict[str, Any] | bytes | None = None,
        idempotent: bool = False,
        risk: str = "RISK_LOW",
        timeout_seconds: int = 0,
        effect_spec: dict[str, Any] | None = None,
        approval_params: list[str] | None = None,
        optional_approval_params: list[str] | None = None,
        read_only: bool | None = None,
    ) -> NodeClient:
        """Register a local capability handler on this device node."""
        if not name:
            raise ValueError("capability name is required")
        schema_bytes = b""
        if isinstance(params_schema, bytes):
            schema_bytes = params_schema
        elif isinstance(params_schema, dict):
            schema_bytes = json.dumps(params_schema, separators=(",", ":")).encode("utf-8")
        spec: dict[str, Any] = {
            "name": name,
            "description": description,
            "paramsSchemaJson": schema_bytes,
            "idempotent": idempotent,
            "risk": risk,
            "timeoutSeconds": timeout_seconds,
        }
        if effect_spec is not None:
            spec["effectSpec"] = effect_spec
        if approval_params:
            spec["approvalParams"] = list(approval_params)
        if optional_approval_params:
            spec["optionalApprovalParams"] = list(optional_approval_params)
        if read_only is not None:
            spec["readOnly"] = read_only
        self._caps[name] = _RegisteredCapability(spec=spec, handler=handler)
        return self

    def capability(
        self,
        name: str | None = None,
        *,
        description: str = "",
        params_schema: dict[str, Any] | bytes | None = None,
        idempotent: bool = False,
        risk: str = "RISK_LOW",
        timeout_seconds: int = 0,
        effect_spec: dict[str, Any] | None = None,
        approval_params: list[str] | None = None,
        optional_approval_params: list[str] | None = None,
        read_only: bool | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator registering a sync or async function as a device capability."""

        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            cap_name = name or fn.__name__
            desc = description or (inspect.getdoc(fn) or "")
            self.register(
                cap_name,
                fn,
                description=desc,
                params_schema=params_schema,
                idempotent=idempotent,
                risk=risk,
                timeout_seconds=timeout_seconds,
                effect_spec=effect_spec,
                approval_params=approval_params,
                optional_approval_params=optional_approval_params,
                read_only=read_only,
            )
            return fn

        return decorator

    def start(self) -> asyncio.Task[None]:
        """Start the background reconnect loop on the running asyncio loop."""
        if self._run_task is None or self._run_task.done():
            self._closed = False
            self._run_task = asyncio.create_task(self.run())
        return self._run_task

    async def wait_connected(self, timeout: float | None = None) -> None:
        """Wait until the node completes its Hello/Welcome handshake."""
        await asyncio.wait_for(self._connected_event.wait(), timeout=timeout)

    async def close(self) -> None:
        """Close the connection, cancel all in-flight capabilities, and stop reconnecting."""
        self._closed = True
        for task, cancel_ev, _ in list(self._inflight.values()):
            cancel_ev.set()
            task.cancel()
        self._inflight.clear()
        for fut in list(self._check_waiters.values()):
            if not fut.done():
                fut.set_exception(RuntimeError("node client closed"))
        self._check_waiters.clear()
        ws = self._ws
        self._ws = None
        if ws is not None:
            await ws.close()
        if self._run_task is not None:
            self._run_task.cancel()
            try:
                await self._run_task
            except asyncio.CancelledError:
                pass
            self._run_task = None

    async def _resolve_token(self) -> str:
        if callable(self._token):
            res = self._token()
            if inspect.isawaitable(res):
                return str(await res)
            return str(res)
        return self._token

    async def run(self) -> None:
        """Maintain the gateway WebSocket connection with exponential backoff until closed."""
        backoff = self._reconnect_base
        while not self._closed:
            connected = False
            try:
                connected = await self._run_session()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._closed and self._on_error is not None:
                    self._on_error(exc)
            if self._closed:
                return
            if connected:
                backoff = self._reconnect_base
            wait = backoff + random.uniform(0, backoff * 0.5)
            await asyncio.sleep(wait)
            backoff = min(backoff * 2, self._reconnect_max)

    async def _run_session(self) -> bool:
        token = await self._resolve_token()
        ws = await self._ws_factory(self._url)
        self._ws = ws
        welcomed = False
        try:
            hello: dict[str, Any] = {
                "nodeId": self._node_id,
                "token": token,
                "businessLine": self._business_line,
                "endUser": self._end_user,
                "label": self._label,
                "kind": self._kind,
                "hostApp": self._host_app,
                "sdkVersion": NODE_SDK_VERSION,
                "capabilities": [c.spec for c in self._caps.values()],
            }
            if self._controlled is not None:
                hello["dispatchFeatures"] = {
                    "supportedVersions": [1],
                    "approvalProof": True,
                    "executionProof": True,
                    "onlineExecutionCheck": True,
                }
            await ws.send_binary(encode_message("NodeMessage", {"hello": hello}))

            first_raw = await ws.recv_binary()
            first = decode_message_binary("GatewayMessage", first_raw)
            welcome = first.get("welcome")
            if welcome is None:
                raise RuntimeError(f"expected welcome message, got keys={list(first.keys())}")

            proof_guard: ProofGuard | None = None
            if self._controlled is not None:
                sel = welcome.get("dispatchSelection") or {}
                if (
                    sel.get("version") != 1
                    or not sel.get("approvalProof")
                    or not sel.get("executionProof")
                    or not sel.get("onlineExecutionCheck")
                ):
                    raise RuntimeError("gateway did not negotiate controlled dispatch v1")
                verifier = self._controlled.verifier
                if verifier is None and self._controlled.jwks_url:
                    verifier = HTTPJWKSVerifier(self._controlled.jwks_url, now=self._now)
                if verifier is None:
                    raise RuntimeError("controlled mode requires verifier or jwks_url")
                expected_fp = str(sel.get("keysetSha256") or "")
                if expected_fp:
                    if isinstance(verifier, HTTPJWKSVerifier) and not verifier.keyset_sha256():
                        await asyncio.to_thread(verifier.refresh, force=True)
                    if verifier.keyset_sha256() != expected_fp:
                        raise RuntimeError("JWKS keyset_sha256 mismatch")
                loop = asyncio.get_running_loop()

                async def send_check(req: dict[str, Any]) -> dict[str, Any]:
                    req_id = str(req["requestId"])
                    fut: asyncio.Future[dict[str, Any]] = loop.create_future()
                    self._check_waiters[req_id] = fut
                    try:
                        await ws.send_binary(encode_message("NodeMessage", {"executionCheck": req}))
                        return await fut
                    finally:
                        self._check_waiters.pop(req_id, None)

                checker = _WSExecutionChecker(loop, send_check)
                proof_guard = ProofGuard(
                    verifier,
                    checker,  # type: ignore[arg-type]
                    now=self._now,
                    max_check_window=self._controlled.max_check_window,
                    deduper=self._controlled.deduper,
                )

            welcomed = True
            self._connected_event.set()
            if self._on_connected is not None:
                self._on_connected(str(welcome.get("label", "")))

            while not self._closed:
                raw = await ws.recv_binary()
                gm = decode_message_binary("GatewayMessage", raw)
                self._dispatch_gateway_message(ws, gm, proof_guard)
            return True
        finally:
            for fut in list(self._check_waiters.values()):
                if not fut.done():
                    fut.set_exception(RuntimeError("websocket disconnected"))
            self._check_waiters.clear()
            if self._ws is ws:
                self._ws = None
            await ws.close()
        return welcomed

    def _dispatch_gateway_message(
        self, ws: Any, gm: dict[str, Any], proof_guard: ProofGuard | None
    ) -> None:
        if "executionChecked" in gm:
            resp = gm["executionChecked"]
            fut = self._check_waiters.get(str(resp.get("requestId", "")))
            if fut is not None and not fut.done():
                fut.set_result(to_protojson_compatible(resp))
            return
        if "cancel" in gm:
            cid = str(gm["cancel"].get("callId", ""))
            entry = self._inflight.get(cid)
            if entry is not None:
                task, cancel_ev, _ = entry
                cancel_ev.set()
                task.cancel()
            return
        if "forgetSession" in gm:
            asyncio.create_task(self._handle_forget_session(ws, gm["forgetSession"]))
            return
        if "invoke" in gm:
            asyncio.create_task(self._handle_invoke(ws, gm["invoke"], proof_guard))
            return

    async def _handle_forget_session(self, ws: Any, fs: dict[str, Any]) -> None:
        call_id = str(fs.get("callId", ""))
        session_id = str(fs.get("sessionId", ""))
        if not call_id or not session_id:
            return
        self._forgotten.add(session_id)
        for task, cancel_ev, sid in list(self._inflight.values()):
            if sid == session_id:
                cancel_ev.set()
                task.cancel()
        try:
            self._ledger.forget(session_id)
            await ws.send_binary(
                encode_message("NodeMessage", {"forgetAck": {"callId": call_id}})
            )
        except Exception as exc:
            if self._on_error is not None:
                self._on_error(exc)

    async def _handle_invoke(
        self, ws: Any, inv: dict[str, Any], proof_guard: ProofGuard | None
    ) -> None:
        call_id = str(inv.get("callId", ""))
        if not call_id:
            return
        try:
            if "dispatch" in inv and inv["dispatch"]:
                if proof_guard is None:
                    return
                res = await self._execute_controlled(inv, proof_guard)
            else:
                if self._controlled is not None:
                    return
                res = await self._execute_uncontrolled(inv)
            if res is not None:
                await ws.send_binary(encode_message("NodeMessage", {"result": res}))
        except asyncio.CancelledError:
            return
        except Exception as exc:
            if self._on_error is not None:
                self._on_error(exc)

    async def _execute_uncontrolled(self, inv: dict[str, Any]) -> dict[str, Any] | None:
        call_id = str(inv["callId"])
        session_id = str(inv.get("sessionId", ""))
        if session_id in self._forgotten:
            return _text_result(
                call_id,
                "the session has been deleted; the call was not executed",
                is_error=True,
                outcome="OUTCOME_KNOWLEDGE_FAILED_CONFIRMED",
            )
        if call_id in self._inflight:
            return None

        cancel_ev = asyncio.Event()
        task = asyncio.current_task()
        assert task is not None
        self._inflight[call_id] = (task, cancel_ev, session_id)
        try:
            existing = self._ledger.get(call_id)
            if existing is not None and existing.state == "done" and existing.result is not None:
                return existing.result
            cap_name = str(inv.get("capability", ""))
            cap = self._caps.get(cap_name)
            now = self._now()
            if cap is None:
                res = _text_result(
                    call_id,
                    f"unknown capability: {cap_name}",
                    is_error=True,
                    outcome="OUTCOME_KNOWLEDGE_FAILED_CONFIRMED",
                )
                self._ledger.put(
                    call_id, NodeLedgerRecord(state="done", session_id=session_id, updated_at=now, result=res)
                )
                return res

            deadline = _parse_rfc3339(inv.get("deadline"))
            if deadline is not None and now >= deadline:
                started = existing is not None and existing.state == "started"
                res = _text_result(
                    call_id,
                    "outcome unknown: deadline exceeded after execution started; it was not retried"
                    if started
                    else "deadline exceeded before execution; the call was not executed",
                    is_error=True,
                    outcome="OUTCOME_KNOWLEDGE_UNKNOWN"
                    if started
                    else "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED",
                )
                self._ledger.put(
                    call_id, NodeLedgerRecord(state="done", session_id=session_id, updated_at=now, result=res)
                )
                return res

            if existing is not None and existing.state == "started" and not cap.spec.get("idempotent"):
                res = _text_result(
                    call_id,
                    "outcome unknown: unsafe to retry a started call",
                    is_error=True,
                    outcome="OUTCOME_KNOWLEDGE_UNKNOWN",
                )
                self._ledger.put(
                    call_id, NodeLedgerRecord(state="done", session_id=session_id, updated_at=now, result=res)
                )
                return res

            self._ledger.put(
                call_id,
                NodeLedgerRecord(
                    state="started",
                    session_id=session_id,
                    updated_at=now,
                    first_started_at=existing.first_started_at if existing else now,
                ),
            )
            raw_params = inv.get("paramsJson", b"")
            params_str = raw_params.decode("utf-8") if isinstance(raw_params, bytes) else str(raw_params)
            res = await self._run_handler(
                cap.handler,
                NodeInvocationContext(
                    call_id=call_id,
                    session_id=session_id,
                    exec_id=str(inv.get("execId", "")),
                    capability=cap_name,
                    deadline=deadline,
                    cancelled=cancel_ev,
                ),
                params_str,
            )
            if res is not None:
                self._ledger.put(
                    call_id,
                    NodeLedgerRecord(state="done", session_id=session_id, updated_at=self._now(), result=res),
                )
            if session_id in self._forgotten:
                self._ledger.forget(session_id)
            return res
        finally:
            self._inflight.pop(call_id, None)

    async def _execute_controlled(
        self, inv: dict[str, Any], proof_guard: ProofGuard
    ) -> dict[str, Any] | None:
        call_id = str(inv["callId"])
        d = inv["dispatch"]
        req = d.get("request") or {}
        cmd = d.get("command") or {}
        session_id = str(cmd.get("sessionId", ""))
        effect_id = str(req.get("effectId", ""))
        if not session_id or not effect_id or session_id in self._forgotten or call_id in self._inflight:
            return None

        cancel_ev = asyncio.Event()
        task = asyncio.current_task()
        assert task is not None
        self._inflight[call_id] = (task, cancel_ev, session_id)
        try:
            binding = _controlled_binding_sha256(d)
            existing = self._ledger.get(call_id)
            if existing is not None and existing.state == "done" and existing.result is not None:
                if (
                    existing.session_id != session_id
                    or existing.effect_id != effect_id
                    or existing.command_binding_sha256 != binding
                ):
                    return None
                cmd_json = to_protojson_compatible(cmd)
                params_sha, proj_sha = compute_digest_binding(
                    cmd_json,
                    requires_prepare=False,
                    session_id=session_id,
                    effect_id=effect_id,
                    capability_id=str(req.get("capabilityId", "")),
                    recipient=str(cmd.get("recipient", "")),
                )
                if params_sha != req.get("paramsSha256") or proj_sha != cmd.get("projectionSha256"):
                    return None
                return existing.result

            op = str(cmd.get("operation", ""))
            cap = self._caps.get(op)
            if cap is None or "json" not in cmd:
                return None

            assert self._controlled is not None
            audience = self._controlled.audience or "node"
            adapter_id = "sandbox" if audience == "sandbox" else "node"
            receiver_id = self._controlled.node_id or self._node_id
            domain = self._controlled.domain or self._business_line

            eff_spec = cap.spec.get("effectSpec") or {
                "capabilityId": req.get("capabilityId", ""),
                "capabilityVersion": req.get("capabilityVersion", ""),
                "canonicalizerVersion": cmd.get("canonicalizerVersion", ""),
                "idempotencyMode": "IDEMPOTENCY_MODE_KEYED_RETRY"
                if cap.spec.get("idempotent")
                else "IDEMPOTENCY_MODE_NONE",
                "idempotencyWindowSeconds": DEFAULT_NODE_LEDGER_RETENTION_SECONDS
                if cap.spec.get("idempotent")
                else 0,
            }
            dispatch_json = to_protojson_compatible(d)
            decision = await proof_guard.aauthorize_controlled(
                dispatch_json,
                ControlledExpectation(
                    domain=domain,
                    audience=audience,
                    adapter_id=adapter_id,
                    receiver_id=receiver_id,
                    spec=eff_spec,
                    policy_version=self._controlled.policy_version,
                    expected_operation=op,
                    require_approval=cap.spec.get("risk", "RISK_LOW") != "RISK_LOW",
                    request_id=uuid.uuid4().hex,
                ),
            )

            now = self._now()
            first_started = (
                existing.first_started_at
                if existing is not None and existing.state == "started" and existing.first_started_at is not None
                else now
            )
            started_rec = NodeLedgerRecord(
                state="started",
                session_id=session_id,
                updated_at=now,
                first_started_at=first_started,
                effect_id=effect_id,
                dispatch_epoch=int(req.get("dispatchEpoch", 0)),
                delivery_no=int(req.get("deliveryNo", 0)),
                execution_jti=decision.execution_jti,
                approval_jti=decision.approval_jti,
                command_binding_sha256=binding,
            )
            claimed, prev = self._ledger.claim_started(call_id, started_rec)
            if not claimed:
                return prev.result if prev is not None and prev.state == "done" else None

            def finish(res: dict[str, Any]) -> dict[str, Any]:
                res["dispatchBinding"] = {
                    "effectId": effect_id,
                    "dispatchEpoch": int(req.get("dispatchEpoch", 0)),
                    "deliveryNo": int(req.get("deliveryNo", 0)),
                    "paramsSha256": str(req.get("paramsSha256", "")),
                    "executionJti": decision.execution_jti,
                }
                done_rec = NodeLedgerRecord(**started_rec.__dict__)
                done_rec.state = "done"
                done_rec.updated_at = self._now()
                done_rec.result = res
                self._ledger.complete_started(call_id, done_rec)
                if session_id in self._forgotten:
                    self._ledger.forget(session_id)
                return res

            deadline = _parse_rfc3339(req.get("deadline"))
            is_restart = (existing is not None and existing.state == "started") or (
                prev is not None and prev.state == "started"
            )
            if is_restart:
                if (
                    not cap.spec.get("idempotent")
                    or eff_spec.get("idempotencyMode") != "IDEMPOTENCY_MODE_KEYED_RETRY"
                ):
                    return finish(
                        _text_result(
                            call_id,
                            "outcome unknown: unsafe to retry a started call",
                            is_error=True,
                            outcome="OUTCOME_KNOWLEDGE_UNKNOWN",
                        )
                    )
                retry_until = first_started + int(eff_spec.get("idempotencyWindowSeconds", 0))
                if now >= retry_until or now >= decision.valid_until or (deadline is not None and now >= deadline):
                    return finish(
                        _text_result(
                            call_id,
                            "outcome unknown: deadline exceeded after execution started; it was not retried",
                            is_error=True,
                            outcome="OUTCOME_KNOWLEDGE_UNKNOWN",
                        )
                    )

            if self._now() >= decision.valid_until or (deadline is not None and self._now() >= deadline):
                return finish(
                    _text_result(
                        call_id,
                        "deadline exceeded before execution; the call was not executed",
                        is_error=True,
                        outcome="OUTCOME_KNOWLEDGE_FAILED_CONFIRMED",
                    )
                )

            raw_params = (cmd.get("json") or {}).get("paramsJson", b"")
            params_str = raw_params.decode("utf-8") if isinstance(raw_params, bytes) else str(raw_params)
            res = await self._run_handler(
                cap.handler,
                NodeInvocationContext(
                    call_id=call_id,
                    session_id=session_id,
                    exec_id=str(cmd.get("execId", "")),
                    capability=op,
                    deadline=deadline,
                    cancelled=cancel_ev,
                ),
                params_str,
            )
            if res is None:
                return None
            return finish(res)
        finally:
            self._inflight.pop(call_id, None)

    async def _run_handler(
        self,
        handler: Callable[..., Any],
        ctx: NodeInvocationContext,
        params_json: str,
    ) -> dict[str, Any] | None:
        try:
            sig = inspect.signature(handler)
            positional = [
                p
                for p in sig.parameters.values()
                if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            ]
            if len(positional) >= 2:
                out = handler(params_json, ctx)
            else:
                out = handler(params_json)
            if inspect.isawaitable(out):
                out = await out
            if ctx.cancelled.is_set():
                return None
            if isinstance(out, str):
                return _text_result(ctx.call_id, out, is_error=False, outcome="OUTCOME_KNOWLEDGE_SUCCEEDED")
            if isinstance(out, dict) and "content" in out:
                res = dict(out)
                res.setdefault("callId", ctx.call_id)
                res.setdefault(
                    "outcomeKnowledge",
                    "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED"
                    if res.get("isError")
                    else "OUTCOME_KNOWLEDGE_SUCCEEDED",
                )
                return res
            return _text_result(
                ctx.call_id,
                json.dumps(out, ensure_ascii=False),
                is_error=False,
                outcome="OUTCOME_KNOWLEDGE_SUCCEEDED",
            )
        except asyncio.CancelledError:
            return None
        except NodeFailedConfirmedError as exc:
            return _text_result(
                ctx.call_id, str(exc), is_error=True, outcome="OUTCOME_KNOWLEDGE_FAILED_CONFIRMED"
            )
        except Exception as exc:
            if ctx.cancelled.is_set():
                return None
            return _text_result(
                ctx.call_id, str(exc), is_error=True, outcome="OUTCOME_KNOWLEDGE_UNKNOWN"
            )
