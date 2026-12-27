"""Async ASGI DeciderApp implementing Yanshi v2 ``/negotiate`` and ``/decide``."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import inspect
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from .tools import output_intent
from .wire import decode_message, load_json

TIER_L0_MEDIATED = "TIER_L0_MEDIATED"
CONTENT_TYPE_NDJSON = "application/x-ndjson"
MAX_BODY_BYTES = 8 * 1024 * 1024
DEFAULT_DRAFT_QUEUE_SIZE = 256


def _deterministic_proposal_id(exec_id: str, exec_epoch: int, state_rev: int) -> str:
    raw = f"{exec_id}:{exec_epoch}:{state_rev}".encode("utf-8")
    return "py_" + hashlib.sha256(raw).hexdigest()[:24]


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes | None:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > max_bytes:
                return None
        except ValueError:
            return None
    buf = bytearray()
    async for chunk in request.stream():
        if not chunk:
            continue
        if len(buf) + len(chunk) > max_bytes:
            return None
        buf.extend(chunk)
    return bytes(buf)


def _format_rfc3339(value: str | datetime) -> str:
    if isinstance(value, str):
        return value
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class DecideContext:
    """Parsed view of a Yanshi v2 ``DecideRequest``."""

    raw: dict[str, Any]
    session_id: str
    exec_id: str
    exec_epoch: int
    state_rev: int
    facts_through: int
    step_token: str
    allowed_models: list[str]
    new_facts: list[dict[str, Any]]
    effect_results: list[dict[str, Any]]
    traceparent: str = ""
    exact_snapshot: bytes = b""
    exact_snapshot_artifact_ref: str = ""
    biz_state_version: str = ""
    capabilities: list[dict[str, Any]] = field(default_factory=list)
    valid_summaries: list[dict[str, Any]] = field(default_factory=list)
    active_data_labels: list[str] = field(default_factory=list)
    superseded_facts: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_payload(cls, data: dict[str, Any], traceparent: str = "") -> DecideContext:
        """Validate a decoded DecideRequest, retaining the original payload in raw."""
        req = decode_message(data, "DecideRequest")
        snapshot_b64 = req.get("exactSnapshot", "")
        snapshot_bytes = base64.b64decode(snapshot_b64) if snapshot_b64 else b""
        return cls(
            raw=data,
            session_id=req.get("sessionId", ""),
            exec_id=req.get("execId", ""),
            exec_epoch=req.get("execEpoch", 0),
            state_rev=req.get("stateRev", 0),
            facts_through=req.get("factsThrough", 0),
            step_token=req.get("stepToken", ""),
            allowed_models=req.get("allowedModels", []),
            new_facts=req.get("newFacts", []),
            effect_results=req.get("effectResults", []),
            traceparent=traceparent,
            exact_snapshot=snapshot_bytes,
            exact_snapshot_artifact_ref=req.get("exactSnapshotArtifactRef", ""),
            biz_state_version=req.get("bizStateVersion", ""),
            capabilities=req.get("capabilities", []),
            valid_summaries=req.get("validSummaries", []),
            active_data_labels=req.get("activeDataLabels", []),
            superseded_facts=req.get("supersededFacts", []),
        )

    def last_user_text(self) -> str:
        """Extract the latest plain-text user input from ``inputAccepted`` facts."""
        for fact in reversed(self.new_facts):
            accepted = fact.get("inputAccepted")
            if not isinstance(accepted, dict):
                continue
            parts: list[str] = []
            for block in accepted.get("input", []) or []:
                if isinstance(block, dict) and isinstance(block.get("text"), dict):
                    t = block["text"].get("text", "")
                    if t:
                        parts.append(str(t))
            if parts:
                return "\n".join(parts)
        return ""

    def proposal(self, control_kind: str = "EXECUTION_CONTROL_KIND_DONE") -> ProposalBuilder:
        """Create a ProposalBuilder pre-bound to this request's revision and epoch."""
        return ProposalBuilder(self, control_kind=control_kind)


@dataclass
class ProposalBuilder:
    """Fluent builder producing wire-compliant Yanshi v2 ``Proposal`` dicts."""

    ctx: DecideContext
    control_kind: str = "EXECUTION_CONTROL_KIND_DONE"
    barrier: str = "COMMIT_BARRIER_STATE_ONLY"
    intents: list[dict[str, Any]] = field(default_factory=list)
    proposal_id: str | None = None
    _new_exact_snapshot: bytes | None = None
    _new_exact_snapshot_artifact_ref: str = ""
    _biz_state_version: str = ""
    _resume_at: str = ""

    def add_intent(self, intent: dict[str, Any]) -> ProposalBuilder:
        self.intents.append(intent)
        return self

    def reply(self, text: str, *, intent_id: str | None = None, recipient: str = "end_user") -> ProposalBuilder:
        iid = intent_id or f"out-{self.ctx.exec_id}-{self.ctx.state_rev}"
        self.intents.append(output_intent(iid, text, recipient=recipient))
        return self

    def state(
        self,
        exact_snapshot: bytes | str | None = None,
        *,
        artifact_ref: str = "",
        biz_state_version: str = "",
    ) -> ProposalBuilder:
        """Attach an exact inline snapshot or artifact reference plus optional version."""
        if exact_snapshot is not None and artifact_ref:
            raise ValueError("exact_snapshot and artifact_ref are mutually exclusive")
        if exact_snapshot is not None:
            self._new_exact_snapshot = (
                exact_snapshot.encode("utf-8") if isinstance(exact_snapshot, str) else bytes(exact_snapshot)
            )
            self._new_exact_snapshot_artifact_ref = ""
        elif artifact_ref:
            self._new_exact_snapshot = None
            self._new_exact_snapshot_artifact_ref = artifact_ref
        if biz_state_version:
            self._biz_state_version = biz_state_version
        return self

    def continue_step(self) -> ProposalBuilder:
        """Continue the execution in a subsequent durable step."""
        self.control_kind = "EXECUTION_CONTROL_KIND_CONTINUE"
        self._resume_at = ""
        return self

    def wait_effects(self) -> ProposalBuilder:
        self.control_kind = "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"
        self._resume_at = ""
        return self

    def wait_timer(self, resume_at: str | datetime) -> ProposalBuilder:
        """Suspend execution until ``resume_at`` (RFC 3339 string or datetime)."""
        self.control_kind = "EXECUTION_CONTROL_KIND_WAIT_TIMER"
        self._resume_at = _format_rfc3339(resume_at)
        return self

    def done(self) -> ProposalBuilder:
        self.control_kind = "EXECUTION_CONTROL_KIND_DONE"
        self._resume_at = ""
        return self

    def build(self) -> dict[str, Any]:
        pid = self.proposal_id or _deterministic_proposal_id(
            self.ctx.exec_id, self.ctx.exec_epoch, self.ctx.state_rev
        )
        control: dict[str, Any] = {"kind": self.control_kind}
        if self.control_kind == "EXECUTION_CONTROL_KIND_WAIT_TIMER" and self._resume_at:
            control["resumeAt"] = self._resume_at
        out: dict[str, Any] = {
            "proposalId": pid,
            "execId": self.ctx.exec_id,
            "execEpoch": str(self.ctx.exec_epoch),
            "expectedStateRev": str(self.ctx.state_rev),
            "consumedSeq": str(self.ctx.facts_through),
            "barrier": self.barrier,
            "control": control,
        }
        if self._new_exact_snapshot is not None:
            out["newExactSnapshot"] = base64.b64encode(self._new_exact_snapshot).decode("ascii")
        elif self._new_exact_snapshot_artifact_ref:
            out["newExactSnapshotArtifactRef"] = self._new_exact_snapshot_artifact_ref
        if self._biz_state_version:
            out["bizStateVersion"] = self._biz_state_version
        if self.intents:
            out["intents"] = list(self.intents)
        return out


class DraftStream:
    """Streams live draft deltas before emitting the terminal Proposal."""

    def __init__(self, enabled: bool, *, maxsize: int = DEFAULT_DRAFT_QUEUE_SIZE) -> None:
        self.enabled = enabled
        self._queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=maxsize)

    async def send_delta(self, text: str = "", reasoning: str = "") -> None:
        """Emit an incremental visible text or reasoning delta chunk."""
        if not self.enabled or (not text and not reasoning):
            return
        delta: dict[str, str] = {}
        if text:
            delta["text"] = text
        if reasoning:
            delta["reasoning"] = reasoning
        await self._queue.put({"delta": delta})

    async def finish(self, proposal: dict[str, Any]) -> None:
        await self._queue.put({"proposal": proposal})
        await self._queue.put(None)

    async def iter_ndjson(self) -> Any:
        while True:
            item = await self._queue.get()
            if item is None:
                break
            yield (json.dumps(item, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")


DecideHandler = Callable[..., dict[str, Any] | ProposalBuilder | Awaitable[dict[str, Any] | ProposalBuilder]]


class DeciderApp:
    """Starlette-backed ASGI server implementing the Yanshi v2 Decider contract."""

    def __init__(
        self,
        handler: DecideHandler | None = None,
        *,
        guarantee_tier: str = TIER_L0_MEDIATED,
        supported_mandatory_kinds: list[str] | None = None,
        required_semantics: list[str] | None = None,
        max_body_bytes: int = MAX_BODY_BYTES,
    ) -> None:
        self._handler = handler
        self.guarantee_tier = guarantee_tier
        self.supported_mandatory_kinds = list(supported_mandatory_kinds or [])
        self.required_semantics = list(required_semantics or [])
        self.max_body_bytes = max_body_bytes
        self.app = Starlette(
            routes=[
                Route("/negotiate", self._handle_negotiate, methods=["POST"]),
                Route("/decide", self._handle_decide, methods=["POST"]),
            ]
        )

    def decide(self, fn: DecideHandler) -> DecideHandler:
        """Register the execution decision callback as a decorator."""
        self._handler = fn
        return fn

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        await self.app(scope, receive, send)

    async def _handle_negotiate(self, request: Request) -> Response:
        raw_body = await _read_bounded_body(request, self.max_body_bytes)
        if raw_body is None:
            return JSONResponse({"error": "request body too large"}, status_code=413)
        try:
            body = decode_message(load_json(raw_body), "NegotiateRequest")
        except (ValueError, OverflowError, RecursionError):
            return JSONResponse({"error": "invalid negotiate request"}, status_code=400)
        major = body.get("protocolMajor", 0)
        tier = body.get("guaranteeTier", "")
        req_sem = body.get("requiredSemantics", [])
        req_mand = body.get("supportedMandatoryKinds", [])

        resp: dict[str, Any] = {
            "protocolMajor": 2,
            "protocolMinor": 0,
            "guaranteeTier": self.guarantee_tier,
        }
        if major != 2:
            resp["rejectionCode"] = "unsupported_protocol"
            return JSONResponse(resp, status_code=422)
        if tier and tier != self.guarantee_tier:
            resp["rejectionCode"] = "unsupported_guarantee_tier"
            return JSONResponse(resp, status_code=422)
        if req_sem and not set(req_sem) <= set(self.required_semantics):
            resp["rejectionCode"] = "unsupported_required_semantics"
            return JSONResponse(resp, status_code=422)
        if req_mand and not set(req_mand) <= set(self.supported_mandatory_kinds):
            resp["rejectionCode"] = "unsupported_mandatory_kinds"
            return JSONResponse(resp, status_code=422)
        resp["requiredSemantics"] = req_sem
        resp["supportedMandatoryKinds"] = self.supported_mandatory_kinds
        return JSONResponse(resp, status_code=200)

    async def _handle_decide(self, request: Request) -> Response:
        raw_body = await _read_bounded_body(request, self.max_body_bytes)
        if raw_body is None:
            return JSONResponse({"error": "request body too large"}, status_code=413)
        try:
            body = load_json(raw_body)
            ctx = DecideContext.from_payload(body, traceparent=request.headers.get("traceparent", ""))
        except (ValueError, OverflowError, RecursionError):
            return JSONResponse({"error": "invalid decide request"}, status_code=400)
        if self._handler is None:
            return JSONResponse({"error": "decider handler not registered"}, status_code=501)
        accepts_ndjson = CONTENT_TYPE_NDJSON in request.headers.get("accept", "")
        sig = inspect.signature(self._handler)
        wants_draft = len(sig.parameters) >= 2

        if accepts_ndjson and wants_draft:
            draft = DraftStream(enabled=True)

            async def runner() -> None:
                try:
                    result = self._handler(ctx, draft)  # type: ignore[misc]
                    if inspect.isawaitable(result):
                        result = await result
                    prop = result.build() if isinstance(result, ProposalBuilder) else result
                    await draft.finish(prop)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    await draft._queue.put(None)
                    raise

            task = asyncio.create_task(runner())

            async def body_stream() -> Any:
                try:
                    async for chunk in draft.iter_ndjson():
                        yield chunk
                finally:
                    if not task.done():
                        task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

            return StreamingResponse(body_stream(), media_type=CONTENT_TYPE_NDJSON)

        draft = DraftStream(enabled=False)
        result = self._handler(ctx, draft) if wants_draft else self._handler(ctx)
        if inspect.isawaitable(result):
            result = await result
        prop = result.build() if isinstance(result, ProposalBuilder) else result
        return JSONResponse(prop, status_code=200)
