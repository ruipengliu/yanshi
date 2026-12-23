"""Async ASGI DeciderApp implementing Yanshi v2 ``/negotiate`` and ``/decide``."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from .tools import output_intent

TIER_L0_MEDIATED = "TIER_L0_MEDIATED"
CONTENT_TYPE_NDJSON = "application/x-ndjson"


def _deterministic_proposal_id(exec_id: str, exec_epoch: int, state_rev: int) -> str:
    raw = f"{exec_id}:{exec_epoch}:{state_rev}".encode("utf-8")
    return "py_" + hashlib.sha256(raw).hexdigest()[:24]


def _get(obj: dict[str, Any], camel: str, snake: str, default: Any = None) -> Any:
    if camel in obj:
        return obj[camel]
    if snake in obj:
        return obj[snake]
    return default


def _as_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    return int(val)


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

    @classmethod
    def from_payload(cls, data: dict[str, Any], traceparent: str = "") -> DecideContext:
        return cls(
            raw=data,
            session_id=str(_get(data, "sessionId", "session_id", "")),
            exec_id=str(_get(data, "execId", "exec_id", "")),
            exec_epoch=_as_int(_get(data, "execEpoch", "exec_epoch", 0)),
            state_rev=_as_int(_get(data, "stateRev", "state_rev", 0)),
            facts_through=_as_int(_get(data, "factsThrough", "facts_through", 0)),
            step_token=str(_get(data, "stepToken", "step_token", "")),
            allowed_models=list(_get(data, "allowedModels", "allowed_models", []) or []),
            new_facts=list(_get(data, "newFacts", "new_facts", []) or []),
            effect_results=list(_get(data, "effectResults", "effect_results", []) or []),
            traceparent=traceparent,
        )

    def last_user_text(self) -> str:
        """Extract the latest plain-text user input from ``inputAccepted`` facts."""
        for fact in reversed(self.new_facts):
            accepted = _get(fact, "inputAccepted", "input_accepted")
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

    def proposal(self, control_kind: str = "WAIT_OR_DONE_KIND_DONE") -> ProposalBuilder:
        """Create a ProposalBuilder pre-bound to this request's revision and epoch."""
        return ProposalBuilder(self, control_kind=control_kind)


@dataclass
class ProposalBuilder:
    """Fluent builder producing wire-compliant Yanshi v2 ``Proposal`` dicts."""

    ctx: DecideContext
    control_kind: str = "WAIT_OR_DONE_KIND_DONE"
    barrier: str = "COMMIT_BARRIER_STATE_ONLY"
    intents: list[dict[str, Any]] = field(default_factory=list)
    proposal_id: str | None = None

    def add_intent(self, intent: dict[str, Any]) -> ProposalBuilder:
        self.intents.append(intent)
        return self

    def reply(self, text: str, *, intent_id: str | None = None, recipient: str = "end_user") -> ProposalBuilder:
        iid = intent_id or f"out-{self.ctx.exec_id}-{self.ctx.state_rev}"
        self.intents.append(output_intent(iid, text, recipient=recipient))
        return self

    def wait_effects(self) -> ProposalBuilder:
        self.control_kind = "WAIT_OR_DONE_KIND_WAIT_EFFECTS"
        return self

    def done(self) -> ProposalBuilder:
        self.control_kind = "WAIT_OR_DONE_KIND_DONE"
        return self

    def build(self) -> dict[str, Any]:
        pid = self.proposal_id or _deterministic_proposal_id(
            self.ctx.exec_id, self.ctx.exec_epoch, self.ctx.state_rev
        )
        out: dict[str, Any] = {
            "proposalId": pid,
            "execId": self.ctx.exec_id,
            "execEpoch": str(self.ctx.exec_epoch),
            "expectedStateRev": str(self.ctx.state_rev),
            "consumedSeq": str(self.ctx.facts_through),
            "barrier": self.barrier,
            "control": {"kind": self.control_kind},
        }
        if self.intents:
            out["intents"] = list(self.intents)
        return out


class DraftStream:
    """Streams live draft deltas before emitting the terminal Proposal."""

    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled
        self._queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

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
    ) -> None:
        self._handler = handler
        self.guarantee_tier = guarantee_tier
        self.supported_mandatory_kinds = list(supported_mandatory_kinds or [])
        self.required_semantics = list(required_semantics or [])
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
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "invalid json"}, status_code=400)
        major = _as_int(_get(body, "protocolMajor", "protocol_major", 0))
        tier = str(_get(body, "guaranteeTier", "guarantee_tier", "") or "")
        req_sem = list(_get(body, "requiredSemantics", "required_semantics", []) or [])
        req_mand = list(_get(body, "supportedMandatoryKinds", "supported_mandatory_kinds", []) or [])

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
        if self._handler is None:
            return JSONResponse({"error": "decider handler not registered"}, status_code=501)
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "invalid json"}, status_code=400)
        ctx = DecideContext.from_payload(body, traceparent=request.headers.get("traceparent", ""))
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
                except Exception:
                    await draft._queue.put(None)
                    raise

            task = asyncio.create_task(runner())

            async def body_stream() -> Any:
                try:
                    async for chunk in draft.iter_ndjson():
                        yield chunk
                finally:
                    await task

            return StreamingResponse(body_stream(), media_type=CONTENT_TYPE_NDJSON)

        draft = DraftStream(enabled=False)
        result = self._handler(ctx, draft) if wants_draft else self._handler(ctx)
        if inspect.isawaitable(result):
            result = await result
        prop = result.build() if isinstance(result, ProposalBuilder) else result
        return JSONResponse(prop, status_code=200)
