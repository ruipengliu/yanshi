"""Async ASGI DeciderApp implementing Yanshi v1 ``/negotiate`` and ``/decide``."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import inspect
import json
from dataclasses import asdict, dataclass, field, is_dataclass
from datetime import datetime, timezone
from email.message import Message
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Generic, Mapping, TypeVar

try:
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import JSONResponse, Response, StreamingResponse
    from starlette.routing import Route

    _HAS_STARLETTE = True
except ImportError:  # pragma: no cover - optional ASGI server dependency
    Starlette = Request = JSONResponse = Response = StreamingResponse = Route = None  # type: ignore[assignment,misc]
    _HAS_STARLETTE = False

from .tools import capability_intent, output_intent
from .wire import decode_message, load_json
from .wire_schema import ENUMS

if TYPE_CHECKING:
    from .snapshots import SnapshotClient

_ParamsT = TypeVar("_ParamsT")


@dataclass(frozen=True)
class CapabilityBinding:
    """Derived recipient, resource, safety projection fields, and labels for a typed capability."""

    recipient: str
    resource: str
    texts: tuple[str, ...] = ()
    artifact_refs: tuple[str, ...] = ()
    external_urls: tuple[str, ...] = ()
    data_labels: tuple[str, ...] = ()


@dataclass(frozen=True)
class CapabilitySpec(Generic[_ParamsT]):
    """Typed capability definition that binds JCS params and SafetyProjection automatically."""

    capability_id: str
    default_version: str
    bind: Callable[[_ParamsT], CapabilityBinding]

    def intent(
        self,
        intent_id: str,
        params: _ParamsT,
        *,
        ctx: DecideContext | None = None,
        version: str | None = None,
    ) -> dict[str, Any]:
        if not intent_id or not self.capability_id:
            raise ValueError("CapabilitySpec requires intent_id and capability_id")
        if is_dataclass(params) and not isinstance(params, type):
            payload: Any = asdict(params)
        elif isinstance(params, Mapping):
            payload = dict(params)
        else:
            raise ValueError(f"capability {self.capability_id!r} params must be a mapping or dataclass")
        resolved = version if version is not None else self.default_version
        if ctx is not None:
            advertised = ctx.capability_version(self.capability_id)
            if advertised:
                if resolved and advertised != resolved:
                    raise ValueError(
                        f"capability {self.capability_id!r} version mismatch: advertised {advertised!r} != {resolved!r}"
                    )
                resolved = advertised
        if not resolved:
            raise ValueError(f"capability {self.capability_id!r} requires a resolved version")
        binding = self.bind(params)
        if not binding.recipient:
            raise ValueError(f"capability {self.capability_id!r} binding requires recipient")
        intent = capability_intent(
            intent_id,
            self.capability_id,
            payload,
            capability_version=resolved,
            recipient=binding.recipient,
            resource=binding.resource,
            texts=list(binding.texts) if binding.texts else [],
        )
        proj = intent["safetyProjection"]
        if binding.artifact_refs:
            proj["artifactRefs"] = list(binding.artifact_refs)
            intent["artifactRefs"] = list(binding.artifact_refs)
        if binding.external_urls:
            proj["externalUrls"] = list(binding.external_urls)
        if binding.data_labels:
            intent["dataLabels"] = list(binding.data_labels)
        return intent


def define_capability(
    capability_id: str,
    default_version: str,
    bind: Callable[[_ParamsT], CapabilityBinding],
) -> CapabilitySpec[_ParamsT]:
    """Define a typed capability with automatic RFC 8785 JCS SafetyProjection derivation."""
    return CapabilitySpec(capability_id=capability_id, default_version=default_version, bind=bind)


TIER_L0_MEDIATED = "TIER_L0_MEDIATED"
TIER_STEP_CHECKPOINT = "TIER_STEP_CHECKPOINT"
STANDARD_SEMANTICS = ("strict_proposal_json", "effect_intents", "durable_control")
MAX_NEGOTIATE_BYTES = 64 * 1024
MAX_EXACT_SNAPSHOT_BYTES = 64 * 1024
CONTENT_TYPE_NDJSON = "application/x-ndjson"
MAX_BODY_BYTES = 8 * 1024 * 1024
DEFAULT_DRAFT_QUEUE_SIZE = 256


def _supports(have: list[str], needed: list[str]) -> bool:
    available, requested = set(have), set(needed)
    return (
        "" not in available
        and len(available) == len(have)
        and len(requested) == len(needed)
        and requested <= available
    )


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


def _validate_window(req: dict[str, Any], snapshot: bytes) -> None:
    seq, through = req.get("consumedSeq", 0), req.get("factsThrough", 0)
    if (
        not req.get("sessionId") or not req.get("execId") or not req.get("bizVersion")
        or not req.get("execEpoch") or seq > through
        or (snapshot and req.get("exactSnapshotArtifactRef")) or len(snapshot) > MAX_EXACT_SNAPSHOT_BYTES
    ):
        raise ValueError("invalid decide envelope")
    # 合并两个已排序的序列，不展开跨度可能超过内存的撤回范围。
    facts, spans = iter(req.get("newFacts", [])), iter(req.get("supersededFacts", []))
    fact, span = next(facts, None), next(spans, None)
    while fact is not None or span is not None:
        if seq >= through:
            raise ValueError("decide facts exceed upper bound")
        if span is not None and span.get("fromSeq") == seq + 1:
            end = span.get("throughSeq", 0)
            if not seq < end <= through:
                raise ValueError("invalid superseded fact range")
            seq, span = end, next(spans, None)
        elif fact is not None and fact.get("seq") == seq + 1 and fact.get("sessionId") == req["sessionId"]:
            seq, fact = seq + 1, next(facts, None)
        else:
            raise ValueError("invalid decide fact sequence")
    if seq != through:
        raise ValueError("incomplete decide fact sequence")


@dataclass(frozen=True)
class EffectOutcome:
    """Structured view of the latest recorded evidence and matched inline result for an effect.

    Surfaces ``OUTCOME_KNOWLEDGE_UNKNOWN`` and ``OUTCOME_KNOWLEDGE_FAILED_CONFIRMED``
    explicitly so Deciders never confuse ambiguity with confirmed failure.
    """

    effect_id: str
    outcome_knowledge: str
    cancel_disposition: str = "CANCEL_DISPOSITION_NONE"
    receiver_receipt_id: str = ""
    dispatch_epoch: int = 0
    evidence_ref: str = ""
    evidence_sha256: str = ""
    evidence_media_type: str = ""
    inline_omitted: bool = False
    inline_body: dict[str, Any] | None = None

    @property
    def pending(self) -> bool:
        return self.outcome_knowledge == "OUTCOME_KNOWLEDGE_PENDING"

    @property
    def succeeded(self) -> bool:
        return self.outcome_knowledge == "OUTCOME_KNOWLEDGE_SUCCEEDED"

    @property
    def failed_confirmed(self) -> bool:
        return self.outcome_knowledge == "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED"

    @property
    def unknown(self) -> bool:
        return self.outcome_knowledge == "OUTCOME_KNOWLEDGE_UNKNOWN"

    @property
    def conflicted_review(self) -> bool:
        return self.outcome_knowledge == "OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW"

    @property
    def complete_inline_body(self) -> dict[str, Any] | None:
        """Return the inline body only on unambiguous, non-omitted, non-error, non-truncated success."""
        if (
            not self.succeeded
            or not self.evidence_ref
            or not self.evidence_sha256
            or self.inline_omitted
            or self.inline_body is None
            or self.inline_body.get("isError")
            or self.inline_body.get("truncated")
        ):
            return None
        return self.inline_body

    def classify(self) -> EffectOutcomeState:
        """Classify this outcome into a closed algebraic sum type; fails closed on unknown values."""
        if self.outcome_knowledge == "OUTCOME_KNOWLEDGE_PENDING":
            return EffectPending(self)
        if self.outcome_knowledge == "OUTCOME_KNOWLEDGE_SUCCEEDED":
            return EffectSucceeded(self, self.complete_inline_body)
        if self.outcome_knowledge == "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED":
            return EffectFailedConfirmed(self)
        if self.outcome_knowledge == "OUTCOME_KNOWLEDGE_UNKNOWN":
            return EffectUnknown(self)
        if self.outcome_knowledge == "OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW":
            return EffectConflictedReview(self)
        raise ValueError(f"unrecognized outcome knowledge: {self.outcome_knowledge!r}")


@dataclass(frozen=True)
class EffectPending:
    outcome: EffectOutcome


@dataclass(frozen=True)
class EffectSucceeded:
    outcome: EffectOutcome
    complete_inline_body: dict[str, Any] | None


@dataclass(frozen=True)
class EffectFailedConfirmed:
    outcome: EffectOutcome


@dataclass(frozen=True)
class EffectUnknown:
    outcome: EffectOutcome


@dataclass(frozen=True)
class EffectConflictedReview:
    outcome: EffectOutcome


EffectOutcomeState = EffectPending | EffectSucceeded | EffectFailedConfirmed | EffectUnknown | EffectConflictedReview


def match_effect_outcome(
    outcome: EffectOutcome,
    *,
    pending: Callable[[EffectOutcome], Any],
    succeeded: Callable[[EffectOutcome, dict[str, Any] | None], Any],
    failed_confirmed: Callable[[EffectOutcome], Any],
    unknown: Callable[[EffectOutcome], Any],
    conflicted_review: Callable[[EffectOutcome], Any],
) -> Any:
    """Exhaustively dispatch over an ``EffectOutcome``; fails closed on unknown variants."""
    state = outcome.classify()
    if isinstance(state, EffectPending):
        return pending(state.outcome)
    if isinstance(state, EffectSucceeded):
        return succeeded(state.outcome, state.complete_inline_body)
    if isinstance(state, EffectFailedConfirmed):
        return failed_confirmed(state.outcome)
    if isinstance(state, EffectUnknown):
        return unknown(state.outcome)
    return conflicted_review(state.outcome)


@dataclass(frozen=True)
class ControlContinue:
    def to_proto_json(self) -> dict[str, Any]:
        return {"kind": "EXECUTION_CONTROL_KIND_CONTINUE"}


@dataclass(frozen=True)
class ControlWaitEffects:
    effect_ids: tuple[str, ...] = ()

    def to_proto_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"}
        if self.effect_ids:
            out["effectIds"] = list(self.effect_ids)
        return out


@dataclass(frozen=True)
class ControlWaitTimer:
    resume_at: str | datetime

    def to_proto_json(self) -> dict[str, Any]:
        return {"kind": "EXECUTION_CONTROL_KIND_WAIT_TIMER", "resumeAt": _format_rfc3339(self.resume_at)}


@dataclass(frozen=True)
class ControlDone:
    def to_proto_json(self) -> dict[str, Any]:
        return {"kind": "EXECUTION_CONTROL_KIND_DONE"}


@dataclass(frozen=True)
class ControlFail:
    failure_code: str

    def to_proto_json(self) -> dict[str, Any]:
        return {"kind": "EXECUTION_CONTROL_KIND_FAIL", "failureCode": self.failure_code}


ProposalControl = ControlContinue | ControlWaitEffects | ControlWaitTimer | ControlDone | ControlFail


@dataclass(frozen=True)
class DecideContext:
    """Parsed view of a Yanshi v1 ``DecideRequest``."""

    raw: dict[str, Any]
    session_id: str
    exec_id: str
    biz_version: str
    consumed_seq: int
    exec_epoch: int
    state_rev: int
    facts_through: int
    step_token: str
    new_facts: list[dict[str, Any]]
    effect_results: list[dict[str, Any]]
    traceparent: str = ""
    exact_snapshot: bytes = b""
    exact_snapshot_artifact_ref: str = ""
    biz_state_version: str = ""
    capabilities: list[dict[str, Any]] = field(default_factory=list)
    active_data_labels: list[str] = field(default_factory=list)
    superseded_facts: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_payload(cls, data: dict[str, Any], traceparent: str = "") -> DecideContext:
        """Validate a decoded DecideRequest, retaining the original payload in raw."""
        req = decode_message(data, "DecideRequest")
        snapshot_b64 = req.get("exactSnapshot", "")
        snapshot_bytes = base64.b64decode(snapshot_b64) if snapshot_b64 else b""
        _validate_window(req, snapshot_bytes)
        return cls(
            raw=data,
            biz_version=req["bizVersion"],
            consumed_seq=req.get("consumedSeq", 0),
            session_id=req.get("sessionId", ""),
            exec_id=req.get("execId", ""),
            exec_epoch=req.get("execEpoch", 0),
            state_rev=req.get("stateRev", 0),
            facts_through=req.get("factsThrough", 0),
            step_token=req.get("stepToken", ""),
            new_facts=req.get("newFacts", []),
            effect_results=req.get("effectResults", []),
            traceparent=traceparent,
            exact_snapshot=snapshot_bytes,
            exact_snapshot_artifact_ref=req.get("exactSnapshotArtifactRef", ""),
            biz_state_version=req.get("bizStateVersion", ""),
            capabilities=req.get("capabilities", []),
            active_data_labels=req.get("activeDataLabels", []),
            superseded_facts=req.get("supersededFacts", []),
        )

    def capability_version(self, capability_id: str) -> str:
        """Return the advertised version for ``capability_id`` in this request, or ``""``."""
        if not capability_id:
            return ""
        for cap in self.capabilities:
            if cap.get("capabilityId") == capability_id:
                return str(cap.get("capabilityVersion") or "")
        return ""

    def effect_outcome(self, effect_id: str) -> EffectOutcome | None:
        """Return the latest recorded evidence and matched inline result view for ``effect_id``."""
        if not effect_id:
            return None
        latest = next(
            (
                event
                for fact in reversed(self.new_facts)
                if (event := fact.get("effectEvidenceRecorded")) and event.get("effectId") == effect_id
            ),
            None,
        )
        if not latest:
            return None
        ref = str(latest.get("evidenceRef") or "")
        digest = str(latest.get("evidenceSha256") or "")
        inline_omitted = False
        inline_body: dict[str, Any] | None = None
        if ref and digest:
            matches = [
                view
                for view in self.effect_results
                if view.get("effectId") == effect_id
                and view.get("evidenceRef") == ref
                and view.get("evidenceSha256") == digest
            ]
            if len(matches) == 1:
                inline_omitted = bool(matches[0].get("inlineOmitted", False))
                if not inline_omitted:
                    body = matches[0].get("inlineBody")
                    if isinstance(body, dict):
                        inline_body = body
            elif len(matches) > 1:
                inline_omitted = True
        return EffectOutcome(
            effect_id=effect_id,
            outcome_knowledge=str(latest.get("outcomeKnowledge") or "OUTCOME_KNOWLEDGE_UNSPECIFIED"),
            cancel_disposition=str(latest.get("cancelDisposition") or "CANCEL_DISPOSITION_UNSPECIFIED"),
            receiver_receipt_id=str(latest.get("receiverReceiptId") or ""),
            dispatch_epoch=int(latest.get("dispatchEpoch") or 0),
            evidence_ref=ref,
            evidence_sha256=digest,
            evidence_media_type=str(latest.get("evidenceMediaType") or ""),
            inline_omitted=inline_omitted,
            inline_body=inline_body,
        )

    def successful_inline_result(self, effect_id: str) -> dict[str, Any] | None:
        """Return the complete body matching the latest evidence. Validate its business meaning separately."""
        outcome = self.effect_outcome(effect_id)
        return outcome.complete_inline_body if outcome is not None else None

    def last_user_text(self) -> str:
        """Extract the latest plain-text user input from ``inputAccepted`` facts."""
        for fact in reversed(self.new_facts):
            accepted = fact.get("inputAccepted")
            if not isinstance(accepted, dict):
                continue
            parts: list[str] = []
            for block in accepted.get("input", []) or []:
                if isinstance(block, dict):
                    text_obj = block.get("text")
                    if isinstance(text_obj, dict):
                        t = text_obj.get("text")
                        if isinstance(t, str) and len(t) > 0:
                            parts.append(t)
            if parts:
                return "\n".join(parts)
        return ""

    def proposal(self, control_kind: str = "EXECUTION_CONTROL_KIND_DONE") -> ProposalBuilder:
        """Create a ProposalBuilder pre-bound to this request's revision and epoch."""
        return ProposalBuilder(self, control_kind=control_kind)

    def resolve_exact_snapshot(self, client: SnapshotClient) -> bytes:
        """Return inline exact snapshot bytes or fetch spilled bytes via ``step_token``."""
        if self.exact_snapshot:
            return self.exact_snapshot
        if self.exact_snapshot_artifact_ref:
            return client.get_snapshot(
                step_token=self.step_token,
                artifact_ref=self.exact_snapshot_artifact_ref,
                traceparent=self.traceparent,
            )
        return b""

    async def aresolve_exact_snapshot(self, client: SnapshotClient) -> bytes:
        """Async version of :meth:`resolve_exact_snapshot`."""
        if self.exact_snapshot:
            return self.exact_snapshot
        if self.exact_snapshot_artifact_ref:
            return await client.aget_snapshot(
                step_token=self.step_token,
                artifact_ref=self.exact_snapshot_artifact_ref,
                traceparent=self.traceparent,
            )
        return b""


@dataclass
class ProposalBuilder:
    """Fluent builder producing wire-compliant Yanshi v1 ``Proposal`` dicts."""

    ctx: DecideContext
    control_kind: str = "EXECUTION_CONTROL_KIND_DONE"
    barrier: str | None = None
    intents: list[dict[str, Any]] = field(default_factory=list)
    proposal_id: str | None = None
    _new_exact_snapshot: bytes | None = None
    _new_exact_snapshot_artifact_ref: str = ""
    _biz_state_version: str = ""
    _resume_at: str = ""
    _wait_effect_ids: list[str] = field(default_factory=list)
    _failure_code: str = ""

    def with_barrier(self, barrier: str) -> ProposalBuilder:
        """Explicitly set the ``CommitBarrier`` override for this proposal."""
        self.barrier = barrier
        return self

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

    def exact_snapshot_spill(
        self,
        snapshot: bytes | str,
        client: SnapshotClient | None = None,
        *,
        biz_state_version: str = "",
        uploader: Callable[[str, str, bytes], str] | None = None,
    ) -> ProposalBuilder:
        """Inline snapshot up to 64 KiB, or spill larger payloads via ``uploader`` or ``/v1/snapshots``."""
        raw = snapshot.encode("utf-8") if isinstance(snapshot, str) else bytes(snapshot)
        if len(raw) <= MAX_EXACT_SNAPSHOT_BYTES:
            return self.state(raw, biz_state_version=biz_state_version)
        if uploader is not None:
            pid = self.proposal_id or self._default_proposal_id()
            self.proposal_id = pid
            uri = uploader(self.ctx.session_id, pid, raw)
        elif client is not None and self.ctx.step_token:
            uri = client.put_snapshot(
                step_token=self.ctx.step_token,
                data=raw,
                traceparent=self.ctx.traceparent,
            )
        else:
            raise ValueError("exact snapshot exceeds 64 KiB and no artifact uploader is configured")
        if not isinstance(uri, str) or not uri.startswith("artifact://") or uri == "artifact://":
            raise ValueError("invalid snapshot artifact reference")
        return self.state(artifact_ref=uri, biz_state_version=biz_state_version)

    async def aexact_snapshot_spill(
        self,
        snapshot: bytes | str,
        client: SnapshotClient | None = None,
        *,
        biz_state_version: str = "",
        uploader: Callable[[str, str, bytes], Any] | None = None,
    ) -> ProposalBuilder:
        """Async version of :meth:`exact_snapshot_spill`."""
        raw = snapshot.encode("utf-8") if isinstance(snapshot, str) else bytes(snapshot)
        if len(raw) <= MAX_EXACT_SNAPSHOT_BYTES:
            return self.state(raw, biz_state_version=biz_state_version)
        if uploader is not None:
            pid = self.proposal_id or self._default_proposal_id()
            self.proposal_id = pid
            res = uploader(self.ctx.session_id, pid, raw)
            uri = await res if inspect.isawaitable(res) else res
        elif client is not None and self.ctx.step_token:
            uri = await client.aput_snapshot(
                step_token=self.ctx.step_token,
                data=raw,
                traceparent=self.ctx.traceparent,
            )
        else:
            raise ValueError("exact snapshot exceeds 64 KiB and no artifact uploader is configured")
        if not isinstance(uri, str) or not uri.startswith("artifact://") or uri == "artifact://":
            raise ValueError("invalid snapshot artifact reference")
        return self.state(artifact_ref=uri, biz_state_version=biz_state_version)

    def _default_proposal_id(self) -> str:
        raw_id = f"{self.ctx.exec_id}:{self.ctx.exec_epoch}:{self.ctx.state_rev}".encode()
        return f"py_{hashlib.sha256(raw_id).hexdigest()[:24]}"

    def continue_step(self) -> ProposalBuilder:
        """Continue the execution in a subsequent durable step."""
        self.control_kind = "EXECUTION_CONTROL_KIND_CONTINUE"
        self._resume_at = ""
        self._wait_effect_ids = []
        self._failure_code = ""
        return self

    def wait_effects(self, effect_ids: list[str] | None = None) -> ProposalBuilder:
        self.control_kind = "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"
        self._resume_at = ""
        self._wait_effect_ids = list(effect_ids or [])
        self._failure_code = ""
        return self

    def wait_timer(self, resume_at: str | datetime) -> ProposalBuilder:
        """Suspend execution until ``resume_at`` (RFC 3339 string or datetime)."""
        self.control_kind = "EXECUTION_CONTROL_KIND_WAIT_TIMER"
        self._resume_at = _format_rfc3339(resume_at)
        self._wait_effect_ids = []
        self._failure_code = ""
        return self

    def done(self) -> ProposalBuilder:
        self.control_kind = "EXECUTION_CONTROL_KIND_DONE"
        self._resume_at = ""
        self._wait_effect_ids = []
        self._failure_code = ""
        return self

    def fail(self, failure_code: str) -> ProposalBuilder:
        """Terminate execution with a controlled failure code."""
        self.control_kind = "EXECUTION_CONTROL_KIND_FAIL"
        self._resume_at = ""
        self._wait_effect_ids = []
        self._failure_code = failure_code
        return self

    def _effective_barrier(self) -> str:
        if self.barrier is not None:
            return self.barrier
        if self.control_kind in (
            "EXECUTION_CONTROL_KIND_DONE",
            "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
            "EXECUTION_CONTROL_KIND_WAIT_TIMER",
            "EXECUTION_CONTROL_KIND_FAIL",
        ):
            return "COMMIT_BARRIER_NO_UNCONSUMED_FACTS"
        if self.intents:
            return "COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS"
        return "COMMIT_BARRIER_STATE_ONLY"

    def build(self) -> dict[str, Any]:
        pid = self.proposal_id or _deterministic_proposal_id(
            self.ctx.exec_id, self.ctx.exec_epoch, self.ctx.state_rev
        )
        control: dict[str, Any] = {"kind": self.control_kind}
        if self.control_kind == "EXECUTION_CONTROL_KIND_WAIT_EFFECTS" and self._wait_effect_ids:
            control["effectIds"] = list(self._wait_effect_ids)
        if self.control_kind == "EXECUTION_CONTROL_KIND_WAIT_TIMER" and self._resume_at:
            control["resumeAt"] = self._resume_at
        if self.control_kind == "EXECUTION_CONTROL_KIND_FAIL" and self._failure_code:
            control["failureCode"] = self._failure_code
        out: dict[str, Any] = {
            "proposalId": pid,
            "execId": self.ctx.exec_id,
            "execEpoch": str(self.ctx.exec_epoch),
            "expectedStateRev": str(self.ctx.state_rev),
            "consumedSeq": str(self.ctx.facts_through),
            "barrier": self._effective_barrier(),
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


def _wire_bytes(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _accepts_drafts(headers: list[str]) -> bool:
    for header in headers:
        for token in header.split(","):
            if token.partition(";")[0].strip().lower() != CONTENT_TYPE_NDJSON:
                continue
            item = Message()
            item["Content-Type"] = token
            try:
                if 0 < float(item.get_param("q", "1")) <= 1:
                    return True
            except (TypeError, ValueError):
                continue
    return False


class DraftStream:
    """Send incremental deltas. Only the app can emit a terminal proposal."""

    def __init__(self, enabled: bool, *, maxsize: int = DEFAULT_DRAFT_QUEUE_SIZE) -> None:
        if maxsize <= 0:
            raise ValueError("a positive draft queue capacity is required")
        self.enabled = enabled
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue(maxsize=maxsize)
        self._remaining = MAX_BODY_BYTES
        self._closed = False
        self._failed = False

    async def send_delta(self, text: str = "", reasoning: str = "") -> None:
        """Send one delta during the callback. A failed write aborts the response."""
        if self._closed or self._failed:
            raise RuntimeError("draft stream closed")
        if not self.enabled:
            return
        try:
            if not isinstance(text, str) or not isinstance(reasoning, str):
                raise ValueError("invalid draft delta")
            if not text and not reasoning:
                return
            if len(text) + len(reasoning) > self._remaining:
                raise ValueError("draft exceeds response limit")
            delta = {k: v for k, v in (("text", text), ("reasoning", reasoning)) if v}
            line = _wire_bytes({"delta": delta}) + b"\n"
            if len(line) > self._remaining:
                raise ValueError("draft exceeds response limit")
            self._remaining -= len(line)
            await self._queue.put(line)
        except (Exception, asyncio.CancelledError):
            self._failed = True
            raise


DecideHandler = Callable[..., dict[str, Any] | ProposalBuilder | Awaitable[dict[str, Any] | ProposalBuilder]]


class DeciderApp:
    """Starlette-backed ASGI server implementing the Yanshi v1 Decider contract."""

    def __init__(
        self,
        handler: DecideHandler | None = None,
        *,
        guarantee_tier: str = TIER_L0_MEDIATED,
        supported_mandatory_kinds: list[str] | None = None,
        required_semantics: list[str] | None = None,
        mandatory_validator: Callable[[dict[str, Any]], bool] | None = None,
        max_body_bytes: int = MAX_BODY_BYTES,
    ) -> None:
        if not _HAS_STARLETTE:
            raise ImportError(
                "DeciderApp requires the optional 'decider' extra (install with `pip install 'yanshi-sdk[decider]'`)"
            )
        self._handler = handler
        self._mandatory_validator = mandatory_validator
        self.guarantee_tier = guarantee_tier
        self.supported_mandatory_kinds = list(supported_mandatory_kinds or [])
        self.required_semantics = list(STANDARD_SEMANTICS if required_semantics is None else required_semantics)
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
        if self.supported_mandatory_kinds and self._mandatory_validator is None:
            return JSONResponse({"error": "mandatory validator required"}, status_code=503)
        raw_body = await _read_bounded_body(request, min(self.max_body_bytes, MAX_NEGOTIATE_BYTES))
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
            "protocolMajor": 1,
            "protocolMinor": 0,
            "guaranteeTier": self.guarantee_tier,
        }
        if major != 1:
            resp["rejectionCode"] = "unsupported_protocol"
            return JSONResponse(resp, status_code=422)
        if self.guarantee_tier not in (TIER_L0_MEDIATED, TIER_STEP_CHECKPOINT) or (tier and tier != self.guarantee_tier):
            resp["rejectionCode"] = "unsupported_guarantee_tier"
            return JSONResponse(resp, status_code=422)
        if not _supports(self.required_semantics, req_sem):
            resp["rejectionCode"] = "unsupported_required_semantics"
            return JSONResponse(resp, status_code=422)
        if len(req_mand) != len(self.supported_mandatory_kinds) or not _supports(
            self.supported_mandatory_kinds, req_mand
        ):
            resp["rejectionCode"] = "unsupported_mandatory_kinds"
            return JSONResponse(resp, status_code=422)
        resp["requiredSemantics"] = req_sem
        resp["supportedMandatoryKinds"] = self.supported_mandatory_kinds
        return JSONResponse(resp, status_code=200)

    def _allows_constraints(self, message: dict[str, Any]) -> bool:
        for rule in message.get("mandatory", []):
            if (
                not rule.get("kind") or not rule.get("version")
                or rule["kind"] not in self.supported_mandatory_kinds
                or self._mandatory_validator is None or self._mandatory_validator(rule) is not True
            ):
                return False
        return True

    def _encode_proposal(self, ctx: DecideContext, proposal: dict[str, Any]) -> bytes:
        # 校验实际将要发送的字节，保留原始 uint64 字符串表示。
        raw = _wire_bytes(proposal)
        if len(raw) > MAX_BODY_BYTES:
            raise ValueError("decision exceeds response limit")
        p = decode_message(load_json(raw), "Proposal")
        snapshot = p.get("newExactSnapshot", "")
        if (
            not p.get("proposalId") or p.get("execId") != ctx.exec_id or p.get("execEpoch") != ctx.exec_epoch
            or p.get("expectedStateRev", 0) != ctx.state_rev
            or not ctx.consumed_seq <= p.get("consumedSeq", 0) <= ctx.facts_through
            or not ENUMS["CommitBarrier"].get(p.get("barrier", ""))
            or not ENUMS["ExecutionControlKind"].get(p.get("control", {}).get("kind", ""))
            or (snapshot and p.get("newExactSnapshotArtifactRef"))
            or len(base64.b64decode(snapshot)) > MAX_EXACT_SNAPSHOT_BYTES
            or not self._allows_constraints(p)
        ):
            raise ValueError("invalid decision")
        for intent in p.get("intents", []):
            kind = intent.get("kind", "")
            if not intent.get("intentId") or not ENUMS["EffectKind"].get(kind) or not self._allows_constraints(intent):
                raise ValueError("invalid intent")
            if kind == "EFFECT_KIND_CAPABILITY" and not (intent.get("capabilityId") and intent.get("capabilityVersion")):
                raise ValueError("incomplete capability")
            if kind == "EFFECT_KIND_CANCEL" and not intent.get("targetEffectId"):
                raise ValueError("missing cancellation target")
            for dep in intent.get("sourceDependencies", []):
                if not dep.get("sourceKind") or not dep.get("sourceId") or dep.get("sourceEpoch", 0) >= 2**63:
                    raise ValueError("invalid source dependency")
        return raw

    async def _handle_decide(self, request: Request) -> Response:
        if self.supported_mandatory_kinds and self._mandatory_validator is None:
            return JSONResponse({"error": "mandatory validator required"}, status_code=503)
        raw_body = await _read_bounded_body(request, self.max_body_bytes)
        if raw_body is None:
            return JSONResponse({"error": "request body too large"}, status_code=413)
        try:
            body = load_json(raw_body)
            ctx = DecideContext.from_payload(body, traceparent=request.headers.get("traceparent", ""))
        except (ValueError, OverflowError, RecursionError):
            return JSONResponse({"error": "invalid decide request"}, status_code=400)
        try:
            if any(not self._allows_constraints(fact.get("envelope", {})) for fact in ctx.new_facts):
                return JSONResponse({"error": "unsupported mandatory constraint"}, status_code=422)
        except Exception:
            return JSONResponse({"error": "constraint validation failed"}, status_code=500)
        handler = self._handler
        if handler is None:
            return JSONResponse({"error": "decider handler not registered"}, status_code=501)
        wants_draft = len(inspect.signature(handler).parameters) >= 2
        draft = DraftStream(enabled=wants_draft and _accepts_drafts(request.headers.getlist("accept")))

        async def invoke() -> bytes:
            try:
                result = handler(ctx, draft) if wants_draft else handler(ctx)
                if inspect.isawaitable(result):
                    result = await result
            finally:
                draft._closed = True
            return self._encode_proposal(ctx, result.build() if isinstance(result, ProposalBuilder) else result)

        if not draft.enabled:
            try:
                return Response(await invoke(), media_type="application/json")
            except Exception:
                return JSONResponse({"error": "decision failed"}, status_code=500)

        async def body_stream() -> Any:
            # 流开启后无法再更改 HTTP 状态。出错时以缺失终帧表示失败，不能伪造完成。
            closed = False

            async def runner() -> None:
                try:
                    proposal = b'{"proposal":' + await invoke() + b"}\n"
                    if not draft._failed and len(proposal) <= draft._remaining:
                        await draft._queue.put(proposal)
                except Exception:
                    return
                finally:
                    if not closed:
                        await draft._queue.put(None)

            task = asyncio.create_task(runner())
            try:
                while (line := await draft._queue.get()) is not None:
                    yield line
            finally:
                closed = True
                if not task.done():
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        return StreamingResponse(body_stream(), media_type=CONTENT_TYPE_NDJSON)
