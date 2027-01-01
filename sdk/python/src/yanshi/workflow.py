"""Durable L2 Workflow orchestrator for Yanshi v1 (symmetric with Go ``sdk/go/orchestrator``).

Translates deterministic multi-step Python workflows into kernel-committed v1 Proposals with:
- Automatic ``exact_snapshot`` checkpointing (inline <= 64 KiB, automatic ``SnapshotClient`` spillover > 64 KiB)
- Strict Fail-Closed checkpoint validation (duplicate keys, unknown fields, version & receipt matching)
- Automatic ``intent_id -> effect_id`` binding from ``ProposalAccepted`` receipts across crash recovery
- Explicit ``EffectOutcome`` inspection surfacing ``UNKNOWN`` and ``FAILED_CONFIRMED`` cleanly
- Zero external runtime dependencies for ``Workflow``/``WorkflowRunner``; optional Starlette ASGI via ``wf.asgi()``
"""

from __future__ import annotations

import base64
import copy
import hashlib
import inspect
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol

from .decider import (
    MAX_EXACT_SNAPSHOT_BYTES,
    TIER_L0_MEDIATED,
    DecideContext,
    DeciderApp,
    DraftStream,
    EffectOutcome,
)
from .snapshots import SnapshotClient
from .tools import jcs_sha256

_CHECKPOINT_FIELDS = frozenset({"cursor", "completed", "values", "effects", "pending", "proposal_id"})


class SnapshotUploader(Protocol):
    """Custom snapshot artifact uploader (sync or async)."""

    def __call__(self, session_id: str, proposal_id: str, data: bytes) -> str | Awaitable[str]: ...


class SnapshotReader(Protocol):
    """Custom snapshot artifact reader (sync or async)."""

    def __call__(self, session_id: str, artifact_ref: str) -> bytes | Awaitable[bytes]: ...


@dataclass(frozen=True)
class EffectTarget:
    """Destination verified by L0 and summary displayed on approval screens."""

    recipient: str
    resource: str
    texts: tuple[str, ...] | list[str] = ()
    artifact_refs: tuple[str, ...] | list[str] = ()
    external_urls: tuple[str, ...] | list[str] = ()


def _stable_id(prefix: str, ctx: DecideContext, *keys: str) -> str:
    parts = [prefix, ctx.exec_id, str(ctx.state_rev), *keys]
    h = hashlib.sha256()
    for part in parts:
        encoded = part.encode("utf-8")
        h.update(f"{len(encoded)}:".encode("ascii"))
        h.update(encoded)
    return f"{prefix}_{h.hexdigest()}"


def _format_rfc3339(value: str | datetime) -> str:
    if isinstance(value, str):
        if not value.strip():
            raise ValueError("invalid resume time")
        return value
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _encode_strict_json(value: Any) -> bytes:
    raw = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return raw.encode("utf-8")


def _decode_strict_json_object(raw: bytes) -> dict[str, Any]:
    def no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in pairs:
            if k in out:
                raise ValueError(f"duplicate json object key {k!r}")
            out[k] = v
        return out

    def reject_constant(token: str) -> Any:
        raise ValueError(f"invalid json constant {token!r}")

    parsed = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=no_duplicates,
        parse_constant=reject_constant,
    )
    if not isinstance(parsed, dict):
        raise ValueError("invalid checkpoint object")
    return parsed


def _payload_bytes(payload: Mapping[str, Any] | bytes | str) -> bytes:
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return _encode_strict_json(dict(payload))


def bind_intent(intent: dict[str, Any], target: EffectTarget) -> dict[str, Any]:
    """Bind raw ``paramsJson`` (base64) and ``safetyProjection`` with RFC 8785 JCS SHA-256."""
    if not isinstance(intent, dict) or not target.recipient or not target.resource:
        raise ValueError("intent recipient and resource are required")
    bound = copy.deepcopy(intent)
    params_b64 = bound.get("paramsJson", "")
    raw_params = base64.b64decode(params_b64) if isinstance(params_b64, str) and params_b64 else b"{}"
    _, digest = jcs_sha256(raw_params)
    bound["recipient"] = target.recipient
    bound["resource"] = target.resource
    if target.artifact_refs:
        bound["artifactRefs"] = list(target.artifact_refs)
    proj: dict[str, Any] = {
        "recipient": target.recipient,
        "payloadSha256": digest,
    }
    if target.texts:
        proj["texts"] = list(target.texts)
    if target.artifact_refs:
        proj["artifactRefs"] = list(target.artifact_refs)
    if target.external_urls:
        proj["externalUrls"] = list(target.external_urls)
    bound["safetyProjection"] = proj
    return bound


@dataclass
class _Checkpoint:
    cursor: int = 0
    completed: dict[str, bool] = field(default_factory=dict)
    values: dict[str, Any] = field(default_factory=dict)
    effects: dict[str, str] = field(default_factory=dict)
    pending: list[str] = field(default_factory=list)
    proposal_id: str = ""

    def to_json_bytes(self) -> bytes:
        doc: dict[str, Any] = {
            "cursor": self.cursor,
            "completed": self.completed,
            "values": self.values,
        }
        if self.effects:
            doc["effects"] = self.effects
        if self.pending:
            doc["pending"] = self.pending
        if self.proposal_id:
            doc["proposal_id"] = self.proposal_id
        return _encode_strict_json(doc)

    @classmethod
    def from_json_bytes(cls, raw: bytes) -> _Checkpoint:
        obj = _decode_strict_json_object(raw)
        unknown = set(obj.keys()) - _CHECKPOINT_FIELDS
        if unknown:
            raise ValueError(f"unknown checkpoint field {sorted(unknown)[0]!r}")

        cursor = obj.get("cursor", -1)
        if cursor is None:
            cursor = -1
        if isinstance(cursor, bool) or not isinstance(cursor, int):
            raise ValueError("invalid workflow cursor")

        completed = obj.get("completed")
        if not isinstance(completed, dict) or not completed:
            raise ValueError("invalid workflow snapshot")
        for k, v in completed.items():
            if not isinstance(k, str) or not isinstance(v, bool):
                raise ValueError("invalid completed workflow step")

        values = obj.get("values")
        if not isinstance(values, dict):
            raise ValueError("invalid workflow snapshot")

        effects_raw = obj.get("effects")
        if effects_raw is None:
            effects: dict[str, str] = {}
        elif isinstance(effects_raw, dict) and all(
            isinstance(k, str) and isinstance(v, str) for k, v in effects_raw.items()
        ):
            effects = dict(effects_raw)
        else:
            raise ValueError("invalid workflow effect mapping")

        pending_raw = obj.get("pending")
        if pending_raw is None:
            pending: list[str] = []
        elif isinstance(pending_raw, list) and all(isinstance(x, str) for x in pending_raw):
            pending = list(pending_raw)
        else:
            raise ValueError("invalid workflow pending intents")

        proposal_id = obj.get("proposal_id")
        if not isinstance(proposal_id, str) or not proposal_id:
            raise ValueError("invalid workflow snapshot")

        return cls(
            cursor=cursor,
            completed=dict(completed),
            values=dict(values),
            effects=effects,
            pending=pending,
            proposal_id=proposal_id,
        )

    def bind_effects(self, ctx: DecideContext) -> None:
        receipt: dict[str, Any] | None = None
        for fact in ctx.new_facts:
            p = fact.get("proposalAccepted")
            if not isinstance(p, dict):
                continue
            if p.get("execId") != ctx.exec_id or int(p.get("stateRev", 0)) != ctx.state_rev:
                continue
            if receipt is not None or p.get("proposalId") != self.proposal_id:
                raise ValueError("ambiguous or mismatched workflow receipt")
            receipt = p
        if receipt is None:
            raise ValueError("missing workflow receipt or mismatched pending intents")
        effect_ids = receipt.get("effectIds") or []
        if not isinstance(effect_ids, list) or len(effect_ids) != len(self.pending):
            raise ValueError("missing workflow receipt or mismatched pending intents")
        seen: set[str] = set()
        for key, eid in self.effects.items():
            if not key or not eid or eid in seen:
                raise ValueError("invalid workflow effect mapping")
            seen.add(eid)
        for key, eid in zip(self.pending, effect_ids, strict=True):
            if not key or not isinstance(eid, str) or not eid or key in self.effects or eid in seen:
                raise ValueError("invalid pending effect mapping")
            self.effects[key] = eid
            seen.add(eid)
        self.pending = []


StepFunc = Callable[["StepContext"], None | Awaitable[None]]
BranchChooser = Callable[["StepContext"], str | Awaitable[str]]


@dataclass(frozen=True)
class _StepDef:
    key: str
    run: StepFunc


class StepContext:
    """Read/write execution context supplied to each durable workflow step."""

    def __init__(
        self,
        *,
        request: DecideContext,
        workflow: Workflow,
        state: _Checkpoint,
        step: str,
        proposal_id: str,
        draft: DraftStream | None = None,
    ) -> None:
        self.request = request
        self._workflow = workflow
        self._state = state
        self._step = step
        self._branch = ""
        self._proposal_id = proposal_id
        self._draft = draft
        self._intents: list[dict[str, Any]] = []
        self._barrier = "COMMIT_BARRIER_STATE_ONLY"
        self._control: dict[str, Any] = {"kind": "EXECUTION_CONTROL_KIND_CONTINUE"}
        self._next_set = False

    async def send_draft(self, text: str = "", reasoning: str = "") -> None:
        """Stream an incremental text or reasoning delta when NDJSON streaming is active."""
        if self._draft is None:
            return
        await self._draft.send_delta(text, reasoning)

    def set(self, key: str, value: Any) -> None:
        """Persist a strict-JSON-serializable value in the workflow checkpoint."""
        if not isinstance(key, str) or not key:
            raise ValueError("workflow value key is required")
        # Round-trip through strict JSON to guarantee deterministic replayability.
        raw = _encode_strict_json(value)
        self._state.values[key] = json.loads(raw.decode("utf-8"))

    def get(self, key: str, default: Any = None) -> Any:
        """Read a previously persisted workflow value (deep-copied to prevent accidental mutation)."""
        if key not in self._state.values:
            return default
        return copy.deepcopy(self._state.values[key])

    def has(self, key: str) -> bool:
        return key in self._state.values

    def completed(self, key: str) -> bool:
        return bool(self._state.completed.get(key, False))

    def effect_id(self, intent_id: str) -> str:
        """Return the kernel-assigned ``effect_id`` bound to ``intent_id``, or ``""``."""
        return self._state.effects.get(intent_id, "")

    def effect_outcome(self, id_or_intent_id: str) -> EffectOutcome | None:
        """Return the latest recorded :class:`EffectOutcome` for a bound ``intent_id`` or ``effect_id``."""
        eid = self._state.effects.get(id_or_intent_id) or id_or_intent_id
        return self.request.effect_outcome(eid)

    def successful_inline_result(self, id_or_intent_id: str) -> dict[str, Any] | None:
        """Return the verified complete inline result body for a bound ``intent_id`` or ``effect_id``."""
        eid = self._state.effects.get(id_or_intent_id) or id_or_intent_id
        return self.request.successful_inline_result(eid)

    def capability_version(self, capability_id: str) -> str:
        """Return the advertised version for ``capability_id`` in the current request."""
        return self.request.capability_version(capability_id)

    def last_user_text(self) -> str:
        """Extract the latest plain-text user input from the current request."""
        return self.request.last_user_text()

    def go_to(self, key: str) -> None:
        """Jump workflow execution cursor to the named step ``key``."""
        for idx, step in enumerate(self._workflow._steps):
            if step.key == key:
                self._state.cursor = idx
                self._next_set = True
                return
        raise ValueError(f"unknown workflow step {key!r}")

    def _set_control(self, control: dict[str, Any]) -> None:
        if self._control["kind"] != "EXECUTION_CONTROL_KIND_CONTINUE":
            raise ValueError("workflow step has multiple control decisions")
        self._control = control
        self._barrier = "COMMIT_BARRIER_NO_UNCONSUMED_FACTS"

    def wait_effects(self, *effect_ids: str) -> None:
        """Suspend execution until the specified effects (or all effects emitted in this step) settle."""
        if not effect_ids and not self._intents:
            raise ValueError("wait requires effects")
        ctrl: dict[str, Any] = {"kind": "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"}
        if effect_ids:
            ctrl["effectIds"] = list(effect_ids)
        self._set_control(ctrl)

    def wait_timer(self, resume_at: str | datetime) -> None:
        """Suspend execution until ``resume_at`` (RFC 3339 string or UTC datetime)."""
        self._set_control({
            "kind": "EXECUTION_CONTROL_KIND_WAIT_TIMER",
            "resumeAt": _format_rfc3339(resume_at),
        })

    def done(self) -> None:
        """Mark the execution complete."""
        self._set_control({"kind": "EXECUTION_CONTROL_KIND_DONE"})

    def fail(self, failure_code: str) -> None:
        """Terminate the execution with a controlled failure code."""
        ctrl: dict[str, Any] = {"kind": "EXECUTION_CONTROL_KIND_FAIL"}
        if failure_code:
            ctrl["failureCode"] = failure_code
        self._set_control(ctrl)

    def emit(self, key: str, intent: dict[str, Any]) -> str:
        """Emit an intent with a deterministic ``intent_id`` scoped to this revision, step, and branch."""
        if not key or not isinstance(intent, dict):
            raise ValueError("intent key and effect are required")
        cloned = copy.deepcopy(intent)
        iid = _stable_id("intent", self.request, self._step, self._branch, key)
        if any(prev.get("intentId") == iid for prev in self._intents):
            raise ValueError(f"duplicate intent key {key!r}")
        cloned["intentId"] = iid
        self._intents.append(cloned)
        if self._barrier == "COMMIT_BARRIER_STATE_ONLY":
            self._barrier = "COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS"
        return iid

    def _emit_bound(
        self,
        key: str,
        kind: str,
        target: EffectTarget,
        payload: Mapping[str, Any] | bytes | str,
        *,
        extra: dict[str, Any] | None = None,
    ) -> str:
        raw = _payload_bytes(payload)
        intent: dict[str, Any] = {
            "kind": kind,
            "paramsJson": base64.b64encode(raw).decode("ascii"),
        }
        if extra:
            intent.update(extra)
        bound = bind_intent(intent, target)
        return self.emit(key, bound)

    def capability(
        self,
        key: str,
        capability_id: str,
        capability_version: str,
        target: EffectTarget,
        payload: Mapping[str, Any] | bytes | str,
    ) -> str:
        """Emit a bound ``EFFECT_KIND_CAPABILITY`` intent."""
        if not capability_id or not capability_version:
            raise ValueError("capability_id and capability_version are required")
        return self._emit_bound(
            key,
            "EFFECT_KIND_CAPABILITY",
            target,
            payload,
            extra={"capabilityId": capability_id, "capabilityVersion": capability_version},
        )

    def output(
        self,
        key: str,
        target: EffectTarget,
        payload: Mapping[str, Any] | bytes | str,
    ) -> str:
        """Emit a bound ``EFFECT_KIND_OUTPUT`` intent."""
        return self._emit_bound(
            key,
            "EFFECT_KIND_OUTPUT",
            target,
            payload,
            extra={"capabilityId": "output", "capabilityVersion": "v1"},
        )

    def reply(self, text: str, *, key: str = "reply", recipient: str = "end_user") -> str:
        """Convenience wrapper emitting a bound plain-text ``EFFECT_KIND_OUTPUT`` intent."""
        if not text:
            raise ValueError("reply text is required")
        return self.output(
            key,
            EffectTarget(recipient=recipient, resource=f"output://{recipient}/{key}", texts=(text,)),
            {"text": text},
        )

    def interaction(
        self,
        key: str,
        target: EffectTarget,
        payload: Mapping[str, Any] | bytes | str,
    ) -> str:
        """Emit a bound ``EFFECT_KIND_INTERACTION`` intent."""
        return self._emit_bound(
            key,
            "EFFECT_KIND_INTERACTION",
            target,
            payload,
            extra={"capabilityId": "interaction", "capabilityVersion": "v1"},
        )

    def schedule(
        self,
        key: str,
        target: EffectTarget,
        payload: Mapping[str, Any] | bytes | str,
    ) -> str:
        """Emit a bound ``EFFECT_KIND_SCHEDULE`` intent."""
        return self._emit_bound(
            key,
            "EFFECT_KIND_SCHEDULE",
            target,
            payload,
            extra={"capabilityId": "schedule", "capabilityVersion": "v1"},
        )

    def spawn_child(
        self,
        key: str,
        target: EffectTarget,
        payload: Mapping[str, Any] | bytes | str,
    ) -> str:
        """Emit a bound ``EFFECT_KIND_CHILD_EXECUTION`` intent."""
        return self._emit_bound(
            key,
            "EFFECT_KIND_CHILD_EXECUTION",
            target,
            payload,
            extra={"capabilityId": "child_execution", "capabilityVersion": "v1"},
        )

    def cancel(self, key: str, effect_id: str, target: EffectTarget) -> str:
        """Emit a bound ``EFFECT_KIND_CANCEL`` intent targeting ``effect_id``."""
        if not effect_id:
            raise ValueError("cancel requires target effect_id")
        return self._emit_bound(
            key,
            "EFFECT_KIND_CANCEL",
            target,
            b"{}",
            extra={"targetEffectId": effect_id},
        )

    def compensate(self, key: str, effect_id: str, intent: dict[str, Any]) -> str:
        """Emit a compensating intent linked via ``compensationOf``."""
        if not effect_id or not isinstance(intent, dict):
            raise ValueError("compensation requires an effect to compensate and a new intent")
        cloned = copy.deepcopy(intent)
        cloned["compensationOf"] = effect_id
        return self.emit(key, cloned)


class Workflow:
    """Declarative durable multi-step workflow definition."""

    def __init__(self, *, biz_version: str, biz_state_version: str) -> None:
        self.biz_version = biz_version
        self.biz_state_version = biz_state_version
        self._steps: list[_StepDef] = []

    def step(self, key: str, fn: StepFunc | None = None) -> Any:
        """Register a step either fluently (``wf.step("a", fn)``) or as a decorator (``@wf.step("a")``)."""
        if fn is not None:
            self._steps.append(_StepDef(key=key, run=fn))
            return self

        def decorator(target: StepFunc) -> StepFunc:
            self._steps.append(_StepDef(key=key, run=target))
            return target

        return decorator

    def branch(self, key: str, choose: BranchChooser) -> Workflow:
        """Register a branching step that jumps to the step key returned by ``choose``."""
        if choose is None:
            raise ValueError("branch requires a chooser function")

        async def _run(ctx: StepContext) -> None:
            nxt = choose(ctx)
            if inspect.isawaitable(nxt):
                nxt = await nxt
            ctx.go_to(nxt)

        self._steps.append(_StepDef(key=key, run=_run))
        return self

    def parallel(self, key: str, branches: Mapping[str, StepFunc]) -> Workflow:
        """Execute named branches in deterministic sorted key order within one revision and wait for all effects."""
        names = sorted(branches.keys())
        if not names or any(not n or branches[n] is None for n in names):
            raise ValueError("parallel requires at least one valid named branch")
        copied = dict(branches)

        async def _run(ctx: StepContext) -> None:
            for name in names:
                ctx._branch = name
                res = copied[name](ctx)
                if inspect.isawaitable(res):
                    await res
                if ctx._next_set or ctx._control["kind"] != "EXECUTION_CONTROL_KIND_CONTINUE":
                    raise ValueError("parallel branches must emit intents without changing workflow control")
            ctx._branch = ""
            ctx.wait_effects()

        self._steps.append(_StepDef(key=key, run=_run))
        return self

    def runner(
        self,
        *,
        snapshots: SnapshotClient | None = None,
        uploader: SnapshotUploader | None = None,
        reader: SnapshotReader | None = None,
    ) -> WorkflowRunner:
        """Create a :class:`WorkflowRunner` bound to this workflow definition."""
        return WorkflowRunner(self, snapshots=snapshots, uploader=uploader, reader=reader)

    def asgi(
        self,
        *,
        snapshots: SnapshotClient | None = None,
        uploader: SnapshotUploader | None = None,
        reader: SnapshotReader | None = None,
        guarantee_tier: str = TIER_L0_MEDIATED,
        supported_mandatory_kinds: Sequence[str] | None = None,
        required_semantics: Sequence[str] | None = None,
        mandatory_validator: Callable[[dict[str, Any]], bool] | None = None,
    ) -> DeciderApp:
        """Mount this workflow onto a Starlette-backed :class:`DeciderApp` ASGI application."""
        runner = self.runner(snapshots=snapshots, uploader=uploader, reader=reader)
        return DeciderApp(
            runner.handle_decide,
            guarantee_tier=guarantee_tier,
            supported_mandatory_kinds=list(supported_mandatory_kinds) if supported_mandatory_kinds is not None else None,
            required_semantics=list(required_semantics) if required_semantics is not None else None,
            mandatory_validator=mandatory_validator,
        )


class WorkflowRunner:
    """Executes a :class:`Workflow` for each Yanshi v1 ``DecideContext``."""

    def __init__(
        self,
        workflow: Workflow,
        *,
        snapshots: SnapshotClient | None = None,
        uploader: SnapshotUploader | None = None,
        reader: SnapshotReader | None = None,
    ) -> None:
        self.workflow = workflow
        self.snapshots = snapshots
        self.uploader = uploader
        self.reader = reader

    async def handle_decide(self, ctx: DecideContext, draft: DraftStream | None = None) -> dict[str, Any]:
        """Restore checkpoint state, execute the current step, and return a wire-compliant Proposal dict."""
        w = self.workflow
        if not w.biz_version or not w.biz_state_version or not w._steps:
            raise ValueError("workflow requires both versions and at least one step")
        if ctx.biz_version != w.biz_version:
            raise ValueError("unsupported workflow version")

        keys: set[str] = set()
        for step in w._steps:
            if not step.key or step.run is None or step.key in keys:
                raise ValueError("invalid or duplicate workflow step")
            keys.add(step.key)

        state = await self._restore(ctx, keys)
        if state.cursor < 0 or state.cursor >= len(w._steps):
            raise ValueError("invalid workflow cursor")

        current = w._steps[state.cursor]
        proposal_id = _stable_id("proposal", ctx, current.key)
        sc = StepContext(
            request=ctx,
            workflow=w,
            state=state,
            step=current.key,
            proposal_id=proposal_id,
            draft=draft,
        )
        res = current.run(sc)
        if inspect.isawaitable(res):
            await res

        state.completed[current.key] = True
        if not sc._next_set:
            state.cursor += 1

        if state.cursor == len(w._steps) and sc._control["kind"] == "EXECUTION_CONTROL_KIND_CONTINUE":
            sc.done()
        if state.cursor == len(w._steps) and sc._control["kind"] in (
            "EXECUTION_CONTROL_KIND_WAIT_TIMER",
            "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
        ):
            raise ValueError("waiting workflow needs a continuation step")

        state.proposal_id = proposal_id
        state.pending = [str(intent["intentId"]) for intent in sc._intents]
        raw_snapshot = state.to_json_bytes()

        proposal: dict[str, Any] = {
            "proposalId": proposal_id,
            "execId": ctx.exec_id,
            "execEpoch": str(ctx.exec_epoch),
            "expectedStateRev": str(ctx.state_rev),
            "consumedSeq": str(ctx.facts_through),
            "barrier": sc._barrier,
            "bizStateVersion": w.biz_state_version,
            "control": sc._control,
        }
        if sc._intents:
            proposal["intents"] = sc._intents

        if len(raw_snapshot) <= MAX_EXACT_SNAPSHOT_BYTES:
            proposal["newExactSnapshot"] = base64.b64encode(raw_snapshot).decode("ascii")
            return proposal

        ref = await self._spill_snapshot(ctx, proposal_id, raw_snapshot)
        if not isinstance(ref, str) or not ref.startswith("artifact://") or ref == "artifact://":
            raise ValueError("invalid snapshot artifact reference")
        proposal["newExactSnapshotArtifactRef"] = ref
        return proposal

    async def _restore(self, ctx: DecideContext, keys: set[str]) -> _Checkpoint:
        raw = ctx.exact_snapshot
        ref = ctx.exact_snapshot_artifact_ref
        if ctx.state_rev == 0 and not raw and not ref and not ctx.biz_state_version:
            return _Checkpoint()
        if ctx.state_rev == 0 or ctx.biz_state_version != self.workflow.biz_state_version or (not raw) == (not ref):
            raise ValueError("missing workflow snapshot or unsupported state version")
        if ref:
            raw = await self._read_snapshot(ctx, ref)
        state = _Checkpoint.from_json_bytes(raw)
        for k, done in state.completed.items():
            if not done or k not in keys:
                raise ValueError("invalid completed workflow step")
        state.bind_effects(ctx)
        return state

    async def _spill_snapshot(self, ctx: DecideContext, proposal_id: str, raw: bytes) -> str:
        if self.uploader is not None:
            out = self.uploader(ctx.session_id, proposal_id, raw)
            return await out if inspect.isawaitable(out) else out
        if self.snapshots is not None and ctx.step_token:
            return await self.snapshots.aput_snapshot(
                step_token=ctx.step_token,
                data=raw,
                traceparent=ctx.traceparent,
            )
        raise ValueError("workflow snapshot exceeds 64 KiB and no artifact uploader is configured")

    async def _read_snapshot(self, ctx: DecideContext, ref: str) -> bytes:
        if self.reader is not None:
            out = self.reader(ctx.session_id, ref)
            return await out if inspect.isawaitable(out) else out
        if self.snapshots is not None and ctx.step_token:
            return await self.snapshots.aget_snapshot(
                step_token=ctx.step_token,
                artifact_ref=ref,
                traceparent=ctx.traceparent,
            )
        raise ValueError("workflow snapshot artifact reader is unavailable")
