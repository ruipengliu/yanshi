"""Receipt deduplication, online execution checker, and ProofGuard for Yanshi v1 adapters."""

from __future__ import annotations

import asyncio
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol

from ._adapter_common import (
    CLOCK_SKEW_SECONDS,
    DEFAULT_APPROVAL_PROOF_MAX_TTL,
    DEFAULT_DEDUPER_MAX_ENTRIES,
    DEFAULT_MAX_CHECK_WINDOW,
    DispatchDeadlineError,
    ExecutionDeniedError,
    InvalidBindingError,
    InvalidTokenError,
    ReplayConflictError,
    _parse_rfc3339,
    _parse_rfc3339_parts,
    _valid_text,
    compute_data_labels_sha256,
    compute_digest_binding,
)
from ._adapter_jwks import JWKSVerifier
from .wire import decode_message, load_json


class ReceiptDeduper(Protocol):
    """Records consumed execution and approval proof JTIs to block replay within the active TTL window.

    Implementations must raise ``ReplayConflictError`` or return ``False`` on replay.
    """

    def claim_execution(self, effect_id: str, jti: str) -> bool: ...


_KEYED_RETRY_MODE = "IDEMPOTENCY_MODE_KEYED_RETRY"


def _normalize_idempotency_mode(value: Any) -> str:
    if value in (None, "", 0, "IDEMPOTENCY_MODE_UNSPECIFIED", 1, "IDEMPOTENCY_MODE_NONE"):
        return "IDEMPOTENCY_MODE_NONE"
    if value in (2, _KEYED_RETRY_MODE):
        return _KEYED_RETRY_MODE
    raise InvalidTokenError("unsupported idempotencyMode")


class MemoryReceiptDeduper:
    """Bounded, thread-safe in-memory ``ReceiptDeduper`` for single-process runs and tests.

    Tracks execution proof JTIs, approval proof JTIs, and keyed-retry effect keys independently.
    Expired entries are evicted on write. If a map reaches ``max_entries`` while all entries
    are still within their active TTL window, claiming fails closed by raising ``ReplayConflictError``.
    """

    def __init__(
        self,
        now: Callable[[], float] | None = None,
        window: float = DEFAULT_APPROVAL_PROOF_MAX_TTL + CLOCK_SKEW_SECONDS,
        max_entries: int = DEFAULT_DEDUPER_MAX_ENTRIES,
    ) -> None:
        if window <= 0 or max_entries <= 0:
            raise ValueError("window and max_entries must be positive")
        self._now = now or time.time
        self._window = float(window)
        self._max_entries = int(max_entries)
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, tuple[str, float, str]] = OrderedDict()
        self._approvals: OrderedDict[str, tuple[str, float, str]] = OrderedDict()
        self._effects: OrderedDict[str, tuple[str, float, str]] = OrderedDict()

    def _claim_into(
        self,
        table: OrderedDict[str, tuple[str, float, str]],
        effect_id: str,
        key: str,
        label: str,
        mode: str = "IDEMPOTENCY_MODE_NONE",
    ) -> bool:
        if not _valid_text(effect_id, key):
            raise InvalidTokenError("effect_id and key are required")
        norm_mode = _normalize_idempotency_mode(mode)
        now = self._now()
        with self._lock:
            while table:
                oldest_key, (_, expires_at, _) = next(iter(table.items()))
                if now < expires_at:
                    break
                table.pop(oldest_key, None)
            prior = table.get(key)
            if prior is not None:
                prior_effect, _, prior_mode = prior
                if prior_effect == effect_id and prior_mode == _KEYED_RETRY_MODE and norm_mode == _KEYED_RETRY_MODE:
                    return True
                raise ReplayConflictError(f"{label} proof jti replayed")
            if len(table) >= self._max_entries:
                raise ReplayConflictError("receipt deduper capacity exceeded")
            table[key] = (effect_id, now + self._window, norm_mode)
            return False

    def claim_execution(self, effect_id: str, jti: str) -> bool:
        self._claim_into(self._entries, effect_id, jti, "execution", "IDEMPOTENCY_MODE_NONE")
        return True

    def claim_approval(self, effect_id: str, jti: str) -> bool:
        """Record a consumed approval proof JTI to block approval replay across deliveries."""
        self._claim_into(self._approvals, effect_id, jti, "approval", "IDEMPOTENCY_MODE_NONE")
        return True

    def claim_approval_mode(self, effect_id: str, jti: str, mode: str) -> bool:
        """Record an approval proof JTI under ``mode``; returns ``True`` on keyed retry replay."""
        return self._claim_into(self._approvals, effect_id, jti, "approval", mode)

    def claim_effect_mode(self, effect_id: str, key: str, mode: str) -> bool:
        """Record an exempt effect key under ``mode``; returns ``True`` on keyed retry replay."""
        return self._claim_into(self._effects, effect_id, key, "effect", mode)


class ExecutionChecker(Protocol):
    """Authority callback verifying and consuming one delivery online."""

    def check_execution(self, request: dict[str, Any]) -> dict[str, Any]: ...


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed redirect blocker preventing credential forwarding on 3xx responses."""

    def _reject(self, code: int) -> Any:
        raise ExecutionDeniedError(f"execution check rejected redirect with HTTP {code}")

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        self._reject(code)

    def http_error_301(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        self._reject(code)

    def http_error_302(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        self._reject(code)

    def http_error_303(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        self._reject(code)

    def http_error_307(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        self._reject(code)

    def http_error_308(self, req: Any, fp: Any, code: int, msg: str, headers: Any) -> Any:
        self._reject(code)


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())
_MAX_EXECUTION_CHECK_BYTES = 1 << 20


def _validate_checker_url(url: str) -> str:
    trimmed = url.strip()
    if not trimmed or "\\" in trimmed:
        raise ValueError("invalid execution check URL")
    parsed = urllib.parse.urlsplit(trimmed)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("invalid execution check URL")
    return trimmed


class HTTPExecutionChecker:
    """HTTP client calling Yanshi's POST /v1/internal/effects/check-execution endpoint."""

    def __init__(self, url: str, token: str, timeout: float = 5.0) -> None:
        self._url = _validate_checker_url(url)
        self._token = token
        self._timeout = timeout

    def check_execution(self, request: dict[str, Any]) -> dict[str, Any]:
        body = json.dumps(request).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        req = urllib.request.Request(
            self._url,
            data=body,
            headers=headers,
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout) as resp:  # noqa: S310
                raw = resp.read(_MAX_EXECUTION_CHECK_BYTES + 1)
                if len(raw) > _MAX_EXECUTION_CHECK_BYTES:
                    raise ExecutionDeniedError("execution check response too large")
                return decode_message(load_json(raw), "ExecutionCheckResponse")
        except ExecutionDeniedError:
            raise
        except urllib.error.HTTPError as exc:
            try:
                raise ExecutionDeniedError(f"execution check rejected with HTTP {exc.code}") from exc
            finally:
                exc.close()
        except Exception as exc:
            raise ExecutionDeniedError("execution check failed") from exc

    async def acheck_execution(self, request: dict[str, Any]) -> dict[str, Any]:
        """Async wrapper around ``check_execution`` executed off the event loop."""
        return await asyncio.to_thread(self.check_execution, request)


@dataclass(frozen=True)
class ControlledExpectation:
    """Trusted receiver expectations independent of the incoming dispatch envelope."""

    domain: str
    audience: str
    adapter_id: str
    receiver_id: str
    spec: dict[str, Any]
    policy_version: str = ""
    expected_operation: str = ""
    expected_recipient: str = ""
    allowed_business_lines: list[str] = field(default_factory=list)
    require_approval: bool = False
    request_id: str = ""


@dataclass(frozen=True)
class ControlledDecision:
    """Authorization decision allowing execution strictly before ``valid_until``."""

    execution_jti: str
    approval_jti: str
    revocation_epoch: int
    valid_until: float
    replay: bool = False


class ProofGuard:
    """Validates both proof layers and performs online execution-check consumption."""

    def __init__(
        self,
        verifier: JWKSVerifier,
        checker: ExecutionChecker,
        now: Callable[[], float] | None = None,
        max_check_window: float = DEFAULT_MAX_CHECK_WINDOW,
        deduper: ReceiptDeduper | None = None,
    ) -> None:
        self._verifier = verifier
        self._checker = checker
        self._now = now or time.time
        self._max_check_window = max_check_window if max_check_window > 0 else DEFAULT_MAX_CHECK_WINDOW
        self._deduper = deduper

    async def aauthorize_controlled(
        self, raw_dispatch: dict[str, Any], expected: ControlledExpectation
    ) -> ControlledDecision:
        """Async non-blocking wrapper around ``authorize_controlled``."""
        return await asyncio.to_thread(self.authorize_controlled, raw_dispatch, expected)

    verify_controlled_dispatch = aauthorize_controlled

    def authorize_controlled(
        self, raw_dispatch: dict[str, Any], expected: ControlledExpectation
    ) -> ControlledDecision:
        """Strictly decode and verify a ControlledDispatch envelope before executing side effects."""
        dispatch = decode_message(raw_dispatch, "ControlledDispatch")
        if dispatch.get("protocolVersion") != 1:
            raise InvalidTokenError("expected controlled dispatch protocolVersion 1")
        req = dispatch.get("request", {})
        cmd = dispatch.get("command", {})
        auth = dispatch.get("authorization", {})
        spec = expected.spec
        raw_mode = spec["idempotencyMode"] if "idempotencyMode" in spec else spec.get("idempotency_mode")
        idem_mode = _normalize_idempotency_mode(raw_mode)
        if (
            expected.adapter_id != cmd.get("adapterId")
            or expected.receiver_id != cmd.get("receiverId")
            or spec.get("capabilityId") != req.get("capabilityId")
            or spec.get("capabilityVersion") != req.get("capabilityVersion")
            or spec.get("canonicalizerVersion") != cmd.get("canonicalizerVersion")
        ):
            raise InvalidTokenError("dispatch identity mismatch")
        if expected.policy_version and expected.policy_version != cmd.get("policyVersion"):
            raise InvalidTokenError("policy_version mismatch")
        if expected.expected_operation and expected.expected_operation != cmd.get("operation"):
            raise InvalidTokenError("operation mismatch")
        if expected.expected_recipient and expected.expected_recipient != cmd.get("recipient"):
            raise InvalidTokenError("recipient mismatch")
        if expected.allowed_business_lines and cmd.get("businessLine") not in expected.allowed_business_lines:
            raise InvalidTokenError("business_line not allowed")

        requires_prepare = bool(spec.get("requiresPrepare", False))
        params_sha, proj_sha = compute_digest_binding(
            cmd,
            requires_prepare,
            session_id=cmd.get("sessionId"),
            effect_id=req.get("effectId"),
            capability_id=req.get("capabilityId"),
            recipient=cmd.get("recipient"),
        )
        if params_sha != req.get("paramsSha256") or proj_sha != cmd.get("projectionSha256"):
            raise InvalidBindingError("digest binding mismatch")
        dl_sec, dl_nanos = _parse_rfc3339_parts(req["deadline"])
        deadline = dl_sec + dl_nanos / 1_000_000_000.0
        if self._now() >= deadline:
            raise DispatchDeadlineError("dispatch deadline passed")

        has_approved = "approved" in auth and auth.get("approved") is not None
        has_exempt = "exempt" in auth and auth.get("exempt") is not None
        if has_approved == has_exempt:
            raise InvalidTokenError("authorization must specify exactly one of approved or exempt")
        approved = auth.get("approved") if has_approved else None
        if expected.require_approval and not approved:
            raise InvalidTokenError("approval proof required")
        approval_jti = ""
        approval_exp = float("inf")
        if approved:
            life = self._verifier.verify_approval_proof(
                approved["approvalProof"],
                expected.domain,
                {
                    "audience": expected.audience,
                    "effect_id": req["effectId"],
                    "capability_version": req["capabilityVersion"],
                    "resource": cmd["resource"],
                    "params_sha256": params_sha,
                    "projection_sha256": proj_sha,
                    "approver": approved["approver"],
                    "revocation_epoch": auth["revocationEpoch"],
                },
            )
            approval_jti, approval_exp = life.jti, life.expires_at

        binding = {
            "protocol_version": 1,
            "audience": expected.audience,
            "business_line": cmd["businessLine"],
            "end_user": cmd["endUser"],
            "session_id": cmd["sessionId"],
            "exec_id": cmd["execId"],
            "effect_id": req["effectId"],
            "adapter_id": cmd["adapterId"],
            "receiver_id": cmd["receiverId"],
            "recipient": cmd["recipient"],
            "resource": cmd["resource"],
            "operation": cmd["operation"],
            "capability_id": req["capabilityId"],
            "capability_version": req["capabilityVersion"],
            "canonicalizer_version": cmd["canonicalizerVersion"],
            "params_sha256": params_sha,
            "projection_sha256": proj_sha,
            "policy_version": cmd["policyVersion"],
            "data_labels_sha256": compute_data_labels_sha256(cmd.get("dataLabels")),
            "dispatch_epoch": req["dispatchEpoch"],
            "delivery_no": req["deliveryNo"],
            "session_seq": cmd["sessionSeq"],
            "revocation_epoch": auth["revocationEpoch"],
            "deadline_seconds": dl_sec,
            "deadline_nanos": dl_nanos,
            "approval_required": bool(approved),
            "approval_jti": approval_jti,
        }
        exec_life = self._verifier.verify_execution_proof(auth["executionProof"], expected.domain, binding)
        if exec_life.expires_at > dl_sec or (approved and exec_life.expires_at > approval_exp):
            raise InvalidTokenError("execution proof exceeds deadline or approval lifetime")

        request_id = expected.request_id or f"chk:{req['effectId']}:{req['deliveryNo']}"
        check_resp = self._checker.check_execution(
            {
                "requestId": request_id,
                "sessionId": cmd["sessionId"],
                "effectId": req["effectId"],
                "dispatchEpoch": req["dispatchEpoch"],
                "deliveryNo": req["deliveryNo"],
                "executionProof": auth["executionProof"],
            }
        )
        checked_at = self._now()
        if (
            check_resp.get("requestId") != request_id
            or not check_resp.get("authorized")
            or check_resp.get("rejectionCode")
            or check_resp.get("revocationEpoch") != auth["revocationEpoch"]
        ):
            raise ExecutionDeniedError("authority rejected execution check")
        valid_until = min(
            exec_life.expires_at,
            _parse_rfc3339(check_resp["validUntil"]),
            checked_at + self._max_check_window,
        )
        if checked_at >= valid_until:
            raise DispatchDeadlineError("execution check window elapsed")
        replay = False
        if self._deduper is not None:
            if not self._deduper.claim_execution(req["effectId"], exec_life.jti):
                raise ReplayConflictError("execution proof jti replayed")
            if approved and approval_jti:
                if hasattr(self._deduper, "claim_approval_mode"):
                    replay = bool(self._deduper.claim_approval_mode(req["effectId"], approval_jti, idem_mode))
                elif hasattr(self._deduper, "claim_approval"):
                    if not self._deduper.claim_approval(req["effectId"], approval_jti):
                        raise ReplayConflictError("approval proof jti replayed")
            elif idem_mode == _KEYED_RETRY_MODE and hasattr(self._deduper, "claim_effect_mode"):
                effect_key = f"effect:{cmd['sessionId']}:{req['effectId']}"
                replay = bool(self._deduper.claim_effect_mode(req["effectId"], effect_key, idem_mode))
            if self._now() >= valid_until:
                raise DispatchDeadlineError("execution check window elapsed")
        return ControlledDecision(
            execution_jti=exec_life.jti,
            approval_jti=approval_jti,
            revocation_epoch=auth["revocationEpoch"],
            valid_until=valid_until,
            replay=replay,
        )
