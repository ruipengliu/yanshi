"""Effect adapter verifier SDK for Yanshi v2 controlled dispatch."""

from __future__ import annotations

import base64
import hashlib
import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Protocol

from .ed25519 import verify_ed25519
from .jcs import canonicalize_json
from .wire import decode_message, load_json

APPROVAL_JWT_TYPE = "yanshi-approval+jwt"
EXECUTION_JWT_TYPE = "yanshi-execution+jwt"
DEFAULT_MAX_CHECK_WINDOW = 2.0


class AdapterAuthError(ValueError):
    """Base error for rejected controlled dispatch tokens or bindings."""


class InvalidTokenError(AdapterAuthError):
    """JWT header, signature, purpose, domain, or claim verification failed."""


class InvalidBindingError(AdapterAuthError):
    """Envelope digests or safety projections did not match bound proof claims."""


class ApprovalExpiredError(AdapterAuthError):
    """Approval proof expired before execution started."""


class DispatchDeadlineError(AdapterAuthError):
    """Dispatch or online check window elapsed before execution could start."""


class ExecutionDeniedError(AdapterAuthError):
    """Online authority check denied execution."""


def _b64url_decode(segment: str) -> bytes:
    if not segment or any(c in segment for c in "+/="):
        raise InvalidTokenError("invalid base64url segment")
    return base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _parse_rfc3339(raw: str) -> float:
    if not isinstance(raw, str):
        raise InvalidTokenError("invalid timestamp")
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise InvalidTokenError("invalid timestamp") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


@dataclass(frozen=True)
class TokenLifetime:
    """Verified token identifier and expiry timestamp (UNIX seconds)."""

    jti: str
    expires_at: float


@dataclass(frozen=True)
class JWK:
    """Single Ed25519 verification key published by the Yanshi kernel JWKS."""

    kid: str
    x: str
    purpose: str
    domain: str
    kty: str = "OKP"
    crv: str = "Ed25519"
    alg: str = "EdDSA"
    use: str = "sig"


class JWKSVerifier:
    """Offline EdDSA (Ed25519) verifier for Yanshi approval and execution proof JWTs."""

    def __init__(self, keys: dict[str, tuple[JWK, bytes]], now: Callable[[], float] | None = None) -> None:
        self._keys = dict(keys)
        self._now = now or time.time

    @classmethod
    def from_jwks(cls, jwks: dict[str, Any], now: Callable[[], float] | None = None) -> "JWKSVerifier":
        entries = jwks.get("keys")
        if not isinstance(entries, list):
            raise InvalidTokenError("JWKS missing keys array")
        parsed: dict[str, tuple[JWK, bytes]] = {}
        for item in entries:
            if not isinstance(item, dict):
                raise InvalidTokenError("invalid JWK entry")
            if item.get("kty") != "OKP" or item.get("crv") != "Ed25519" or item.get("alg") != "EdDSA":
                continue
            kid = item.get("kid", "")
            x = item.get("x", "")
            purpose = item.get("purpose", "")
            domain = item.get("domain", "")
            if not all(isinstance(v, str) and v for v in (kid, x, purpose, domain)):
                raise InvalidTokenError("JWK missing required fields")
            if kid in parsed:
                raise InvalidTokenError("duplicate JWK kid")
            raw_pub = _b64url_decode(x)
            if len(raw_pub) != 32:
                raise InvalidTokenError("invalid Ed25519 public key length")
            parsed[kid] = (JWK(kid=kid, x=x, purpose=purpose, domain=domain), raw_pub)
        return cls(parsed, now=now)

    def _verify_jwt(self, token: str, expected_typ: str, expected_purpose: str, domain: str) -> dict[str, Any]:
        if not isinstance(token, str):
            raise InvalidTokenError("token must be a string")
        parts = token.split(".")
        if len(parts) != 3:
            raise InvalidTokenError("malformed JWT")
        try:
            header = load_json(_b64url_decode(parts[0]))
            claims = load_json(_b64url_decode(parts[1]))
            sig = _b64url_decode(parts[2])
        except Exception as exc:
            raise InvalidTokenError("JWT decode failed") from exc
        if not isinstance(header, dict) or not isinstance(claims, dict):
            raise InvalidTokenError("JWT header/claims must be JSON objects")
        if header.get("alg") != "EdDSA" or header.get("typ") != expected_typ:
            raise InvalidTokenError("unexpected JWT alg or typ")
        kid = header.get("kid")
        if not isinstance(kid, str) or kid not in self._keys:
            raise InvalidTokenError("unknown JWT kid")
        jwk, raw_pub = self._keys[kid]
        if jwk.purpose != expected_purpose or jwk.domain != domain:
            raise InvalidTokenError("JWT key purpose or domain mismatch")
        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
        if not verify_ed25519(raw_pub, signing_input, sig):
            raise InvalidTokenError("JWT signature verification failed")
        jti = claims.get("jti")
        exp = claims.get("exp")
        nbf = claims.get("nbf")
        if not isinstance(jti, str) or not jti or type(exp) is not int:
            raise InvalidTokenError("JWT missing jti or exp")
        now = self._now()
        if type(nbf) is int and now < nbf:
            raise InvalidTokenError("JWT not yet valid")
        if claims.get("purpose") != expected_purpose or claims.get("domain") != domain:
            raise InvalidTokenError("JWT claim purpose or domain mismatch")
        if now >= exp:
            if expected_purpose == "approval_proof":
                raise ApprovalExpiredError("approval proof expired")
            raise DispatchDeadlineError("execution proof expired")
        return claims

    def verify_approval_proof(self, token: str, domain: str, binding: dict[str, Any]) -> TokenLifetime:
        """Verify an approval proof JWT against expected binding fields."""
        claims = self._verify_jwt(token, APPROVAL_JWT_TYPE, "approval_proof", domain)
        aud = claims.get("aud")
        aud_list = [aud] if isinstance(aud, str) else aud if isinstance(aud, list) else []
        if binding["audience"] not in aud_list:
            raise InvalidBindingError("approval audience mismatch")
        for claim_key, bind_key in (
            ("effect_id", "effect_id"),
            ("capability_version", "capability_version"),
            ("resource", "resource"),
            ("params_sha256", "params_sha256"),
            ("projection_sha256", "projection_sha256"),
            ("approver", "approver"),
        ):
            if claims.get(claim_key) != binding[bind_key]:
                raise InvalidBindingError(f"approval {claim_key} mismatch")
        if claims.get("revocation_epoch") != binding["revocation_epoch"]:
            raise InvalidBindingError("approval revocation_epoch mismatch")
        return TokenLifetime(jti=claims["jti"], expires_at=float(claims["exp"]))

    def verify_execution_proof(self, token: str, domain: str, binding: dict[str, Any]) -> TokenLifetime:
        """Verify an execution proof JWT against expected binding fields."""
        claims = self._verify_jwt(token, EXECUTION_JWT_TYPE, "execution_proof", domain)
        aud = claims.get("aud")
        aud_list = [aud] if isinstance(aud, str) else aud if isinstance(aud, list) else []
        if binding["audience"] not in aud_list:
            raise InvalidBindingError("execution audience mismatch")
        for key in (
            "business_line",
            "end_user",
            "session_id",
            "exec_id",
            "effect_id",
            "adapter_id",
            "receiver_id",
            "recipient",
            "resource",
            "operation",
            "capability_id",
            "capability_version",
            "canonicalizer_version",
            "params_sha256",
            "projection_sha256",
            "policy_version",
            "data_labels_sha256",
            "dispatch_epoch",
            "delivery_no",
            "session_seq",
            "revocation_epoch",
        ):
            if claims.get(key) != binding[key]:
                raise InvalidBindingError(f"execution {key} mismatch")
        if binding.get("approval_required") and claims.get("approval_jti") != binding.get("approval_jti"):
            raise InvalidBindingError("execution approval_jti mismatch")
        return TokenLifetime(jti=claims["jti"], expires_at=float(claims["exp"]))


def compute_data_labels_sha256(labels: list[str] | None) -> str:
    """Compute canonical SHA-256 digest of deduplicated sorted data labels."""
    unique = sorted(set(labels or []))
    return _sha256_hex(canonicalize_json(json.dumps(unique)))


def compute_digest_binding(command: dict[str, Any], requires_prepare: bool) -> tuple[str, str]:
    """Compute params_sha256 and projection_sha256 matching sdk/go/adapter."""
    if requires_prepare:
        prepared = command.get("prepared")
        if not isinstance(prepared, dict):
            raise InvalidBindingError("missing prepared command payload")
        cmd_bytes = base64.b64decode(prepared.get("immutableCommand", ""))
        manifest_bytes = base64.b64decode(prepared.get("displayManifestJcs", ""))
        params_sha = _sha256_hex(canonicalize_json(cmd_bytes))
        proj_sha = _sha256_hex(canonicalize_json(manifest_bytes))
        return params_sha, proj_sha
    json_cmd = command.get("json")
    if not isinstance(json_cmd, dict):
        raise InvalidBindingError("missing json command payload")
    params_raw = base64.b64decode(json_cmd.get("paramsJson", ""))
    params_sha = _sha256_hex(canonicalize_json(params_raw))
    projection = json_cmd.get("safetyProjection")
    if not isinstance(projection, dict):
        raise InvalidBindingError("missing safetyProjection")
    proj_sha = _sha256_hex(canonicalize_json(json.dumps(projection)))
    return params_sha, proj_sha


class ExecutionChecker(Protocol):
    """Authority callback verifying and consuming one delivery online."""

    def check_execution(self, request: dict[str, Any]) -> dict[str, Any]: ...


class HTTPExecutionChecker:
    """HTTP client calling Yanshi's POST /v2/kernel/execution-check endpoint."""

    def __init__(self, url: str, token: str, timeout: float = 5.0) -> None:
        self._url = url
        self._token = token
        self._timeout = timeout

    def check_execution(self, request: dict[str, Any]) -> dict[str, Any]:
        body = json.dumps(request).encode("utf-8")
        req = urllib.request.Request(
            self._url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self._token}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self._timeout) as resp:  # noqa: S310
                return decode_message(load_json(resp.read(1 << 20)), "ExecutionCheckResponse")
        except urllib.error.HTTPError as exc:
            raise ExecutionDeniedError(f"execution check rejected with HTTP {exc.code}") from exc
        except Exception as exc:
            raise ExecutionDeniedError("execution check failed") from exc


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


class ProofGuard:
    """Validates both proof layers and performs online execution-check consumption."""

    def __init__(
        self,
        verifier: JWKSVerifier,
        checker: ExecutionChecker,
        now: Callable[[], float] | None = None,
        max_check_window: float = DEFAULT_MAX_CHECK_WINDOW,
    ) -> None:
        self._verifier = verifier
        self._checker = checker
        self._now = now or time.time
        self._max_check_window = max_check_window if max_check_window > 0 else DEFAULT_MAX_CHECK_WINDOW

    def authorize_controlled(
        self, raw_dispatch: dict[str, Any], expected: ControlledExpectation
    ) -> ControlledDecision:
        """Strictly decode and verify a ControlledDispatch envelope before executing side effects."""
        dispatch = decode_message(raw_dispatch, "ControlledDispatch")
        req = dispatch.get("request", {})
        cmd = dispatch.get("command", {})
        auth = dispatch.get("authorization", {})
        spec = expected.spec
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
        params_sha, proj_sha = compute_digest_binding(cmd, requires_prepare)
        if params_sha != req.get("paramsSha256") or proj_sha != cmd.get("projectionSha256"):
            raise InvalidBindingError("digest binding mismatch")
        deadline = _parse_rfc3339(req["deadline"])
        if self._now() >= deadline:
            raise DispatchDeadlineError("dispatch deadline passed")

        approved = auth.get("approved")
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
            "approval_required": bool(approved),
            "approval_jti": approval_jti,
        }
        exec_life = self._verifier.verify_execution_proof(auth["executionProof"], expected.domain, binding)
        if exec_life.expires_at > deadline or (approved and exec_life.expires_at > approval_exp):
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
        return ControlledDecision(
            execution_jti=exec_life.jti,
            approval_jti=approval_jti,
            revocation_epoch=auth["revocationEpoch"],
            valid_until=valid_until,
        )
