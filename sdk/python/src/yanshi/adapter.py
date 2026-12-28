"""Effect adapter verifier SDK for Yanshi v2 controlled dispatch."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Protocol

from .ed25519 import verify_ed25519
from .jcs import canonicalize_json
from .wire import decode_message, load_json

DEFAULT_MAX_CHECK_WINDOW = 2.0
DEFAULT_APPROVAL_PROOF_MAX_TTL = 300
DEFAULT_EXECUTION_PROOF_MAX_TTL = 60
CLOCK_SKEW_SECONDS = 30
DEFAULT_DEDUPER_MAX_ENTRIES = 10_000

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_RFC3339_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$"
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_RESERVED_TLDS = frozenset({"local", "localhost", "internal", "lan"})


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


class ReplayConflictError(AdapterAuthError):
    """An execution proof JTI was replayed or the deduper window is saturated."""


def _is_valid_utf8(value: str) -> bool:
    try:
        value.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _valid_text(*values: Any) -> bool:
    for value in values:
        if not isinstance(value, str) or not value.strip() or not _is_valid_utf8(value):
            return False
    return True


def _valid_digest(value: Any) -> bool:
    return isinstance(value, str) and bool(_DIGEST_RE.fullmatch(value))


def _is_strict_int(value: Any) -> bool:
    return type(value) is int


def _b64url_decode(segment: str) -> bytes:
    if not isinstance(segment, str) or not segment or any(c in segment for c in "+/="):
        raise InvalidTokenError("invalid base64url segment")
    try:
        raw = base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))
    except Exception as exc:
        raise InvalidTokenError("invalid base64url segment") from exc
    if base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii") != segment:
        raise InvalidTokenError("non-canonical base64url segment")
    return raw


def _b64_decode_strict(raw: Any) -> bytes:
    if not isinstance(raw, str) or not raw:
        raise InvalidBindingError("missing base64 payload")
    try:
        return base64.b64decode(raw, validate=True)
    except Exception as exc:
        raise InvalidBindingError("invalid base64 payload") from exc


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _parse_rfc3339_parts(raw: str) -> tuple[int, int]:
    if not isinstance(raw, str):
        raise InvalidTokenError("invalid timestamp")
    match = _RFC3339_RE.fullmatch(raw)
    if not match:
        raise InvalidTokenError("invalid timestamp")
    year, month, day, hour, minute, second = (int(match.group(i)) for i in range(1, 7))
    frac = match.group(7) or ""
    nanos = int(frac.ljust(9, "0")) if frac else 0
    if match.group(8) == "Z":
        tz = timezone.utc
    else:
        sign = 1 if match.group(9) == "+" else -1
        tz = timezone(timedelta(hours=sign * int(match.group(10)), minutes=sign * int(match.group(11))))
    try:
        dt = datetime(year, month, day, hour, minute, second, tzinfo=tz)
    except ValueError as exc:
        raise InvalidTokenError("invalid timestamp") from exc
    delta = dt.astimezone(timezone.utc) - _EPOCH
    return delta.days * 86400 + delta.seconds, nanos


def _parse_rfc3339(raw: str) -> float:
    sec, nanos = _parse_rfc3339_parts(raw)
    return sec + nanos / 1_000_000_000.0


def _valid_external_url(raw: Any) -> bool:
    if not isinstance(raw, str) or not _is_valid_utf8(raw):
        return False
    if any(ch in raw for ch in ("\\", "\r", "\n", "\t")):
        return False
    try:
        parsed = urllib.parse.urlsplit(raw)
    except ValueError:
        return False
    if parsed.scheme != "https" or not parsed.netloc:
        return False
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        return False
    try:
        port = parsed.port
    except ValueError:
        return False
    if port is not None and port != 443:
        return False
    hostname = (parsed.hostname or "").lower()
    labels = hostname.split(".")
    if len(labels) < 2:
        return False
    tld = labels[-1]
    if not tld or not ("a" <= tld[0] <= "z") or tld in _RESERVED_TLDS:
        return False
    for label in labels:
        if not label or len(label) > 63 or label[0] == "-" or label[-1] == "-":
            return False
        for ch in label:
            if not ("a" <= ch <= "z" or "0" <= ch <= "9" or ch == "-"):
                return False
    return True


def _single_audience_matches(aud: Any, expected: str) -> bool:
    if isinstance(aud, str):
        return _valid_text(aud) and aud == expected
    if isinstance(aud, list) and len(aud) == 1 and isinstance(aud[0], str):
        return _valid_text(aud[0]) and aud[0] == expected
    return False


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

    def __init__(
        self,
        keys: dict[str, tuple[JWK, bytes]],
        now: Callable[[], float] | None = None,
        *,
        approval_max_ttl: int = DEFAULT_APPROVAL_PROOF_MAX_TTL,
        execution_max_ttl: int = DEFAULT_EXECUTION_PROOF_MAX_TTL,
    ) -> None:
        self._keys = dict(keys)
        self._now = now or time.time
        self._approval_max_ttl = approval_max_ttl if approval_max_ttl > 0 else DEFAULT_APPROVAL_PROOF_MAX_TTL
        self._execution_max_ttl = (
            execution_max_ttl
            if 0 < execution_max_ttl <= DEFAULT_EXECUTION_PROOF_MAX_TTL
            else DEFAULT_EXECUTION_PROOF_MAX_TTL
        )

    @classmethod
    def from_jwks(
        cls,
        jwks: dict[str, Any],
        now: Callable[[], float] | None = None,
        *,
        approval_max_ttl: int = DEFAULT_APPROVAL_PROOF_MAX_TTL,
        execution_max_ttl: int = DEFAULT_EXECUTION_PROOF_MAX_TTL,
    ) -> "JWKSVerifier":
        entries = jwks.get("keys")
        if not isinstance(entries, list):
            raise InvalidTokenError("JWKS missing keys array")
        parsed: dict[str, tuple[JWK, bytes]] = {}
        seen_pub: set[bytes] = set()
        for item in entries:
            if not isinstance(item, dict):
                raise InvalidTokenError("invalid JWK entry")
            if item.get("kty") != "OKP" or item.get("crv") != "Ed25519" or item.get("alg") != "EdDSA":
                continue
            use = item.get("use")
            if use is not None and use != "sig":
                raise InvalidTokenError("unsupported JWK use")
            kid = item.get("kid", "")
            x = item.get("x", "")
            purpose = item["yanshi_purpose"] if "yanshi_purpose" in item else item.get("purpose", "")
            domain = item["yanshi_domain"] if "yanshi_domain" in item else item.get("domain", "")
            if not _valid_text(kid, x, purpose, domain):
                raise InvalidTokenError("JWK missing required fields")
            if kid in parsed:
                raise InvalidTokenError("duplicate JWK kid")
            raw_pub = _b64url_decode(x)
            if len(raw_pub) != 32:
                raise InvalidTokenError("invalid Ed25519 public key length")
            if raw_pub in seen_pub:
                raise InvalidTokenError("duplicate JWK public key material")
            seen_pub.add(raw_pub)
            parsed[kid] = (JWK(kid=kid, x=x, purpose=purpose, domain=domain), raw_pub)
        return cls(parsed, now=now, approval_max_ttl=approval_max_ttl, execution_max_ttl=execution_max_ttl)

    def _lookup_key(self, kid: str) -> tuple[JWK, bytes] | None:
        return self._keys.get(kid)

    def _verify_jwt(
        self,
        token: str,
        expected_purpose: str,
        domain: str,
        max_ttl: int,
        *,
        allow_skew: bool,
    ) -> dict[str, Any]:
        if not isinstance(token, str) or not _valid_text(domain):
            raise InvalidTokenError("token or domain invalid")
        parts = token.split(".")
        if len(parts) != 3 or not all(parts):
            raise InvalidTokenError("malformed JWT")
        try:
            header = load_json(_b64url_decode(parts[0]))
            claims = load_json(_b64url_decode(parts[1]))
            sig = _b64url_decode(parts[2])
        except InvalidTokenError:
            raise
        except Exception as exc:
            raise InvalidTokenError("JWT decode failed") from exc
        if not isinstance(header, dict) or not isinstance(claims, dict):
            raise InvalidTokenError("JWT header/claims must be JSON objects")
        if not set(header.keys()) <= {"alg", "typ", "kid"}:
            raise InvalidTokenError("unexpected JWT header field")
        typ = header.get("typ", "")
        if not isinstance(typ, str) or typ not in ("", "JWT"):
            raise InvalidTokenError("unexpected JWT typ")
        if header.get("alg") != "EdDSA":
            raise InvalidTokenError("unexpected JWT alg")
        kid = header.get("kid")
        if not _valid_text(kid):
            raise InvalidTokenError("unknown JWT kid")
        entry = self._lookup_key(kid)
        if entry is None:
            raise InvalidTokenError("unknown JWT kid")
        if len(sig) != 64:
            raise InvalidTokenError("invalid Ed25519 signature length")
        jwk, raw_pub = entry
        if jwk.purpose != expected_purpose or jwk.domain != domain:
            raise InvalidTokenError("JWT key purpose or domain mismatch")
        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
        if not verify_ed25519(raw_pub, signing_input, sig):
            raise InvalidTokenError("JWT signature verification failed")
        jti = claims.get("jti")
        iat = claims.get("iat")
        exp = claims.get("exp")
        nbf = claims.get("nbf")
        if not _valid_text(jti) or not _is_strict_int(iat) or not _is_strict_int(exp):
            raise InvalidTokenError("JWT missing valid jti, iat, or exp")
        if exp <= iat or exp - iat > max_ttl:
            raise InvalidTokenError("JWT lifetime out of bounds")
        now = self._now()
        if nbf is not None:
            if not _is_strict_int(nbf) or now < nbf:
                raise InvalidTokenError("JWT not yet valid")
        if claims.get("purpose") != expected_purpose or claims.get("domain") != domain:
            raise InvalidTokenError("JWT claim purpose or domain mismatch")
        if allow_skew:
            if now + CLOCK_SKEW_SECONDS < iat:
                raise InvalidTokenError("JWT issued in the future")
        elif now < iat:
            raise InvalidTokenError("JWT issued in the future")
        if now >= exp:
            if expected_purpose == "approval_proof":
                raise ApprovalExpiredError("approval proof expired")
            raise DispatchDeadlineError("execution proof expired")
        return claims

    def verify_approval_proof(self, token: str, domain: str, binding: dict[str, Any]) -> TokenLifetime:
        """Verify an approval proof JWT against expected binding fields."""
        claims = self._verify_jwt(
            token,
            "approval_proof",
            domain,
            self._approval_max_ttl,
            allow_skew=True,
        )
        if not _single_audience_matches(claims.get("aud"), binding["audience"]):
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
        rev_epoch = claims.get("revocation_epoch")
        if not _is_strict_int(rev_epoch) or rev_epoch != binding["revocation_epoch"]:
            raise InvalidBindingError("approval revocation_epoch mismatch")
        return TokenLifetime(jti=claims["jti"], expires_at=float(claims["exp"]))

    def verify_execution_proof(self, token: str, domain: str, binding: dict[str, Any]) -> TokenLifetime:
        """Verify an execution proof JWT against expected binding fields."""
        claims = self._verify_jwt(
            token,
            "execution_proof",
            domain,
            self._execution_max_ttl,
            allow_skew=False,
        )
        if not _single_audience_matches(claims.get("aud"), binding["audience"]):
            raise InvalidBindingError("execution audience mismatch")
        protocol_version = claims.get("protocol_version")
        if not _is_strict_int(protocol_version) or protocol_version != 1:
            raise InvalidTokenError("execution proof protocol_version must be 1")
        if "protocol_version" in binding and binding["protocol_version"] != 1:
            raise InvalidTokenError("unsupported binding protocol_version")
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
        ):
            if claims.get(key) != binding[key]:
                raise InvalidBindingError(f"execution {key} mismatch")
        for key in ("dispatch_epoch", "delivery_no", "session_seq", "revocation_epoch"):
            val = claims.get(key)
            if not _is_strict_int(val) or val != binding[key]:
                raise InvalidBindingError(f"execution {key} mismatch")
        approval_required = bool(binding.get("approval_required"))
        claim_app_req = claims.get("approval_required")
        if type(claim_app_req) is not bool or claim_app_req != approval_required:
            raise InvalidBindingError("execution approval_required mismatch")
        expected_app_jti = binding.get("approval_jti", "")
        claim_app_jti = claims.get("approval_jti")
        if approval_required:
            if not _valid_text(expected_app_jti) or claim_app_jti != expected_app_jti:
                raise InvalidBindingError("execution approval_jti mismatch")
        elif claim_app_jti != "":
            raise InvalidBindingError("execution approval_jti must be empty when exempt")
        if "deadline_seconds" in binding and "deadline_nanos" in binding:
            dl_sec = claims.get("deadline_seconds")
            dl_nanos = claims.get("deadline_nanos")
            if (
                not _is_strict_int(dl_sec)
                or not _is_strict_int(dl_nanos)
                or dl_sec != binding["deadline_seconds"]
                or dl_nanos != binding["deadline_nanos"]
            ):
                raise InvalidBindingError("execution deadline mismatch")
            if claims["exp"] > binding["deadline_seconds"]:
                raise InvalidTokenError("execution proof exceeds deadline")
        return TokenLifetime(jti=claims["jti"], expires_at=float(claims["exp"]))


def compute_data_labels_sha256(labels: list[str] | None) -> str:
    """Compute canonical SHA-256 digest of strictly increasing, unique data labels."""
    if labels is None:
        normalized: list[str] = []
    elif isinstance(labels, list):
        normalized = labels
    else:
        raise InvalidTokenError("data_labels must be a list of strings")
    prev = ""
    for i, label in enumerate(normalized):
        if not isinstance(label, str) or not label or not _is_valid_utf8(label) or (i > 0 and prev >= label):
            raise InvalidTokenError("data_labels must be non-empty unique strings in strictly increasing order")
        prev = label
    return _sha256_hex(canonicalize_json(json.dumps(normalized, ensure_ascii=False)))


def _hash_safety_projection(recipient: str, payload_sha: str, projection: Any) -> str:
    if not isinstance(projection, dict):
        raise InvalidBindingError("missing safetyProjection")
    proj_recipient = projection.get("recipient")
    proj_payload_sha = (
        projection.get("payloadSha256")
        if "payloadSha256" in projection
        else projection.get("payload_sha256")
    )
    if (
        not _valid_text(recipient)
        or proj_recipient != recipient
        or not _valid_digest(payload_sha)
        or proj_payload_sha != payload_sha
    ):
        raise InvalidBindingError("safetyProjection recipient or payload_sha256 mismatch")

    texts = projection.get("texts")
    if texts is None:
        texts = []
    if not isinstance(texts, list) or not all(isinstance(t, str) and _is_valid_utf8(t) for t in texts):
        raise InvalidBindingError("invalid safetyProjection texts")

    artifact_refs = (
        projection.get("artifactRefs")
        if "artifactRefs" in projection
        else projection.get("artifact_refs")
    )
    if artifact_refs is None:
        artifact_refs = []
    if not isinstance(artifact_refs, list) or not all(
        isinstance(a, str) and _is_valid_utf8(a) for a in artifact_refs
    ):
        raise InvalidBindingError("invalid safetyProjection artifact_refs")

    external_urls = (
        projection.get("externalUrls")
        if "externalUrls" in projection
        else projection.get("external_urls")
    )
    if external_urls is None:
        external_urls = []
    if not isinstance(external_urls, list) or not all(_valid_external_url(u) for u in external_urls):
        raise InvalidBindingError("invalid safetyProjection external_urls")

    projected: dict[str, Any] = {}
    if texts:
        projected["texts"] = list(texts)
    if artifact_refs:
        projected["artifact_refs"] = list(artifact_refs)
    if external_urls:
        projected["external_urls"] = list(external_urls)
    projected["recipient"] = proj_recipient
    projected["payload_sha256"] = proj_payload_sha
    return _sha256_hex(canonicalize_json(json.dumps(projected, ensure_ascii=False)))


def compute_digest_binding(
    command: dict[str, Any],
    requires_prepare: bool,
    *,
    session_id: str | None = None,
    effect_id: str | None = None,
    capability_id: str | None = None,
    recipient: str | None = None,
) -> tuple[str, str]:
    """Compute ``(params_sha256, projection_sha256)`` matching ``sdk/go/adapter.ComputeDigestBinding``."""
    if not isinstance(command, dict):
        raise InvalidBindingError("missing command payload")
    sid = session_id if session_id is not None else command.get("sessionId")
    rcpt = recipient if recipient is not None else command.get("recipient")
    if not _valid_text(sid, effect_id, capability_id, rcpt):
        raise InvalidBindingError("session_id, effect_id, capability_id, and recipient are required")
    assert isinstance(sid, str) and isinstance(effect_id, str)
    assert isinstance(capability_id, str) and isinstance(rcpt, str)

    if requires_prepare:
        prepared = command.get("prepared")
        if not isinstance(prepared, dict) or command.get("json") is not None:
            raise InvalidBindingError("missing prepared command payload or unexpected json payload")
        if prepared.get("rejectionCode", "") != "":
            raise InvalidBindingError("prepared command carries rejectionCode")
        resource_version = prepared.get("resourceVersion", "")
        if not isinstance(resource_version, str) or not resource_version or not _is_valid_utf8(resource_version):
            raise InvalidBindingError("prepared command missing resourceVersion")
        immutable_bytes = _b64_decode_strict(prepared.get("immutableCommand", ""))
        manifest_bytes = _b64_decode_strict(prepared.get("displayManifestJcs", ""))
        try:
            manifest_text = manifest_bytes.decode("utf-8")
            canonical_manifest = canonicalize_json(manifest_text)
        except Exception as exc:
            raise InvalidBindingError("displayManifestJcs is not valid JCS") from exc
        if canonical_manifest != manifest_bytes:
            raise InvalidBindingError("displayManifestJcs is not canonically encoded")
        payload_sha = _sha256_hex(immutable_bytes)
        manifest_sha = _sha256_hex(manifest_bytes)
        params_sha = _sha256_hex(
            f"yanshi.prepare.v1\x00{payload_sha}{manifest_sha}{resource_version}".encode("utf-8")
        )
        projection = prepared.get("safetyProjection")
    else:
        if command.get("prepared") is not None:
            raise InvalidBindingError("unexpected prepared payload when requires_prepare is false")
        json_cmd = command.get("json")
        if not isinstance(json_cmd, dict):
            raise InvalidBindingError("missing json command payload")
        params_raw = _b64_decode_strict(json_cmd.get("paramsJson", ""))
        try:
            params_sha = _sha256_hex(canonicalize_json(params_raw.decode("utf-8")))
        except Exception as exc:
            raise InvalidBindingError("paramsJson is not valid JSON") from exc
        payload_sha = params_sha
        projection = json_cmd.get("safetyProjection")

    proj_inner = _hash_safety_projection(rcpt, payload_sha, projection)
    proj_sha = _sha256_hex(
        f"yanshi.approval-projection.v1\x00{proj_inner}{sid}\x00{capability_id}".encode("utf-8")
    )
    return params_sha, proj_sha


class HTTPJWKSVerifier(JWKSVerifier):
    """JWKS verifier that fetches keys from an HTTP(S) endpoint with TTL caching and unknown-kid refresh."""

    def __init__(
        self,
        jwks_url: str,
        *,
        now: Callable[[], float] | None = None,
        timeout: float = 5.0,
        refresh_interval: float = 300.0,
        min_refresh_interval: float = 10.0,
        fetcher: Callable[[str, float], dict[str, Any]] | None = None,
        approval_max_ttl: int = DEFAULT_APPROVAL_PROOF_MAX_TTL,
        execution_max_ttl: int = DEFAULT_EXECUTION_PROOF_MAX_TTL,
    ) -> None:
        if not jwks_url or not (jwks_url.startswith("https://") or jwks_url.startswith("http://")):
            raise ValueError("jwks_url must be an http(s) URL")
        if refresh_interval <= 0 or min_refresh_interval < 0:
            raise ValueError("refresh intervals must be valid")
        super().__init__(
            {},
            now=now,
            approval_max_ttl=approval_max_ttl,
            execution_max_ttl=execution_max_ttl,
        )
        self._url = jwks_url
        self._timeout = float(timeout)
        self._refresh_interval = float(refresh_interval)
        self._min_refresh_interval = float(min_refresh_interval)
        self._fetcher = fetcher or self._default_fetch
        self._lock = threading.Lock()
        self._last_refresh = float("-inf")

    @staticmethod
    def _default_fetch(url: str, timeout: float) -> dict[str, Any]:
        req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            doc = load_json(resp.read(1 << 20))
        if not isinstance(doc, dict):
            raise InvalidTokenError("JWKS response must be a JSON object")
        return doc

    def refresh(self, *, force: bool = False) -> None:
        """Fetch and atomically replace cached JWKS keys."""
        now = self._now()
        with self._lock:
            if not force and (now - self._last_refresh) < self._min_refresh_interval:
                return
            try:
                doc = self._fetcher(self._url, self._timeout)
                parsed = JWKSVerifier.from_jwks(
                    doc,
                    now=self._now,
                    approval_max_ttl=self._approval_max_ttl,
                    execution_max_ttl=self._execution_max_ttl,
                )
            except InvalidTokenError:
                raise
            except Exception as exc:
                raise InvalidTokenError("JWKS refresh failed") from exc
            self._keys = dict(parsed._keys)
            self._last_refresh = now

    def _lookup_key(self, kid: str) -> tuple[JWK, bytes] | None:
        now = self._now()
        if now - self._last_refresh >= self._refresh_interval:
            self.refresh(force=True)
        entry = self._keys.get(kid)
        if entry is not None:
            return entry
        if now - self._last_refresh >= self._min_refresh_interval:
            self.refresh(force=False)
            return self._keys.get(kid)
        return None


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


class HTTPExecutionChecker:
    """HTTP client calling Yanshi's POST /v2/internal/effects/check-execution endpoint."""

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
