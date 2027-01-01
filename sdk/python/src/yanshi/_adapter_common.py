"""Shared constants, errors, validation helpers, and digest binding for Yanshi v1 adapters."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from .jcs import canonicalize_json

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
