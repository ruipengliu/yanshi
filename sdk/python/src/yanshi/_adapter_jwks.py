"""JWKS and EdDSA proof JWT verification for Yanshi v1 controlled adapters."""

from __future__ import annotations

import hashlib
import json
import threading
import time
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable

from ._adapter_common import (
    CLOCK_SKEW_SECONDS,
    DEFAULT_APPROVAL_PROOF_MAX_TTL,
    DEFAULT_EXECUTION_PROOF_MAX_TTL,
    ApprovalExpiredError,
    DispatchDeadlineError,
    InvalidBindingError,
    InvalidTokenError,
    TokenLifetime,
    _b64url_decode,
    _is_strict_int,
    _single_audience_matches,
    _valid_text,
)
from .ed25519 import verify_ed25519
from .jcs import canonicalize_json
from .wire import load_json


class _JWKSNoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        raise InvalidTokenError("JWKS redirects are not allowed")


_JWKS_OPENER = urllib.request.build_opener(_JWKSNoRedirectHandler())


def _canonical_keyset_sha256(keys: dict[str, tuple["JWK", bytes]]) -> str:
    canonical = [
        {
            "kty": "OKP",
            "crv": "Ed25519",
            "alg": "EdDSA",
            "use": "sig",
            "kid": jwk.kid,
            "x": jwk.x,
            "yanshi_purpose": jwk.purpose,
            "yanshi_domain": jwk.domain,
        }
        for _, (jwk, _) in sorted(keys.items(), key=lambda kv: kv[0])
    ]
    return hashlib.sha256(canonicalize_json(json.dumps({"keys": canonical}, ensure_ascii=False))).hexdigest()


def compute_keyset_sha256(jwks: dict[str, Any]) -> str:
    """Validate a kernel JWKS document and compute its canonical JCS SHA-256 sorted by kid."""
    return JWKSVerifier.from_jwks(jwks).keyset_sha256()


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
        self._fingerprint = _canonical_keyset_sha256(self._keys) if self._keys else ""

    def keyset_sha256(self) -> str:
        """Return the canonical JCS SHA-256 fingerprint of this JWKS snapshot sorted by kid."""
        return self._fingerprint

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
        with _JWKS_OPENER.open(req, timeout=timeout) as resp:  # noqa: S310
            doc = load_json(resp.read(1 << 20))
        if not isinstance(doc, dict):
            raise InvalidTokenError("JWKS response must be a JSON object")
        return doc

    def keyset_sha256(self) -> str:
        with self._lock:
            return self._fingerprint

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
            self._fingerprint = parsed._fingerprint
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
