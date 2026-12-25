from __future__ import annotations

import base64
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from yanshi import (
    ControlledExpectation,
    InvalidBindingError,
    JWKSVerifier,
    MemoryCheckpointStore,
    OutboxClient,
    OutboxConsumer,
    OutboxEpochError,
    OutboxExpiredError,
    ProofGuard,
    canonicalize_json,
    compute_data_labels_sha256,
    compute_digest_binding,
)
from yanshi.ed25519 import _BASE, _L, _encode_point, _point_mul


def _b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _ed25519_keypair(seed: bytes) -> tuple[bytes, bytes]:
    digest = hashlib.sha512(seed).digest()
    a = int.from_bytes(digest[:32], "little")
    a &= (1 << 254) - 8
    a |= 1 << 254
    pub = _encode_point(_point_mul(a, _BASE))
    return digest, pub


def _ed25519_sign(digest: bytes, pub: bytes, msg: bytes) -> bytes:
    a = int.from_bytes(digest[:32], "little")
    a &= (1 << 254) - 8
    a |= 1 << 254
    r = int.from_bytes(hashlib.sha512(digest[32:] + msg).digest(), "little") % _L
    r_bytes = _encode_point(_point_mul(r, _BASE))
    h = int.from_bytes(hashlib.sha512(r_bytes + pub + msg).digest(), "little") % _L
    s = (r + h * a) % _L
    return r_bytes + int.to_bytes(s, 32, "little")


def _make_jwt(header: dict[str, Any], claims: dict[str, Any], digest: bytes, pub: bytes) -> str:
    p0 = _b64u(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p1 = _b64u(json.dumps(claims, separators=(",", ":")).encode("utf-8"))
    sig = _ed25519_sign(digest, pub, f"{p0}.{p1}".encode("ascii"))
    return f"{p0}.{p1}.{_b64u(sig)}"


class _FakeChecker:
    def check_execution(self, request: dict[str, Any]) -> dict[str, Any]:
        return {
            "requestId": request["requestId"],
            "authorized": True,
            "revocationEpoch": 7,
            "validUntil": "2026-01-01T00:00:10Z",
        }


def test_proof_guard_verifies_ed25519_and_rejects_tampering() -> None:
    app_d, app_pub = _ed25519_keypair(b"a" * 32)
    exec_d, exec_pub = _ed25519_keypair(b"b" * 32)
    jwks = {
        "keys": [
            {"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "app-1", "x": _b64u(app_pub), "purpose": "approval_proof", "domain": "bl"},
            {"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "exec-1", "x": _b64u(exec_pub), "purpose": "execution_proof", "domain": "bl"},
        ]
    }
    now = 1767225600.0  # 2026-01-01T00:00:00Z
    params_raw = b'{"amount":10}'
    params_sha = hashlib.sha256(canonicalize_json(params_raw)).hexdigest()
    proj = {"recipient": "svc", "payloadSha256": params_sha, "texts": ["pay"]}
    proj_sha = hashlib.sha256(canonicalize_json(json.dumps(proj))).hexdigest()
    labels_sha = compute_data_labels_sha256(["b", "a", "a"])

    app_tok = _make_jwt(
        {"alg": "EdDSA", "typ": "yanshi-approval+jwt", "kid": "app-1"},
        {
            "jti": "ajti", "aud": "billing", "purpose": "approval_proof", "domain": "bl",
            "effect_id": "eff1", "capability_version": "1", "resource": "inv",
            "params_sha256": params_sha, "projection_sha256": proj_sha,
            "approver": "u1", "revocation_epoch": 7, "exp": int(now) + 30,
        },
        app_d, app_pub,
    )
    exec_tok = _make_jwt(
        {"alg": "EdDSA", "typ": "yanshi-execution+jwt", "kid": "exec-1"},
        {
            "jti": "ejti", "aud": "billing", "purpose": "execution_proof", "domain": "bl",
            "business_line": "bl", "end_user": "u1", "session_id": "s1", "exec_id": "x1",
            "effect_id": "eff1", "adapter_id": "billing", "receiver_id": "billing:main",
            "recipient": "svc", "resource": "inv", "operation": "charge",
            "capability_id": "charge", "capability_version": "1", "canonicalizer_version": "jcs",
            "params_sha256": params_sha, "projection_sha256": proj_sha,
            "policy_version": "p1", "data_labels_sha256": labels_sha,
            "dispatch_epoch": 1, "delivery_no": 1, "session_seq": 3,
            "revocation_epoch": 7, "approval_jti": "ajti", "exp": int(now) + 20,
        },
        exec_d, exec_pub,
    )
    dispatch = {
        "protocolVersion": 1,
        "request": {
            "effectId": "eff1", "deliveryNo": 1, "dispatchEpoch": 1,
            "capabilityId": "charge", "capabilityVersion": "1",
            "paramsSha256": params_sha, "deadline": "2026-01-01T00:01:00Z",
        },
        "command": {
            "sessionId": "s1", "execId": "x1", "businessLine": "bl", "endUser": "u1",
            "adapterId": "billing", "receiverId": "billing:main", "recipient": "svc",
            "resource": "inv", "operation": "charge", "canonicalizerVersion": "jcs",
            "json": {"paramsJson": base64.b64encode(params_raw).decode("ascii"), "safetyProjection": proj},
            "projectionSha256": proj_sha, "sessionSeq": 3, "dataLabels": ["b", "a"], "policyVersion": "p1",
        },
        "authorization": {
            "executionProof": exec_tok, "revocationEpoch": 7,
            "approved": {"approvalProof": app_tok, "approver": "u1"},
        },
    }
    verifier = JWKSVerifier.from_jwks(jwks, now=lambda: now)
    guard = ProofGuard(verifier, _FakeChecker(), now=lambda: now)
    exp = ControlledExpectation(
        domain="bl", audience="billing", adapter_id="billing", receiver_id="billing:main",
        spec={"capabilityId": "charge", "capabilityVersion": "1", "canonicalizerVersion": "jcs"},
        require_approval=True,
    )
    dec = guard.authorize_controlled(dispatch, exp)
    assert dec.execution_jti == "ejti"
    assert dec.approval_jti == "ajti"
    assert dec.valid_until == now + 2.0

    # Tamper params_json and verify fail-closed binding rejection.
    bad = json.loads(json.dumps(dispatch))
    bad["command"]["json"]["paramsJson"] = base64.b64encode(b'{"amount":999}').decode("ascii")
    assert compute_digest_binding(bad["command"], False)[0] != params_sha
    with pytest.raises(InvalidBindingError):
        guard.authorize_controlled(bad, exp)


def test_outbox_client_and_consumer() -> None:
    mode = {"status": 200, "reason": ""}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if mode["status"] != 200:
                self.send_response(mode["status"])
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"reason": mode["reason"]}).encode("utf-8"))
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if self.path.startswith("/v2/outbox/partitions?"):
                body = {"partitions": [{"handle": "p0"}]}
            elif "/events?" in self.path:
                body = {"events": [{"envelopeId": "env1", "sessionId": "s1", "kind": "output_delivered", "businessLine": "bl"}], "nextToken": "tok2"}
            else:
                body = {"events": []}
            self.wfile.write(json.dumps(body).encode("utf-8"))

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_port}"
        client = OutboxClient(base, "bl", kinds=["output_delivered"], bearer=lambda: "svc-tok")
        ckpt = MemoryCheckpointStore()
        seen: list[tuple[str, list[dict[str, Any]]]] = []
        count = OutboxConsumer(client, ckpt).poll_once(lambda h, evs: seen.append((h, evs)))
        assert count == 1
        assert ckpt.load("p0") == "tok2"
        assert seen[0][1][0]["envelopeId"] == "env1"

        mode["status"], mode["reason"] = 410, "outbox_epoch_changed"
        with pytest.raises(OutboxEpochError):
            client.read("p0", token="tok2")
        mode["status"], mode["reason"] = 410, "outbox_cursor_expired"
        with pytest.raises(OutboxExpiredError):
            client.read("p0", token="tok2")
    finally:
        server.shutdown()
        server.server_close()
