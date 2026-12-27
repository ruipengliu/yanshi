from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from yanshi import (
    AsyncOutboxClient,
    AsyncOutboxConsumer,
    ControlledExpectation,
    InvalidBindingError,
    InvalidTokenError,
    JWKSVerifier,
    MemoryCheckpointStore,
    MemoryReceiptDeduper,
    OutboxClient,
    OutboxConsumer,
    OutboxEpochError,
    OutboxExpiredError,
    ProofGuard,
    ReplayConflictError,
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


def _compute_expected_proj_sha(
    proj: dict[str, Any],
    session_id: str,
    capability_id: str,
) -> str:
    projected: dict[str, Any] = {}
    if proj.get("texts"):
        projected["texts"] = list(proj["texts"])
    if proj.get("artifactRefs"):
        projected["artifact_refs"] = list(proj["artifactRefs"])
    if proj.get("externalUrls"):
        projected["external_urls"] = list(proj["externalUrls"])
    projected["recipient"] = proj["recipient"]
    projected["payload_sha256"] = proj["payloadSha256"]
    inner = hashlib.sha256(canonicalize_json(json.dumps(projected, ensure_ascii=False))).hexdigest()
    return hashlib.sha256(f"yanshi.approval-projection.v1\x00{inner}{session_id}\x00{capability_id}".encode("utf-8")).hexdigest()


def test_proof_guard_go_parity_and_replay_deduper() -> None:
    app_d, app_pub = _ed25519_keypair(b"a" * 32)
    exec_d, exec_pub = _ed25519_keypair(b"b" * 32)
    # Match Go kernel JWKS fields (yanshi_purpose / yanshi_domain).
    jwks = {
        "keys": [
            {
                "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig",
                "kid": "app-1", "x": _b64u(app_pub),
                "yanshi_purpose": "approval_proof", "yanshi_domain": "bl",
            },
            {
                "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig",
                "kid": "exec-1", "x": _b64u(exec_pub),
                "yanshi_purpose": "execution_proof", "yanshi_domain": "bl",
            },
        ]
    }
    now = 1767225600.0  # 2026-01-01T00:00:00Z
    dl_sec = int(now) + 60
    params_raw = b'{"amount":10}'
    params_sha = hashlib.sha256(canonicalize_json(params_raw.decode("utf-8"))).hexdigest()
    proj = {
        "recipient": "svc",
        "payloadSha256": params_sha,
        "texts": ["pay & <confirm>"],
        "artifactRefs": ["artifact://a1"],
        "externalUrls": ["https://Example.COM:443/ref"],
    }
    proj_sha = _compute_expected_proj_sha(proj, "s1", "charge")
    labels_sha = compute_data_labels_sha256(["a", "b"])

    # Unsorted / duplicate labels must be rejected.
    with pytest.raises(InvalidTokenError):
        compute_data_labels_sha256(["b", "a"])
    with pytest.raises(InvalidTokenError):
        compute_data_labels_sha256(["a", "a"])

    # Go kernel JWT headers use typ="JWT" (or empty/omitted).
    app_tok = _make_jwt(
        {"alg": "EdDSA", "typ": "JWT", "kid": "app-1"},
        {
            "jti": "ajti", "aud": "billing", "purpose": "approval_proof", "domain": "bl",
            "effect_id": "eff1", "capability_version": "1", "resource": "inv",
            "params_sha256": params_sha, "projection_sha256": proj_sha,
            "approver": "u1", "revocation_epoch": 7, "iat": int(now), "exp": int(now) + 30,
        },
        app_d, app_pub,
    )
    exec_tok = _make_jwt(
        {"alg": "EdDSA", "kid": "exec-1"},
        {
            "protocol_version": 1, "jti": "ejti", "aud": ["billing"], "purpose": "execution_proof", "domain": "bl",
            "business_line": "bl", "end_user": "u1", "session_id": "s1", "exec_id": "x1",
            "effect_id": "eff1", "adapter_id": "billing", "receiver_id": "billing:main",
            "recipient": "svc", "resource": "inv", "operation": "charge",
            "capability_id": "charge", "capability_version": "1", "canonicalizer_version": "jcs",
            "params_sha256": params_sha, "projection_sha256": proj_sha,
            "policy_version": "p1", "data_labels_sha256": labels_sha,
            "dispatch_epoch": 1, "delivery_no": 1, "session_seq": 3,
            "revocation_epoch": 7, "deadline_seconds": dl_sec, "deadline_nanos": 0,
            "approval_required": True, "approval_jti": "ajti",
            "iat": int(now), "exp": int(now) + 20,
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
            "projectionSha256": proj_sha, "sessionSeq": 3, "dataLabels": ["a", "b"], "policyVersion": "p1",
        },
        "authorization": {
            "executionProof": exec_tok, "revocationEpoch": 7,
            "approved": {"approvalProof": app_tok, "approver": "u1"},
        },
    }
    verifier = JWKSVerifier.from_jwks(jwks, now=lambda: now)
    deduper = MemoryReceiptDeduper(now=lambda: now, max_entries=2)
    guard = ProofGuard(verifier, _FakeChecker(), now=lambda: now, deduper=deduper)
    exp = ControlledExpectation(
        domain="bl", audience="billing", adapter_id="billing", receiver_id="billing:main",
        spec={"capabilityId": "charge", "capabilityVersion": "1", "canonicalizerVersion": "jcs"},
        require_approval=True,
    )
    dec = guard.authorize_controlled(dispatch, exp)
    assert dec.execution_jti == "ejti"
    assert dec.approval_jti == "ajti"
    assert dec.valid_until == now + 2.0

    # Replaying the same execution proof JTI fails closed.
    with pytest.raises(ReplayConflictError):
        guard.authorize_controlled(dispatch, exp)

    # Prepared path hashes raw immutableCommand bytes + displayManifestJcs + resourceVersion.
    raw_immutable = b'{"z": 2, "a": 1}'  # deliberately non-JCS
    manifest_jcs = canonicalize_json('{"b":2,"a":1}')
    payload_sha = hashlib.sha256(raw_immutable).hexdigest()
    manifest_sha = hashlib.sha256(manifest_jcs).hexdigest()
    prep_params_sha = hashlib.sha256(f"yanshi.prepare.v1\x00{payload_sha}{manifest_sha}rv1".encode("utf-8")).hexdigest()
    prep_proj = {"recipient": "svc", "payloadSha256": payload_sha}
    prep_cmd = {
        "sessionId": "s1",
        "recipient": "svc",
        "prepared": {
            "immutableCommand": base64.b64encode(raw_immutable).decode("ascii"),
            "displayManifestJcs": base64.b64encode(manifest_jcs).decode("ascii"),
            "resourceVersion": "rv1",
            "safetyProjection": prep_proj,
        },
    }
    got_params, got_proj = compute_digest_binding(
        prep_cmd, True, session_id="s1", effect_id="eff1", capability_id="charge", recipient="svc"
    )
    assert got_params == prep_params_sha
    assert got_proj == _compute_expected_proj_sha(prep_proj, "s1", "charge")

    # Non-canonical displayManifestJcs must be rejected.
    bad_prep = json.loads(json.dumps(prep_cmd))
    bad_prep["prepared"]["displayManifestJcs"] = base64.b64encode(b'{ "a": 1 }').decode("ascii")
    with pytest.raises(InvalidBindingError):
        compute_digest_binding(bad_prep, True, session_id="s1", effect_id="eff1", capability_id="charge", recipient="svc")

    # Reject non-empty prepared when requires_prepare=False.
    with pytest.raises(InvalidBindingError):
        compute_digest_binding(prep_cmd, False, session_id="s1", effect_id="eff1", capability_id="charge", recipient="svc")

    # Invalid external URLs must be rejected.
    for host in ("a.local", "a.INTERNAL", "a.localhost", "a.lan", "a..com", "-a.com", "a-.com", "a_b.com", "a.123"):
        bad_url_cmd = json.loads(json.dumps(dispatch["command"]))
        bad_url_cmd["json"]["safetyProjection"]["externalUrls"] = [f"https://{host}/ref"]
        with pytest.raises(InvalidBindingError):
            compute_digest_binding(
                bad_url_cmd, False, session_id="s1", effect_id="eff1", capability_id="charge", recipient="svc"
            )

    # Tamper params_json and verify fail-closed binding rejection.
    bad = json.loads(json.dumps(dispatch))
    bad["command"]["json"]["paramsJson"] = base64.b64encode(b'{"amount":999}').decode("ascii")
    with pytest.raises(InvalidBindingError):
        compute_digest_binding(
            bad["command"], False, session_id="s1", effect_id="eff1", capability_id="charge", recipient="svc"
        )
    with pytest.raises(InvalidBindingError):
        guard.authorize_controlled(bad, exp)

    # Reject excessive execution proof TTL (> 60s).
    bad_ttl_exec = _make_jwt(
        {"alg": "EdDSA", "typ": "JWT", "kid": "exec-1"},
        {
            "protocol_version": 1, "jti": "ejti-ttl", "aud": "billing", "purpose": "execution_proof", "domain": "bl",
            "business_line": "bl", "end_user": "u1", "session_id": "s1", "exec_id": "x1",
            "effect_id": "eff1", "adapter_id": "billing", "receiver_id": "billing:main",
            "recipient": "svc", "resource": "inv", "operation": "charge",
            "capability_id": "charge", "capability_version": "1", "canonicalizer_version": "jcs",
            "params_sha256": params_sha, "projection_sha256": proj_sha,
            "policy_version": "p1", "data_labels_sha256": labels_sha,
            "dispatch_epoch": 1, "delivery_no": 1, "session_seq": 3,
            "revocation_epoch": 7, "deadline_seconds": dl_sec + 120, "deadline_nanos": 0,
            "approval_required": False, "approval_jti": "",
            "iat": int(now), "exp": int(now) + 61,
        },
        exec_d, exec_pub,
    )
    with pytest.raises(InvalidTokenError):
        verifier.verify_execution_proof(
            bad_ttl_exec,
            "bl",
            {
                "protocol_version": 1, "audience": "billing", "business_line": "bl", "end_user": "u1",
                "session_id": "s1", "exec_id": "x1", "effect_id": "eff1",
                "adapter_id": "billing", "receiver_id": "billing:main", "recipient": "svc",
                "resource": "inv", "operation": "charge", "capability_id": "charge",
                "capability_version": "1", "canonicalizer_version": "jcs",
                "params_sha256": params_sha, "projection_sha256": proj_sha,
                "policy_version": "p1", "data_labels_sha256": labels_sha,
                "dispatch_epoch": 1, "delivery_no": 1, "session_seq": 3, "revocation_epoch": 7,
                "deadline_seconds": dl_sec + 120, "deadline_nanos": 0,
                "approval_required": False, "approval_jti": "",
            },
        )

    # Verify MemoryReceiptDeduper capacity bound & expiry eviction.
    assert deduper.claim_execution("eff2", "jti-2") is True
    with pytest.raises(ReplayConflictError):
        deduper.claim_execution("eff3", "jti-3")


def test_outbox_client_and_async_consumer() -> None:
    mode = {"status": 200, "reason": ""}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if mode["status"] != 200:
                self.send_response(mode["status"])
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"code": "gone", "reason": mode["reason"]}).encode("utf-8"))
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if self.path.startswith("/v2/outbox/partitions?"):
                body = {
                    "topologyVersion": "tv1",
                    "singlePartition": True,
                    "partitions": [{"handle": "p0", "status": "OUTBOX_PARTITION_STATUS_READY", "recoveryToken": "rt0"}],
                }
            elif "/events?" in self.path:
                body = {
                    "events": [
                        {
                            "envelopeId": "env1",
                            "sessionId": "s1",
                            "kind": "output_delivered",
                            "seq": "1",
                            "execId": "exec",
                            "proposalId": "proposal",
                            "effectId": "effect",
                            "businessLine": "bl",
                        }
                    ],
                    "nextToken": "tok2",
                }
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
        count = OutboxConsumer(client, ckpt, start_from_retained=True).poll_once(lambda h, evs: seen.append((h, evs)))
        assert count == 1
        assert ckpt.load("p0") == "tok2"
        assert seen[0][1][0]["envelopeId"] == "env1"

        async def run_async() -> None:
            aclient = AsyncOutboxClient(base, "bl", kinds=["output_delivered"], bearer=lambda: "svc-tok")
            ackpt = MemoryCheckpointStore()
            aseen: list[str] = []

            async def handle(h: str, evs: list[dict[str, Any]]) -> None:
                aseen.append(f"{h}:{evs[0]['envelopeId']}")

            got = await AsyncOutboxConsumer(aclient, ackpt, start_from_retained=True).poll_once(handle)
            assert got == 1
            assert aseen == ["p0:env1"]
            assert ackpt.load("p0") == "tok2"

        asyncio.run(run_async())

        mode["status"], mode["reason"] = 410, "outbox_epoch_changed"
        with pytest.raises(OutboxEpochError):
            client.read("p0", token="tok2")
        mode["status"], mode["reason"] = 410, "outbox_cursor_expired"
        with pytest.raises(OutboxExpiredError):
            client.read("p0", token="tok2")
    finally:
        server.shutdown()
        server.server_close()
