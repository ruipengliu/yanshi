from __future__ import annotations

import asyncio
import hashlib
import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from yanshi import (
    AdapterApp,
    ArtifactClient,
    ArtifactIntegrityError,
    ControlledExpectation,
    HTTPJWKSVerifier,
    MemoryReceiptDeduper,
    ProofGuard,
    ReplayConflictError,
)
from test_adapter_outbox import _b64u, _ed25519_keypair, _make_jwt


async def _call_asgi(
    app: AdapterApp,
    method: str,
    path: str,
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, bytes]:
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if sent:
            return {"type": "http.request", "body": b"", "more_body": False}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    status = 0
    chunks: list[bytes] = []

    async def send(event: dict[str, Any]) -> None:
        nonlocal status
        if event["type"] == "http.response.start":
            status = int(event["status"])
        elif event["type"] == "http.response.body":
            chunks.append(bytes(event.get("body", b"")))

    scope = {
        "type": "http",
        "method": method,
        "path": path,
        "headers": headers or [],
    }
    await app(scope, receive, send)
    return status, b"".join(chunks)


def test_http_jwks_verifier_refreshes_on_unknown_kid() -> None:
    now = [1000.0]
    d1, pub1 = _ed25519_keypair(b"1" * 32)
    d2, pub2 = _ed25519_keypair(b"2" * 32)
    fetches = [0]

    def fetcher(url: str, timeout: float) -> dict[str, Any]:
        fetches[0] += 1
        if fetches[0] == 1:
            keys = [{"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k1", "x": _b64u(pub1), "yanshi_purpose": "approval_proof", "yanshi_domain": "demo"}]
        else:
            keys = [
                {"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k1", "x": _b64u(pub1), "yanshi_purpose": "approval_proof", "yanshi_domain": "demo"},
                {"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k2", "x": _b64u(pub2), "yanshi_purpose": "approval_proof", "yanshi_domain": "demo"},
            ]
        return {"keys": keys}

    verifier = HTTPJWKSVerifier(
        "https://kernel.example/.well-known/yanshi-jwks.json",
        now=lambda: now[0],
        refresh_interval=300.0,
        min_refresh_interval=10.0,
        fetcher=fetcher,
    )
    binding = {
        "audience": "py-mail",
        "effect_id": "eff-1",
        "capability_version": "v1",
        "resource": "res",
        "params_sha256": "a" * 64,
        "projection_sha256": "b" * 64,
        "approver": "alice",
        "revocation_epoch": 1,
    }
    claims_base = {k: v for k, v in binding.items() if k != "audience"}
    claims_base["aud"] = "py-mail"
    tok1 = _make_jwt(
        {"alg": "EdDSA", "typ": "JWT", "kid": "k1"},
        {"jti": "j1", "iat": 1000, "exp": 1100, "purpose": "approval_proof", "domain": "demo", **claims_base},
        d1,
        pub1,
    )
    life1 = verifier.verify_approval_proof(tok1, "demo", binding)
    assert life1.jti == "j1"
    assert fetches[0] == 1

    # Advance past min_refresh_interval so unknown kid k2 triggers automatic JWKS refresh.
    now[0] = 1015.0
    tok2 = _make_jwt(
        {"alg": "EdDSA", "typ": "JWT", "kid": "k2"},
        {"jti": "j2", "iat": 1015, "exp": 1115, "purpose": "approval_proof", "domain": "demo", **claims_base},
        d2,
        pub2,
    )
    life2 = verifier.verify_approval_proof(tok2, "demo", binding)
    assert life2.jti == "j2"
    assert fetches[0] == 2


def test_memory_deduper_blocks_approval_jti_replay() -> None:
    deduper = MemoryReceiptDeduper(now=lambda: 1000.0)
    assert deduper.claim_approval("eff-1", "app-jti-1") is True
    with pytest.raises(ReplayConflictError, match="approval"):
        deduper.claim_approval("eff-2", "app-jti-1")
    # Execution JTI namespace is independent from approval JTI namespace.
    assert deduper.claim_execution("eff-1", "app-jti-1") is True


def test_adapter_app_endpoints_and_415_protojson_negotiation() -> None:
    class _StubGuard:
        def verify_controlled_dispatch(self, req: dict[str, Any], expected: ControlledExpectation) -> Any:
            return {"verified": True}

    app = AdapterApp(
        descriptors=[{"adapter_id": "py-mail", "receiver_id": "rcvr-1", "recipient": "r", "resource": "mail"}],
        guard=_StubGuard(),  # type: ignore[arg-type]
        expectation=lambda req: ControlledExpectation(domain="demo", adapter_id="py-mail", receiver_id="rcvr-1"),
        on_dispatch=lambda req, dec: {"evidence": {"receiverReceiptId": "rcpt-1", "outcomeKnowledge": "OUTCOME_KNOWLEDGE_SUCCEEDED"}},
        on_reconcile=lambda req: {"evidence": {"receiverReceiptId": "rcpt-1", "outcomeKnowledge": "OUTCOME_KNOWLEDGE_SUCCEEDED"}},
        token="secret-tok",
    )

    # Missing/wrong adapter token -> 401.
    status, _ = asyncio.run(_call_asgi(app, "POST", "/v2/adapter/descriptors", b"{}", [(b"content-type", b"application/json")]))
    assert status == 401

    auth_headers = [(b"x-yanshi-adapter-token", b"secret-tok")]
    # Protobuf request triggers 415 so Go httpadapter.Client switches to ProtoJSON.
    status, _ = asyncio.run(
        _call_asgi(app, "POST", "/v2/adapter/reconcile", b"\x0a\x01x", auth_headers + [(b"content-type", b"application/x-protobuf")])
    )
    assert status == 415

    # Valid ProtoJSON reconcile succeeds.
    body = json.dumps({"effectId": "eff-1", "capabilityId": "mail.send", "capabilityVersion": "v1", "dispatchEpoch": 1}).encode("utf-8")
    status, raw = asyncio.run(
        _call_asgi(app, "POST", "/v2/adapter/reconcile", body, auth_headers + [(b"content-type", b"application/json")])
    )
    assert status == 200
    assert json.loads(raw)["evidence"]["receiverReceiptId"] == "rcpt-1"

    # Descriptors endpoint works.
    status, raw = asyncio.run(
        _call_asgi(app, "POST", "/v2/adapter/descriptors", b"{}", auth_headers + [(b"content-type", b"application/json")])
    )
    assert status == 200
    assert json.loads(raw)[0]["adapter_id"] == "py-mail"


def test_artifact_client_upload_download_and_tamper_detection() -> None:
    store: dict[str, tuple[str, str, bytes]] = {}
    tamper = [False]

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            name = qs.get("name", ["unnamed"])[0]
            length = int(self.headers.get("Content-Length", "0"))
            data = self.rfile.read(length)
            mime_type = self.headers.get("Content-Type", "application/octet-stream")
            art_id = "art_1"
            store[art_id] = (name, mime_type, data)
            resp = json.dumps({
                "id": art_id,
                "session_id": "ses-1",
                "name": name,
                "mime_type": mime_type,
                "size": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }).encode("utf-8")
            self.send_response(201)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(resp)

        def do_GET(self) -> None:
            if self.path == "/v2/artifacts/art_1":
                name, mime_type, data = store["art_1"]
                sha = hashlib.sha256(data).hexdigest()
                body = b"corrupted" if tamper[0] else data
                self.send_response(200)
                self.send_header("Content-Type", mime_type)
                self.send_header("X-Yanshi-Artifact-SHA256", sha)
                self.send_header("X-Yanshi-Artifact-Name", urllib.parse.quote(name))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        client = ArtifactClient(f"http://127.0.0.1:{srv.server_port}", token="user-jwt")
        meta = client.upload("ses-1", "report.txt", b"hello-yanshi", mime_type="text/plain")
        assert meta.id == "art_1"
        assert meta.sha256 == hashlib.sha256(b"hello-yanshi").hexdigest()

        dl = client.download("art_1", expected_sha256=meta.sha256)
        assert dl.data == b"hello-yanshi"
        assert dl.name == "report.txt"

        # Tampered bytes must fail closed with ArtifactIntegrityError.
        tamper[0] = True
        with pytest.raises(ArtifactIntegrityError):
            client.download("art_1")
    finally:
        srv.shutdown()
        srv.server_close()
