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
    ArtifactError,
    ArtifactIntegrityError,
    ControlledExpectation,
    HTTPJWKSVerifier,
    MemoryReceiptDeduper,
    ProofGuard,
    ReplayConflictError,
)
from test_adapter_outbox import _b64u, _ed25519_keypair, _make_jwt


async def _call_asgi_full(
    app: AdapterApp,
    method: str,
    path: str,
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, dict[bytes, bytes], bytes]:
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if sent:
            return {"type": "http.request", "body": b"", "more_body": False}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    status = 0
    resp_headers: dict[bytes, bytes] = {}
    chunks: list[bytes] = []

    async def send(event: dict[str, Any]) -> None:
        nonlocal status
        if event["type"] == "http.response.start":
            status = int(event["status"])
            for k, v in event.get("headers", []):
                resp_headers[bytes(k).lower()] = bytes(v)
        elif event["type"] == "http.response.body":
            chunks.append(bytes(event.get("body", b"")))

    scope = {
        "type": "http",
        "method": method,
        "path": path,
        "headers": headers or [],
    }
    await app(scope, receive, send)
    return status, resp_headers, b"".join(chunks)


async def _call_asgi(
    app: AdapterApp,
    method: str,
    path: str,
    body: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[int, bytes]:
    status, _, raw = await _call_asgi_full(app, method, path, body, headers)
    return status, raw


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
    import base64
    from yanshi import (
        JWKSVerifier,
        canonicalize_json,
        compute_data_labels_sha256,
        compute_digest_binding,
    )

    now = 1767225600.0  # 2026-01-01T00:00:00Z
    now_sec = int(now)
    dl_sec = now_sec + 60
    exec_d, exec_pub = _ed25519_keypair(b"e" * 32)
    jwks = {
        "keys": [
            {
                "kty": "OKP",
                "crv": "Ed25519",
                "alg": "EdDSA",
                "use": "sig",
                "kid": "exec-1",
                "x": _b64u(exec_pub),
                "yanshi_purpose": "execution_proof",
                "yanshi_domain": "demo",
            }
        ]
    }
    params_raw = b'{"to":"a@example.com"}'
    params_sha = hashlib.sha256(canonicalize_json(params_raw)).hexdigest()
    proj = {"recipient": "a@example.com", "payloadSha256": params_sha}
    cmd = {
        "sessionId": "s1",
        "execId": "x1",
        "businessLine": "demo",
        "endUser": "u1",
        "adapterId": "py-mail",
        "receiverId": "rcvr-1",
        "recipient": "a@example.com",
        "resource": "mail",
        "operation": "send",
        "canonicalizerVersion": "jcs",
        "json": {"paramsJson": base64.b64encode(params_raw).decode("ascii"), "safetyProjection": proj},
        "sessionSeq": 1,
        "dataLabels": [],
        "policyVersion": "p1",
    }
    got_params, proj_sha = compute_digest_binding(
        cmd, False, session_id="s1", effect_id="eff-1", capability_id="mail.send", recipient="a@example.com"
    )
    assert got_params == params_sha
    cmd["projectionSha256"] = proj_sha
    labels_sha = compute_data_labels_sha256([])

    def make_dispatch(delivery_no: int) -> dict[str, Any]:
        exec_tok = _make_jwt(
            {"alg": "EdDSA", "typ": "JWT", "kid": "exec-1"},
            {
                "protocol_version": 1,
                "jti": f"ejti-{delivery_no}",
                "aud": "py-mail",
                "purpose": "execution_proof",
                "domain": "demo",
                "business_line": "demo",
                "end_user": "u1",
                "session_id": "s1",
                "exec_id": "x1",
                "effect_id": "eff-1",
                "adapter_id": "py-mail",
                "receiver_id": "rcvr-1",
                "recipient": "a@example.com",
                "resource": "mail",
                "operation": "send",
                "capability_id": "mail.send",
                "capability_version": "v1",
                "canonicalizer_version": "jcs",
                "params_sha256": params_sha,
                "projection_sha256": proj_sha,
                "policy_version": "p1",
                "data_labels_sha256": labels_sha,
                "dispatch_epoch": 1,
                "delivery_no": delivery_no,
                "session_seq": 1,
                "revocation_epoch": 1,
                "deadline_seconds": dl_sec,
                "deadline_nanos": 0,
                "approval_required": False,
                "approval_jti": "",
                "iat": now_sec,
                "exp": now_sec + 20,
            },
            exec_d,
            exec_pub,
        )
        return {
            "protocolVersion": 1,
            "request": {
                "effectId": "eff-1",
                "deliveryNo": delivery_no,
                "dispatchEpoch": 1,
                "capabilityId": "mail.send",
                "capabilityVersion": "v1",
                "paramsSha256": params_sha,
                "deadline": "2026-01-01T00:01:00Z",
            },
            "command": cmd,
            "authorization": {
                "executionProof": exec_tok,
                "revocationEpoch": 1,
                "exempt": {},
            },
        }

    class _Checker:
        def check_execution(self, req: dict[str, Any]) -> dict[str, Any]:
            return {
                "requestId": req["requestId"],
                "authorized": True,
                "revocationEpoch": 1,
                "validUntil": "2026-01-01T00:00:10Z",
            }

    guard = ProofGuard(
        JWKSVerifier.from_jwks(jwks, now=lambda: now),
        _Checker(),
        now=lambda: now,
        deduper=MemoryReceiptDeduper(now=lambda: now),
    )
    replays: list[bool] = []
    app = AdapterApp(
        descriptors=[{"adapter_id": "py-mail", "receiver_id": "rcvr-1", "recipient": "r", "resource": "mail"}],
        guard=guard,
        expectation=lambda req: ControlledExpectation(
            domain="demo",
            audience="py-mail",
            adapter_id="py-mail",
            receiver_id="rcvr-1",
            spec={
                "capabilityId": "mail.send",
                "capabilityVersion": "v1",
                "canonicalizerVersion": "jcs",
                "idempotencyMode": "IDEMPOTENCY_MODE_KEYED_RETRY",
            },
        ),
        on_dispatch=lambda req, dec: (
            replays.append(dec.replay)
            or {"evidence": {"receiverReceiptId": "rcpt-1", "outcomeKnowledge": "OUTCOME_KNOWLEDGE_SUCCEEDED"}}
        ),
        on_reconcile=lambda req: {"evidence": {"receiverReceiptId": "rcpt-1", "outcomeKnowledge": "OUTCOME_KNOWLEDGE_SUCCEEDED"}},
        token="secret-tok",
    )

    # Readyz returns 200; unknown non-/v1/adapter/* paths return 404.
    status, _, raw = asyncio.run(_call_asgi_full(app, "GET", "/readyz"))
    assert status == 200
    assert json.loads(raw) == {"status": "ok"}

    for method, path in [("GET", "/unknown"), ("POST", "/readyz"), ("POST", "/v1/other")]:
        status, _, raw = asyncio.run(_call_asgi_full(app, method, path))
        assert status == 404
        assert json.loads(raw) == {"error": "not_found"}

    # Non-POST requests to /v1/adapter/* return 405 with Allow: POST header.
    for method, path in [
        ("GET", "/v1/adapter/descriptors"),
        ("PUT", "/v1/adapter/controlled-dispatch"),
    ]:
        status, resp_headers, raw = asyncio.run(_call_asgi_full(app, method, path))
        assert status == 405
        assert resp_headers.get(b"allow") == b"POST"
        assert json.loads(raw) == {"error": "method_not_allowed"}

    # Missing/wrong adapter token -> 401.
    status, _ = asyncio.run(_call_asgi(app, "POST", "/v1/adapter/descriptors", b"{}", [(b"content-type", b"application/json")]))
    assert status == 401

    auth_headers = [(b"x-yanshi-adapter-token", b"secret-tok")]
    # Protobuf request triggers 415 so Go httpadapter.Client switches to ProtoJSON.
    status, _ = asyncio.run(
        _call_asgi(app, "POST", "/v1/adapter/reconcile", b"\x0a\x01x", auth_headers + [(b"content-type", b"application/x-protobuf")])
    )
    assert status == 415

    # End-to-end real ProofGuard /v1/adapter/controlled-dispatch with KEYED_RETRY replay detection.
    d1 = json.dumps(make_dispatch(1)).encode("utf-8")
    d2 = json.dumps(make_dispatch(2)).encode("utf-8")
    status, raw = asyncio.run(_call_asgi(app, "POST", "/v1/adapter/controlled-dispatch", d1, auth_headers + [(b"content-type", b"application/json")]))
    assert status == 200
    assert json.loads(raw)["evidence"]["receiverReceiptId"] == "rcpt-1"
    status, _ = asyncio.run(_call_asgi(app, "POST", "/v1/adapter/controlled-dispatch", d1, auth_headers + [(b"content-type", b"application/json")]))
    assert status == 409
    status, _ = asyncio.run(_call_asgi(app, "POST", "/v1/adapter/controlled-dispatch", d2, auth_headers + [(b"content-type", b"application/json")]))
    assert status == 200
    assert replays == [False, True]

    # Valid ProtoJSON reconcile succeeds.
    body = json.dumps({"effectId": "eff-1", "capabilityId": "mail.send", "capabilityVersion": "v1", "dispatchEpoch": 1}).encode("utf-8")
    status, raw = asyncio.run(
        _call_asgi(app, "POST", "/v1/adapter/reconcile", body, auth_headers + [(b"content-type", b"application/json")])
    )
    assert status == 200
    assert json.loads(raw)["evidence"]["receiverReceiptId"] == "rcpt-1"

    # Descriptors endpoint works.
    status, raw = asyncio.run(
        _call_asgi(app, "POST", "/v1/adapter/descriptors", b"{}", auth_headers + [(b"content-type", b"application/json")])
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
                "uri": f"artifact://{art_id}",
                "sessionId": "ses-1",
                "name": name,
                "mimeType": mime_type,
                "size": str(len(data)),
                "sha256": hashlib.sha256(data).hexdigest(),
            }).encode("utf-8")
            self.send_response(201)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(resp)

        def do_GET(self) -> None:
            if self.path == "/v1/artifacts/art_1":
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
        thread.join(timeout=2.0)


def test_artifact_client_rejects_redirect() -> None:
    leaked = [False]

    class RedirectHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            if self.path == "/target":
                if self.headers.get("Authorization"):
                    leaked[0] = True
                self.send_response(200)
                self.end_headers()
                return
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/target")
            self.end_headers()

    srv = HTTPServer(("127.0.0.1", 0), RedirectHandler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        client = ArtifactClient(f"http://127.0.0.1:{srv.server_port}", token="secret-jwt")
        with pytest.raises(ArtifactError, match="redirects are not allowed"):
            client.stat("art_1")
        assert not leaked[0]
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=2.0)


def test_artifact_client_fail_closed_integrity_and_token_source() -> None:
    payload = b"hello-yanshi"
    good_sha = hashlib.sha256(payload).hexdigest()
    response_body: list[bytes] = [b"{}"]
    seen_auth: list[str] = []

    class BadMetaHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _reply(self, status: int) -> None:
            seen_auth.append(self.headers.get("Authorization", ""))
            raw = response_body[0]
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            self._reply(201)

        def do_GET(self) -> None:
            self._reply(200)

    srv = HTTPServer(("127.0.0.1", 0), BadMetaHandler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        good_meta = {
            "id": "art_1",
            "uri": "artifact://art_1",
            "sessionId": "ses-1",
            "name": "a.txt",
            "mimeType": "text/plain",
            "size": str(len(payload)),
            "sha256": good_sha,
        }

        # token_source supplies Authorization header; failing or blank token_source fails closed.
        response_body[0] = json.dumps(good_meta).encode("utf-8")
        c_tok = ArtifactClient(base, token_source=lambda: "dyn-tok")
        assert c_tok.stat("art_1").sha256 == good_sha
        assert seen_auth[-1] == "Bearer dyn-tok"

        with pytest.raises(ArtifactError, match="credentials"):
            ArtifactClient(base, token_source=lambda: "   ").stat("art_1")

        def _boom() -> str:
            raise RuntimeError("vault down")

        with pytest.raises(ArtifactError, match="credentials"):
            ArtifactClient(base, token_source=_boom).stat("art_1")

        # Static whitespace token and explicit whitespace/empty per-call token must fail closed without sending HTTP.
        before = len(seen_auth)
        with pytest.raises(ArtifactError, match="^artifact credentials unavailable$"):
            ArtifactClient(base, token="   ").stat("art_1")
        with pytest.raises(ArtifactError, match="^artifact credentials unavailable$"):
            ArtifactClient(base, token="\t\n").list_session("ses-1")
        with pytest.raises(ArtifactError, match="^artifact credentials unavailable$"):
            ArtifactClient(base, token="tok").stat("art_1", token="   ")
        with pytest.raises(ArtifactError, match="^artifact credentials unavailable$"):
            ArtifactClient(base, token="tok").stat("art_1", token="")
        with pytest.raises(ArtifactError, match="^artifact credentials unavailable$"):
            ArtifactClient(base, token="tok").upload("ses-1", "a.txt", payload, token="   ")
        assert len(seen_auth) == before

        client = ArtifactClient(base, token="tok")

        # Empty/malformed sha256, empty id, missing/wrong uri, wrong sessionId must fail closed with ArtifactIntegrityError.
        bad_metas = [
            {**good_meta, "sha256": ""},
            {**good_meta, "sha256": "z" * 64},
            {**good_meta, "sha256": "a" * 63},
            {**good_meta, "sha256": "0" * 64},
            {**good_meta, "id": ""},
            {**good_meta, "uri": ""},
            {**good_meta, "uri": "artifact://other"},
            {**good_meta, "sessionId": "ses-other"},
        ]
        for bad in bad_metas:
            response_body[0] = json.dumps(bad).encode("utf-8")
            with pytest.raises(ArtifactIntegrityError):
                client.upload("ses-1", "a.txt", payload)

        # stat & list_session also fail closed on empty/malformed sha256, wrong id, or wrong session.
        for bad in [
            {**good_meta, "sha256": ""},
            {**good_meta, "sha256": "not-hex"},
            {**good_meta, "uri": "artifact://wrong"},
            {**good_meta, "id": "art_other", "uri": "artifact://art_other"},
        ]:
            response_body[0] = json.dumps(bad).encode("utf-8")
            with pytest.raises(ArtifactIntegrityError):
                client.stat("art_1")

        for bad in [
            {**good_meta, "sha256": ""},
            {**good_meta, "sessionId": "ses-other"},
            {**good_meta, "uri": ""},
        ]:
            response_body[0] = json.dumps({"artifacts": [bad]}).encode("utf-8")
            with pytest.raises(ArtifactIntegrityError):
                client.list_session("ses-1")

        # Duplicate JSON keys are rejected by strict load_json.
        response_body[0] = (
            f'{{"id":"art_1","id":"art_1","uri":"artifact://art_1","sessionId":"ses-1",'
            f'"name":"a.txt","mimeType":"text/plain","size":"{len(payload)}","sha256":"{good_sha}"}}'
        ).encode("utf-8")
        with pytest.raises(ArtifactError):
            client.stat("art_1")
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=2.0)
