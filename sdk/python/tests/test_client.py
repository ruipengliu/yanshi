"""Tests for Python KernelClient control-plane and SSE parity."""

from __future__ import annotations

import asyncio
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import threading
import unittest

from yanshi import KernelClient, KernelStatusError, KernelTransportError


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        return

    def _send_json(self, status: int, doc: object) -> None:
        raw = json.dumps(doc).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _check_auth(self) -> bool:
        if self.headers.get("Authorization") != "Bearer tok":
            self._send_json(401, {"error": "unauthorized"})
            return False
        return True

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "http://127.0.0.1:9/secret")
            self.end_headers()
            return
        if not self._check_auth():
            return
        if self.path.startswith("/v2/targets"):
            self._send_json(200, {"targets": [{"business_line": "acme", "id": "bot", "version": "v1", "call_supported": False}]})
        elif self.path == "/v2/sessions/s1":
            self._send_json(200, {"session_id": "s1", "seq": 2, "business_line": "acme", "end_user": "u1", "executions": []})
        elif self.path.startswith("/v2/sessions/s1/events"):
            self._send_json(200, {"events": [{"seq": "1", "sessionId": "s1"}], "next_after": 1})
        elif self.path.startswith("/v2/sessions/s1/stream"):
            body = b'id: 1\nevent: event\ndata: {"seq":"1"}\n\n'
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path.startswith("/v2/sessions/s1/schedules"):
            self._send_json(200, {"schedules": [{"schedule_id": "sch1", "input": "ping"}]})
        elif self.path.startswith("/v2/sessions/s1/deletion"):
            self._send_json(200, {"reason": "erasure", "requested_at": "2026-12-28T00:00:00Z"})
        elif self.path.startswith("/v2/sessions"):
            self._send_json(200, {"sessions": [{"session_id": "s1"}], "next_cursor": "c2"})
        elif self.path.startswith("/v2/grants"):
            self._send_json(200, {"grants": [{"id": "g1"}]})
        elif self.path.startswith("/v2/quota"):
            self._send_json(200, {"periods": [{"scope": "end_user", "limit_micros": 100}]})
        elif self.path.startswith("/v2/usage"):
            self._send_json(200, {"rows": [{"key": "2026-12-28", "cost_micros": 5}]})
        elif self.path.startswith("/v2/deletions/del1"):
            self._send_json(200, {"request_id": "del1", "created_at": "2026-12-28T00:00:00Z", "sessions": 1, "completed": 1, "done": True})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            _ = self.rfile.read(length)
        if self.path == "/v2/sessions":
            self._send_json(201, {"session_id": "s1"})
        elif self.path == "/v2/sessions/s1/inputs":
            self._send_json(202, {"exec_id": "e1", "steered": False})
        elif self.path in (
            "/v2/sessions/s1/close",
            "/v2/sessions/s1/executions/e1/interrupt",
            "/v2/sessions/s1/approvals/eff1",
            "/v2/sessions/s1/effects/eff1/cancel",
        ):
            self.send_response(204)
            self.end_headers()
        elif self.path == "/v2/sessions/s1/interactions/i1/responses":
            self._send_json(200, {"interaction_id": "i1", "response_id": "r1", "response_sha256": "abc"})
        elif self.path == "/v2/sessions/s1/schedules":
            self._send_json(201, {"schedule_id": "sch1", "input": "ping"})
        elif self.path == "/v2/grants":
            self._send_json(201, {"id": "g1"})
        elif self.path == "/v2/revocations":
            self._send_json(200, {"kind": "acme.mem", "id": "m1", "min_valid_epoch": 2})
        else:
            self._send_json(404, {"error": "not found"})

    def do_PUT(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            _ = self.rfile.read(length)
        if self.path.startswith("/v2/end_users/u1/consents/memory"):
            self._send_json(200, {"kind": "memory", "granted_at": "2026-12-28T00:00:00Z"})
        elif self.path == "/v2/end_users/u1/tier":
            self._send_json(200, {"tier": "pro", "limit_micros": 1000})
        else:
            self._send_json(404, {"error": "not found"})

    def do_DELETE(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        if self.path == "/v2/sessions/s1?reason=erasure":
            self.send_response(202)
            self.end_headers()
        elif self.path in ("/v2/sessions/s1/schedules/sch1",) or self.path.startswith("/v2/grants/g1"):
            self.send_response(204)
            self.end_headers()
        elif self.path.startswith("/v2/end_users/u1/consents/memory"):
            self._send_json(200, {"kind": "memory", "granted_at": None})
        elif self.path.startswith("/v2/end_users/u1/tier"):
            self._send_json(200, {"tier": "", "limit_micros": 100})
        elif self.path.startswith("/v2/end_users/u1"):
            self._send_json(202, {"request_id": "del1"})
        else:
            self._send_json(404, {"error": "not found"})


class KernelClientTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = HTTPServer(("127.0.0.1", 0), _Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.server.server_address[:2]
        self.client = KernelClient(f"http://{host}:{port}", token="tok")

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)

    def test_full_control_plane_and_sse(self) -> None:
        c = self.client
        self.assertEqual(c.list_targets("acme")[0]["id"], "bot")
        self.assertEqual(c.create_session(target_id="bot", business_line="acme"), "s1")
        self.assertEqual(c.get_session("s1")["session_id"], "s1")
        self.assertEqual(c.list_sessions(business_line="acme")["next_cursor"], "c2")
        self.assertEqual(c.submit_text("s1", "hello"), "e1")
        c.interrupt_execution("s1", "e1")
        c.decide_approval("s1", "eff1", approve=True)
        self.assertEqual(c.respond_interaction("s1", "i1", version=1, response_id="r1", response={"ok": True})["response_id"], "r1")
        c.cancel_effect("s1", "eff1")
        self.assertEqual(c.list_events("s1", exclude_superseded=True)["next_after"], 1)
        self.assertEqual(c.create_schedule("s1", input_text="ping", at="+1m")["schedule_id"], "sch1")
        self.assertEqual(len(c.list_schedules("s1")), 1)
        c.cancel_schedule("s1", "sch1")
        self.assertEqual(c.create_grant(business_line="acme", end_user="u1", to_line="b2", scopes=["memory"])["id"], "g1")
        self.assertEqual(len(c.list_grants("acme", "u1")), 1)
        c.revoke_grant("g1", business_line="acme", end_user="u1")
        c.put_consent("acme", "u1", "memory")
        c.delete_consent("acme", "u1", "memory")
        self.assertEqual(c.put_tier("acme", "u1", "pro")["tier"], "pro")
        self.assertEqual(c.delete_tier("acme", "u1")["limit_micros"], 100)
        self.assertEqual(len(c.get_quota("acme", "u1")), 1)
        self.assertEqual(c.get_usage(business_line="acme")["rows"][0]["cost_micros"], 5)
        self.assertEqual(c.revoke_source(business_line="acme", end_user="u1", kind="acme.mem", source_id="m1", min_valid_epoch=2)["min_valid_epoch"], 2)
        c.close_session("s1", "done")
        c.delete_session("s1", erasure=True)
        self.assertEqual(c.get_session_deletion("s1", business_line="acme")["reason"], "erasure")
        self.assertEqual(c.delete_end_user("acme", "u1"), "del1")
        self.assertTrue(c.get_deletion("acme", "del1")["done"])

        async def run_sse() -> list[dict[str, object]]:
            out = []
            async for ev in c.astream_events("s1"):
                out.append(ev)
            return out

        events = asyncio.run(run_sse())
        self.assertEqual(events, [{"id": "1", "event": "event", "data": {"seq": "1"}}])

    def test_rejects_redirect_and_bad_status(self) -> None:
        with self.assertRaises(KernelTransportError):
            self.client._request_json("GET", "/redirect")
        bad = KernelClient(self.client.base_url, token="wrong")
        with self.assertRaises(KernelStatusError) as ctx:
            bad.list_targets()
        self.assertEqual(ctx.exception.status, 401)


if __name__ == "__main__":
    unittest.main()
