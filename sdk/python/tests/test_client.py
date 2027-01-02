"""Tests for Python KernelClient control-plane, Artifact integration, and Fail-Closed SSE."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
import json
import threading
import time
import unittest
import urllib.parse
from typing import Any

from yanshi import (
    ArtifactIntegrityError,
    KernelClient,
    KernelStatusError,
    KernelTransportError,
    is_status,
)


class _Handler(BaseHTTPRequestHandler):
    recorded_posts: list[tuple[str, dict[str, Any] | bytes]] = []
    recorded_gets: list[str] = []
    sse_payload: bytes = (
        b': ping\n\n'
        b'id: 1\n'
        b'event: event\n'
        b'data: {"id":"evt_1","sessionId":"s1","seq":"1","sessionCreated":{"businessLine":"acme","endUser":"u1"}}\n\n'
    )
    sse_stall_after_first: threading.Event | None = None
    artifact_upload_override: dict[str, Any] | None = None
    artifact_download_tamper: bool = False
    targets_override: Any = None
    nodes_override: dict[str, Any] | None = None
    create_session_override: Any = None
    get_session_override: Any = None
    sessions_override: Any = None
    session_deletion_override: Any = None
    respond_interaction_override: Any = None
    delete_end_user_override: Any = None
    deletion_override: Any = None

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
            self._send_json(401, {"error": "invalid token", "code": "unauthenticated"})
            return False
        return True

    def do_GET(self) -> None:  # noqa: N802
        self.__class__.recorded_gets.append(self.path)
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "http://127.0.0.1:9/secret")
            self.end_headers()
            return
        if not self._check_auth():
            return
        if self.path.startswith("/v1/targets"):
            if self.__class__.targets_override is not None:
                self._send_json(200, self.__class__.targets_override)
            else:
                self._send_json(200, {"targets": [{"businessLine": "acme", "id": "bot", "version": "v1"}]})
        elif self.path.startswith("/v1/nodes"):
            if self.__class__.nodes_override is not None:
                self._send_json(200, self.__class__.nodes_override)
            else:
                self._send_json(
                    200,
                    {
                        "nodes": [
                            {
                                "nodeId": "node-1",
                                "label": "laptop",
                                "kind": "python",
                                "hostApp": "cli",
                                "online": True,
                                "capabilities": ["shell", "fs"],
                            }
                        ]
                    },
                )
        elif self.path == "/v1/sessions/s1":
            if self.__class__.get_session_override is not None:
                self._send_json(200, self.__class__.get_session_override)
            else:
                self._send_json(
                    200,
                    {"sessionId": "s1", "seq": "2", "businessLine": "acme", "endUser": "u1", "executions": []},
                )
        elif self.path.startswith("/v1/sessions/s1/events"):
            self._send_json(
                200,
                {
                    "events": [{"seq": "1", "sessionId": "s1"}],
                    "nextAfter": "1",
                    "auditThrough": "5",
                    "supersededExecs": ["e0"],
                },
            )
        elif self.path.startswith("/v1/sessions/s1/stream"):
            body = self.__class__.sse_payload
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            if self.__class__.sse_stall_after_first is None:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
            stall = self.__class__.sse_stall_after_first
            if stall is not None:
                stall.wait(timeout=5.0)
        elif self.path.startswith("/v1/sessions/s1/deletion"):
            if self.__class__.session_deletion_override is not None:
                self._send_json(200, self.__class__.session_deletion_override)
            else:
                self._send_json(200, {"reason": "erasure", "requestedAt": "2026-12-28T00:00:00Z"})
        elif self.path.startswith("/v1/sessions/s1/artifacts"):
            data = b"artifact-bytes"
            sha = hashlib.sha256(data).hexdigest()
            self._send_json(
                200,
                {
                    "artifacts": [
                        {
                            "id": "art_1",
                            "uri": "artifact://art_1",
                            "sessionId": "s1",
                            "name": "doc.txt",
                            "mimeType": "text/plain",
                            "size": str(len(data)),
                            "sha256": sha,
                        }
                    ]
                },
            )
        elif self.path == "/v1/artifacts/art_1/meta":
            data = b"artifact-bytes"
            sha = hashlib.sha256(data).hexdigest()
            self._send_json(
                200,
                {
                    "id": "art_1",
                    "uri": "artifact://art_1",
                    "sessionId": "s1",
                    "name": "doc.txt",
                    "mimeType": "text/plain",
                    "size": str(len(data)),
                    "sha256": sha,
                },
            )
        elif self.path == "/v1/artifacts/art_missing/meta":
            self._send_json(404, {"error": "artifact not found", "code": "not_found"})
        elif self.path == "/v1/artifacts/art_1":
            data = b"artifact-bytes"
            sha = hashlib.sha256(data).hexdigest()
            wire = b"tampered-bytes" if self.__class__.artifact_download_tamper else data
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(wire)))
            self.send_header("X-Yanshi-Session", "s1")
            self.send_header("X-Yanshi-Artifact-SHA256", sha)
            self.send_header("X-Yanshi-Artifact-Name", urllib.parse.quote("doc.txt"))
            self.end_headers()
            self.wfile.write(wire)
        elif self.path.startswith("/v1/sessions"):
            if self.__class__.sessions_override is not None:
                self._send_json(200, self.__class__.sessions_override)
            else:
                self._send_json(200, {"sessions": [{"sessionId": "s1"}], "nextCursor": "c2"})
        elif self.path.startswith("/v1/deletions/del1"):
            if self.__class__.deletion_override is not None:
                self._send_json(200, self.__class__.deletion_override)
            else:
                self._send_json(
                    200,
                    {
                        "requestId": "del1",
                        "createdAt": "2026-12-28T00:00:00Z",
                        "sessions": 1,
                        "completed": 1,
                        "done": True,
                    },
                )
        else:
            self._send_json(404, {"error": "not found", "code": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b""
        if self.path.startswith("/v1/sessions/s1/artifacts"):
            self.__class__.recorded_posts.append((self.path, raw))
            parsed = urllib.parse.urlparse(self.path)
            name = urllib.parse.parse_qs(parsed.query).get("name", ["unnamed"])[0]
            meta = self.__class__.artifact_upload_override or {
                "id": "art_1",
                "uri": "artifact://art_1",
                "sessionId": "s1",
                "name": name,
                "mimeType": self.headers.get("Content-Type", "application/octet-stream"),
                "size": str(len(raw)),
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
            self._send_json(201, meta)
            return
        parsed_body: dict[str, Any] = json.loads(raw.decode("utf-8")) if raw else {}
        self.__class__.recorded_posts.append((self.path, parsed_body))
        if self.path == "/v1/sessions":
            if self.__class__.create_session_override is not None:
                self._send_json(201, self.__class__.create_session_override)
            else:
                self._send_json(201, {"sessionId": "s1"})
        elif self.path == "/v1/sessions/s1/inputs":
            self._send_json(202, {"execId": "e1", "steered": False})
        elif self.path in (
            "/v1/sessions/s1/close",
            "/v1/sessions/s1/executions/e1/interrupt",
            "/v1/sessions/s1/approvals/eff1",
            "/v1/sessions/s1/effects/eff1/cancel",
        ):
            self.send_response(204)
            self.end_headers()
        elif self.path == "/v1/sessions/s1/interactions/i1/responses":
            if self.__class__.respond_interaction_override is not None:
                self._send_json(200, self.__class__.respond_interaction_override)
            else:
                self._send_json(200, {"interactionId": "i1", "responseId": "r1", "responseSha256": "abc"})
        else:
            self._send_json(404, {"error": "not found", "code": "not_found"})

    def do_DELETE(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        if self.path == "/v1/sessions/s1":
            self.send_response(202)
            self.end_headers()
        elif self.path.startswith("/v1/end_users/u1"):
            if self.__class__.delete_end_user_override is not None:
                self._send_json(202, self.__class__.delete_end_user_override)
            else:
                self._send_json(202, {"requestId": "del1"})
        else:
            self._send_json(404, {"error": "not found", "code": "not_found"})


class KernelClientTest(unittest.TestCase):
    def setUp(self) -> None:
        _Handler.recorded_posts = []
        _Handler.recorded_gets = []
        _Handler.sse_payload = (
            b': ping\n\n'
            b'id: 1\n'
            b'event: event\n'
            b'data: {"id":"evt_1","sessionId":"s1","seq":"1","sessionCreated":{"businessLine":"acme","endUser":"u1"}}\n\n'
        )
        _Handler.sse_stall_after_first = None
        _Handler.artifact_upload_override = None
        _Handler.artifact_download_tamper = False
        _Handler.targets_override = None
        _Handler.nodes_override = None
        _Handler.create_session_override = None
        _Handler.get_session_override = None
        _Handler.sessions_override = None
        _Handler.session_deletion_override = None
        _Handler.respond_interaction_override = None
        _Handler.delete_end_user_override = None
        _Handler.deletion_override = None
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.server.server_address[:2]
        self.client = KernelClient(f"http://{host}:{port}", token="tok")

    def tearDown(self) -> None:
        if _Handler.sse_stall_after_first is not None:
            _Handler.sse_stall_after_first.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)

    def test_full_control_plane_and_sse(self) -> None:
        c = self.client
        self.assertEqual(c.stream_timeout, 120.0)
        self.assertEqual(c.list_targets("acme")[0]["id"], "bot")

        nodes = c.list_nodes(business_line="acme", end_user="u1")
        self.assertEqual(nodes[0]["nodeId"], "node-1")
        self.assertTrue(nodes[0]["online"])
        self.assertEqual(asyncio.run(c.alist_nodes(business_line="acme"))[0]["nodeId"], "node-1")
        self.assertIn("/v1/nodes?business_line=acme&end_user=u1", _Handler.recorded_gets)

        dt = datetime(2027, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        self.assertEqual(c.create_session(target_id="bot", business_line="acme", delete_at=dt), "s1")
        self.assertEqual(_Handler.recorded_posts[-1][1]["deleteAt"], "2027-01-02T03:04:05Z")
        self.assertEqual(
            asyncio.run(c.acreate_session(target_id="bot", delete_at="2027-02-03T00:00:00Z")),
            "s1",
        )
        self.assertEqual(_Handler.recorded_posts[-1][1]["deleteAt"], "2027-02-03T00:00:00Z")

        self.assertEqual(c.get_session("s1")["sessionId"], "s1")
        self.assertEqual(c.list_sessions(business_line="acme")["nextCursor"], "c2")
        self.assertEqual(c.submit_text("s1", "hello"), "e1")

        # Empty submit_input fails unless redo=True; redo / aredo succeed with empty text/content.
        with self.assertRaises(ValueError):
            c.submit_input("s1")
        redo_res = c.redo("s1", expected_exec_id="e0", input_id="in_redo_1")
        self.assertEqual(redo_res["execId"], "e1")
        self.assertEqual(
            _Handler.recorded_posts[-1][1],
            {"inputId": "in_redo_1", "redo": True, "expectedExecId": "e0"},
        )
        self.assertEqual(asyncio.run(c.aredo("s1", expected_exec_id="e1"))["execId"], "e1")

        c.interrupt_execution("s1", "e1")
        c.decide_approval("s1", "eff1", approve=True, by="alice")
        self.assertEqual(_Handler.recorded_posts[-1][1], {"approve": True, "by": "alice"})
        asyncio.run(c.adecide_approval("s1", "eff1", approve=False, by="bob"))
        self.assertEqual(_Handler.recorded_posts[-1][1], {"approve": False, "by": "bob"})

        self.assertEqual(
            c.respond_interaction("s1", "i1", version=1, response_id="r1", response={"ok": True})["responseId"],
            "r1",
        )
        c.cancel_effect("s1", "eff1")

        ev_page = c.list_events("s1", exclude_superseded=True, event_view="audit.v1", audit_through=5)
        self.assertEqual(ev_page["nextAfter"], 1)
        self.assertEqual(ev_page["auditThrough"], 5)
        self.assertEqual(ev_page["supersededExecs"], ["e0"])
        self.assertTrue(
            any("event_view=audit.v1" in p and "audit_through=5" in p for p in _Handler.recorded_gets)
        )

        c.close_session("s1", "done")
        c.delete_session("s1")
        self.assertEqual(c.get_session_deletion("s1", business_line="acme")["reason"], "erasure")
        self.assertEqual(c.delete_end_user("acme", "u1"), "del1")
        self.assertTrue(c.get_deletion("acme", "del1")["done"])

        async def run_sse() -> list[dict[str, Any]]:
            out = []
            async for ev in c.astream_events("s1"):
                out.append(ev)
            return out

        events = asyncio.run(run_sse())
        self.assertEqual(
            events,
            [
                {
                    "id": "1",
                    "event": "event",
                    "data": {
                        "id": "evt_1",
                        "sessionId": "s1",
                        "seq": 1,
                        "sessionCreated": {"businessLine": "acme", "endUser": "u1"},
                    },
                }
            ],
        )

    def test_list_nodes_rejects_unknown_field(self) -> None:
        _Handler.nodes_override = {"nodes": [{"nodeId": "n1", "bogus": 1}]}
        with self.assertRaises(KernelTransportError):
            self.client.list_nodes()

    def test_strict_response_decoding_fail_closed(self) -> None:
        c = self.client

        # list_targets: empty object defaults to []; rejects unknown top-level/element fields and bad types.
        _Handler.targets_override = {}
        self.assertEqual(c.list_targets(), [])
        for bad in [
            {"targets": [], "bogus": 1},
            {"targets": [{"id": "bot", "bogus": 1}]},
            {"targets": [{"id": 123}]},
            {"targets": ["not-a-dict"]},
            {"targets": "not-a-list"},
            {"targets": None},
            ["not-a-dict"],
        ]:
            _Handler.targets_override = bad
            with self.assertRaises(KernelTransportError, msg=f"list_targets should reject {bad!r}"):
                c.list_targets()

        # create_session: rejects unknown fields, bad types, blank/missing sessionId, non-dict.
        for bad in [
            {"sessionId": "s1", "bogus": 1},
            {"sessionId": 123},
            {"sessionId": "   "},
            {"sessionId": None},
            {},
            ["not-a-dict"],
        ]:
            _Handler.create_session_override = bad
            with self.assertRaises(KernelTransportError, msg=f"create_session should reject {bad!r}"):
                c.create_session(target_id="bot")

        # get_session: rejects unknown fields, bad types, blank/missing sessionId, non-dict.
        for bad in [
            {"sessionId": "s1", "bogus": 1},
            {"sessionId": "s1", "seq": "not-uint64"},
            {"sessionId": "s1", "executions": [{"execId": "e1", "bogus": 1}]},
            {"sessionId": 123},
            {"sessionId": "   "},
            {},
            ["not-a-dict"],
        ]:
            _Handler.get_session_override = bad
            with self.assertRaises(KernelTransportError, msg=f"get_session should reject {bad!r}"):
                c.get_session("s1")

        # list_sessions: empty object defaults sessions to [].
        _Handler.sessions_override = {}
        self.assertEqual(c.list_sessions(), {"sessions": []})
        # list_sessions: rejects unknown top-level/element fields and bad types.
        for bad in [
            {"sessions": [], "bogus": 1},
            {"sessions": [{"sessionId": "s1", "bogus": 1}]},
            {"sessions": [{"sessionId": 123}]},
            {"sessions": "not-a-list"},
            {"sessions": None},
            {"sessions": [], "nextCursor": 42},
            ["not-a-dict"],
        ]:
            _Handler.sessions_override = bad
            with self.assertRaises(KernelTransportError, msg=f"list_sessions should reject {bad!r}"):
                c.list_sessions()

        # get_session_deletion: rejects unknown fields, bad types/timestamps, missing requestedAt.
        for bad in [
            {"reason": "erasure", "requestedAt": "2026-12-28T00:00:00Z", "bogus": 1},
            {"reason": 123, "requestedAt": "2026-12-28T00:00:00Z"},
            {"reason": "erasure", "requestedAt": "not-a-timestamp"},
            {"reason": "erasure"},
            ["not-a-dict"],
        ]:
            _Handler.session_deletion_override = bad
            with self.assertRaises(KernelTransportError, msg=f"get_session_deletion should reject {bad!r}"):
                c.get_session_deletion("s1")

        # respond_interaction: rejects unknown fields, bad types, missing interactionId.
        for bad in [
            {"interactionId": "i1", "responseId": "r1", "bogus": 1},
            {"interactionId": "i1", "responseId": 123},
            {"responseId": "r1"},
            ["not-a-dict"],
        ]:
            _Handler.respond_interaction_override = bad
            with self.assertRaises(KernelTransportError, msg=f"respond_interaction should reject {bad!r}"):
                c.respond_interaction("s1", "i1", version=1, response_id="r1")

        # delete_end_user: rejects unknown fields, bad types, blank requestId.
        for bad in [
            {"requestId": "del1", "bogus": 1},
            {"requestId": 123},
            {"requestId": "   "},
            {},
            ["not-a-dict"],
        ]:
            _Handler.delete_end_user_override = bad
            with self.assertRaises(KernelTransportError, msg=f"delete_end_user should reject {bad!r}"):
                c.delete_end_user("acme", "u1")

        # get_deletion: rejects unknown fields, bad types/timestamps, broken invariants.
        valid_del = {
            "requestId": "del1",
            "createdAt": "2026-12-28T00:00:00Z",
            "sessions": 2,
            "completed": 1,
            "done": False,
        }
        _Handler.deletion_override = valid_del
        self.assertEqual(c.get_deletion("acme", "del1"), valid_del)
        for bad in [
            {**valid_del, "bogus": 1},
            {**valid_del, "createdAt": "not-a-timestamp"},
            {**valid_del, "sessions": "bad"},
            {**valid_del, "done": "false"},
            {**valid_del, "requestId": "del2"},
            {**valid_del, "completed": 3},
            {**valid_del, "done": True},
            {"requestId": "del1", "createdAt": "2026-12-28T00:00:00Z", "sessions": 1, "completed": 1},
            ["not-a-dict"],
        ]:
            _Handler.deletion_override = bad
            with self.assertRaises(KernelTransportError, msg=f"get_deletion should reject {bad!r}"):
                c.get_deletion("acme", "del1")

    def test_whitespace_static_token_fails_closed(self) -> None:
        ws_client = KernelClient(self.client.base_url, token="   \t")
        with self.assertRaises(KernelTransportError) as ctx:
            ws_client.list_targets()
        self.assertEqual(str(ctx.exception), "kernel credentials unavailable")

        # Empty string token remains allowed for unauthenticated dev mode.
        dev_client = KernelClient(self.client.base_url, token="")
        self.assertEqual(dev_client._auth_token(), "")

    def test_kernel_client_artifacts_and_fail_closed_errors(self) -> None:
        c = self.client
        data = b"artifact-bytes"
        sha = hashlib.sha256(data).hexdigest()

        meta = c.upload_artifact("s1", "doc.txt", data, mime_type="text/plain")
        self.assertEqual(meta.id, "art_1")
        self.assertEqual(meta.sha256, sha)
        ameta = asyncio.run(c.aupload_artifact("s1", "doc.txt", data, mime_type="text/plain"))
        self.assertEqual(ameta.sha256, sha)

        listed = c.list_artifacts("s1")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0].id, "art_1")
        self.assertEqual(asyncio.run(c.alist_artifacts("s1"))[0].sha256, sha)

        got_meta = c.get_artifact_meta("artifact://art_1")
        self.assertEqual(got_meta.id, "art_1")
        self.assertEqual(asyncio.run(c.aget_artifact_meta("art_1")).sha256, sha)

        dl = c.download_artifact("art_1", session_id="s1", expected_sha256=sha)
        self.assertEqual(dl.data, data)
        self.assertEqual(dl.name, "doc.txt")
        adl = asyncio.run(c.adownload_artifact("artifact://art_1", session_id="s1", expected_sha256=sha))
        self.assertEqual(adl.data, data)

        # HTTP 404 maps to KernelStatusError with code.
        with self.assertRaises(KernelStatusError) as st_ctx:
            c.get_artifact_meta("art_missing")
        self.assertEqual(st_ctx.exception.status, 404)
        self.assertTrue(is_status(st_ctx.exception, "not_found"))

        # Tampered download bytes raise ArtifactIntegrityError directly.
        _Handler.artifact_download_tamper = True
        with self.assertRaises(ArtifactIntegrityError):
            c.download_artifact("art_1", session_id="s1")
        _Handler.artifact_download_tamper = False

        # Empty sha256 on upload metadata fails closed with ArtifactIntegrityError.
        _Handler.artifact_upload_override = {
            "id": "art_1",
            "uri": "artifact://art_1",
            "sessionId": "s1",
            "name": "doc.txt",
            "mimeType": "text/plain",
            "size": str(len(data)),
            "sha256": "",
        }
        with self.assertRaises(ArtifactIntegrityError):
            c.upload_artifact("s1", "doc.txt", data)

        # Failing token_source fails closed with KernelTransportError.
        bad_cred = KernelClient(c.base_url, token_source=lambda: "")
        with self.assertRaises(KernelTransportError):
            bad_cred.list_artifacts("s1")

    def test_sse_valid_frames_and_fail_closed_invariants(self) -> None:
        async def collect(after: int = 0) -> list[dict[str, Any]]:
            out: list[dict[str, Any]] = []
            async for item in self.client.astream_events("s1", after=after):
                out.append(item)
            return out

        # Negative after rejected immediately.
        with self.assertRaises(ValueError):
            asyncio.run(collect(after=-1))

        # Valid sequence: event + delta + stream_cancelled + token_expired (terminates cleanly).
        _Handler.sse_payload = (
            b'id: 2\nevent: event\ndata: {"id":"e2","sessionId":"s1","seq":"2","sessionCreated":{"businessLine":"acme"}}\n\n'
            b'event: delta\ndata: {"sessionId":"s1","execId":"ex1","text":"hi"}\n\n'
            b'event: stream_cancelled\ndata: {"streamId":"st1","cancelId":"c1","reason":"interrupted"}\n\n'
            b'event: token_expired\ndata: {}\n\n'
        )
        frames = asyncio.run(collect(after=1))
        self.assertEqual([f["event"] for f in frames], ["event", "delta", "stream_cancelled", "token_expired"])
        self.assertEqual(frames[0]["data"]["seq"], 2)
        self.assertEqual(frames[1]["data"]["text"], "hi")
        self.assertEqual(frames[2]["data"]["cancelId"], "c1")
        self.assertEqual(frames[3]["data"], {})

        # session_deleted with empty object also terminates cleanly.
        _Handler.sse_payload = b'event: session_deleted\ndata: {}\n\n'
        self.assertEqual(asyncio.run(collect()), [{"id": "", "event": "session_deleted", "data": {}}])

        # All negative Fail-Closed SSE cases must raise KernelTransportError.
        bad_payloads = [
            # Duplicate JSON key in data.
            b'id: 1\nevent: event\ndata: {"sessionId":"s1","sessionId":"s1","seq":"1","sessionCreated":{}}\n\n',
            # Sequence regression / duplicate seq.
            (
                b'id: 2\nevent: event\ndata: {"sessionId":"s1","seq":"2","sessionCreated":{}}\n\n'
                b'id: 2\nevent: event\ndata: {"sessionId":"s1","seq":"2","sessionCreated":{}}\n\n'
            ),
            (
                b'id: 3\nevent: event\ndata: {"sessionId":"s1","seq":"3","sessionCreated":{}}\n\n'
                b'id: 2\nevent: event\ndata: {"sessionId":"s1","seq":"2","sessionCreated":{}}\n\n'
            ),
            # Cross-session contamination on event and delta.
            b'id: 1\nevent: event\ndata: {"sessionId":"other","seq":"1","sessionCreated":{}}\n\n',
            b'event: delta\ndata: {"sessionId":"other","execId":"ex1","text":"leak"}\n\n',
            # Missing event payload oneof.
            b'id: 1\nevent: event\ndata: {"sessionId":"s1","seq":"1"}\n\n',
            # delta carrying id (non-empty and empty).
            b'id: 1\nevent: delta\ndata: {"sessionId":"s1","execId":"ex1","text":"hi"}\n\n',
            b'id:\nevent: delta\ndata: {"sessionId":"s1","execId":"ex1","text":"hi"}\n\n',
            # stream_cancelled carrying id.
            b'id: 1\nevent: stream_cancelled\ndata: {"streamId":"st1","cancelId":"c1"}\n\n',
            # token_expired / session_deleted carrying id or non-empty payload.
            b'id: 1\nevent: token_expired\ndata: {}\n\n',
            b'id: 1\nevent: session_deleted\ndata: {}\n\n',
            b'event: token_expired\ndata: {"unexpected":1}\n\n',
            b'event: session_deleted\ndata: {"unexpected":1}\n\n',
            # Unknown event type & missing event type (default "message").
            b'event: mystery\ndata: {}\n\n',
            b'id: 1\ndata: {"sessionId":"s1","seq":"1","sessionCreated":{}}\n\n',
            # Unknown SSE field name.
            b'foo: bar\nevent: delta\ndata: {"sessionId":"s1","execId":"ex1"}\n\n',
            # Mismatched id vs seq.
            b'id: 5\nevent: event\ndata: {"sessionId":"s1","seq":"1","sessionCreated":{}}\n\n',
        ]
        for payload in bad_payloads:
            _Handler.sse_payload = payload
            with self.assertRaises(KernelTransportError, msg=f"expected failure for {payload!r}"):
                asyncio.run(collect())

    def test_sse_truncated_frame_eof_fails_closed(self) -> None:
        async def collect() -> list[dict[str, Any]]:
            out: list[dict[str, Any]] = []
            async for item in self.client.astream_events("s1"):
                out.append(item)
            return out

        # Clean EOF after a frame terminated with \n\n ends normally.
        _Handler.sse_payload = (
            b'id: 1\nevent: event\n'
            b'data: {"id":"e1","sessionId":"s1","seq":"1","sessionCreated":{"businessLine":"acme"}}\n\n'
        )
        self.assertEqual(len(asyncio.run(collect())), 1)

        # Truncated frames at EOF (missing trailing newline or missing blank-line terminator) fail closed.
        truncated_payloads = [
            b'id: 1\nevent: event\ndata: {"id":"e1","sessionId":"s1","seq":"1","sessionCreated":{}}',
            b'id: 1\nevent: event\ndata: {"id":"e1","sessionId":"s1","seq":"1","sessionCreated":{}}\n',
            b'event: delta\n',
            b'id: 1\n',
        ]
        for payload in truncated_payloads:
            _Handler.sse_payload = payload
            with self.assertRaises(KernelTransportError, msg=f"expected truncated frame error for {payload!r}"):
                asyncio.run(collect())

    def test_sse_early_break_does_not_block_event_loop(self) -> None:
        stall = threading.Event()
        _Handler.sse_stall_after_first = stall

        async def scenario() -> int:
            ticks = 0
            stop_ticker = False

            async def ticker() -> None:
                nonlocal ticks
                while not stop_ticker:
                    ticks += 1
                    await asyncio.sleep(0.01)

            task = asyncio.create_task(ticker())
            try:
                async for item in self.client.astream_events("s1", stream_timeout=5.0):
                    self.assertEqual(item["event"], "event")
                    break
            finally:
                stop_ticker = True
                stall.set()
                await task
            return ticks

        start = time.monotonic()
        ticks = asyncio.run(scenario())
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 2.5)
        self.assertGreaterEqual(ticks, 1)

    def test_rejects_redirect_and_bad_status(self) -> None:
        with self.assertRaises(KernelTransportError):
            self.client._request_json("GET", "/redirect")
        bad = KernelClient(self.client.base_url, token="wrong")
        with self.assertRaises(KernelStatusError) as ctx:
            bad.list_targets()
        self.assertEqual(ctx.exception.status, 401)
        self.assertTrue(is_status(ctx.exception, "unauthenticated"))


if __name__ == "__main__":
    unittest.main()
