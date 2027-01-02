"""Tests for >64 KiB ExactSnapshot spillover helpers and PEP 561 py.typed marker."""

from __future__ import annotations

import asyncio
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from yanshi import DecideContext, SnapshotClient, SnapshotError
from yanshi.decider import MAX_EXACT_SNAPSHOT_BYTES


class TestSnapshotSpillover(unittest.TestCase):
    def test_py_typed_marker_exists(self) -> None:
        marker = Path(__file__).resolve().parent.parent / "src" / "yanshi" / "py.typed"
        self.assertTrue(marker.is_file())

    def test_snapshot_put_get_and_spill_helpers(self) -> None:
        store: dict[str, bytes] = {}
        seen_tokens: list[str] = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                if self.path != "/v1/snapshots":
                    self.send_response(404)
                    self.end_headers()
                    return
                seen_tokens.append(self.headers.get("Authorization", ""))
                length = int(self.headers.get("Content-Length", "0"))
                data = self.rfile.read(length)
                art_id = "art_v1_000_000_testsnap"
                store[art_id] = data
                payload = json.dumps({"uri": f"artifact://{art_id}"}).encode("utf-8")
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self) -> None:  # noqa: N802
                prefix = "/v1/snapshots/"
                if not self.path.startswith(prefix):
                    self.send_response(404)
                    self.end_headers()
                    return
                art_id = self.path[len(prefix) :]
                if art_id not in store:
                    self.send_response(404)
                    self.end_headers()
                    return
                data = store[art_id]
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        srv = HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            client = SnapshotClient(f"http://127.0.0.1:{srv.server_port}")
            ctx = DecideContext.from_payload(
                {
                    "sessionId": "ses_1",
                    "execId": "exec_1",
                    "bizVersion": "v1",
                    "execEpoch": "1",
                    "stateRev": "1",
                    "consumedSeq": "0",
                    "factsThrough": "0",
                    "stepToken": "tok_step",
                }
            )

            small = b"small-snapshot"
            small_prop = ctx.proposal().exact_snapshot_spill(small, client).build()
            self.assertIn("newExactSnapshot", small_prop)
            self.assertNotIn("newExactSnapshotArtifactRef", small_prop)

            large = b"L" * (MAX_EXACT_SNAPSHOT_BYTES + 1024)
            large_prop = ctx.proposal().exact_snapshot_spill(large, client, biz_state_version="s1").build()
            self.assertNotIn("newExactSnapshot", large_prop)
            ref = large_prop["newExactSnapshotArtifactRef"]
            self.assertEqual(ref, "artifact://art_v1_000_000_testsnap")

            async_prop = asyncio.run(
                ctx.proposal().aexact_snapshot_spill(large, client, biz_state_version="s1")
            ).build()
            self.assertEqual(async_prop["newExactSnapshotArtifactRef"], ref)

            ctx_ref = DecideContext.from_payload(
                {
                    "sessionId": "ses_1",
                    "execId": "exec_1",
                    "bizVersion": "v1",
                    "execEpoch": "1",
                    "stateRev": "2",
                    "consumedSeq": "0",
                    "factsThrough": "0",
                    "stepToken": "tok_step",
                    "exactSnapshotArtifactRef": ref,
                }
            )
            self.assertEqual(ctx_ref.resolve_exact_snapshot(client), large)
            self.assertEqual(asyncio.run(ctx_ref.aresolve_exact_snapshot(client)), large)
            self.assertTrue(all(tok == "Bearer tok_step" for tok in seen_tokens))
        finally:
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=2.0)

    def test_snapshot_step_token_and_strict_response_fail_closed(self) -> None:
        requests_seen: list[str] = []
        reply_state: dict[str, object] = {"status": 201, "raw": b'{"uri":"artifact://ok"}'}

        class StrictHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                requests_seen.append(f"POST {self.path}")
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                status = int(reply_state["status"])  # type: ignore[arg-type]
                raw = bytes(reply_state["raw"])  # type: ignore[arg-type]
                self.send_response(status)
                if raw:
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                if raw:
                    self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                requests_seen.append(f"GET {self.path}")
                self.send_response(200)
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        srv = HTTPServer(("127.0.0.1", 0), StrictHandler)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            client = SnapshotClient(f"http://127.0.0.1:{srv.server_port}")

            # Blank or non-string step_token must fail closed before sending any HTTP request.
            for bad_tok in ("", "   ", "\t\n", None, 123):
                with self.assertRaises(ValueError):
                    client.put_snapshot(step_token=bad_tok, data=b"hello")  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    client.get_snapshot(step_token=bad_tok, artifact_ref="artifact://snap1")  # type: ignore[arg-type]
            self.assertEqual(requests_seen, [])

            # Duplicate JSON keys, unknown fields, invalid field type, invalid URI, non-200/201 status fail closed.
            bad_replies = [
                (201, b'{"uri":"artifact://a","uri":"artifact://b"}'),
                (201, b'{"uri":"artifact://a","bogus":1}'),
                (201, b'{"uri":123}'),
                (201, b'["not-an-object"]'),
                (201, b'{"uri":"artifact://"}'),
                (202, b'{"uri":"artifact://a"}'),
                (204, b""),
            ]
            for status, raw in bad_replies:
                reply_state["status"] = status
                reply_state["raw"] = raw
                with self.assertRaises(SnapshotError, msg=f"expected SnapshotError for status={status}, raw={raw!r}"):
                    client.put_snapshot(step_token="tok_step", data=b"hello")
        finally:
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
