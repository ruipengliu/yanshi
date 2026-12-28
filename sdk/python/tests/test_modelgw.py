"""Tests for ModelGatewayClient speech and stream-cancel parity."""

from __future__ import annotations

import asyncio
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import threading
import unittest

from yanshi.modelgw import ModelGatewayClient, ModelGatewayError


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        auth = self.headers.get("Authorization")
        if auth != "Bearer step-tok":
            payload = json.dumps({"error": {"code": "invalid_api_key", "message": "bad token"}}).encode("utf-8")
            self.send_response(401)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if self.path == "/v2/model/speech/transcribe":
            assert body == b"pcm-bytes"
            assert self.headers.get("X-Yanshi-Stream-Generation") == "4"
            payload = json.dumps({"text": "hello world"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if self.path == "/v2/model/speech/synthesize":
            doc = json.loads(body.decode("utf-8"))
            assert doc == {"text": "hi"}
            wav = b"RIFFfakewav"
            self.send_response(200)
            self.send_header("Content-Type", "audio/wav")
            self.send_header("Content-Length", str(len(wav)))
            self.end_headers()
            self.wfile.write(wav)
            return
        if self.path == "/v2/model/streams/stream-1/cancel":
            assert self.headers.get("X-Yanshi-Stream-Generation") == "9"
            self.send_response(204)
            self.end_headers()
            return
        self.send_response(404)
        self.end_headers()


class ModelGatewayParityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = HTTPServer(("127.0.0.1", 0), _Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.server.server_address[:2]
        self.client = ModelGatewayClient(f"http://{host}:{port}")

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)

    def test_speech_and_cancel(self) -> None:
        text = self.client.transcribe(step_token="step-tok", audio=b"pcm-bytes", stream_generation=4)
        self.assertEqual(text, "hello world")
        wav = self.client.synthesize(step_token="step-tok", text="hi")
        self.assertEqual(wav, b"RIFFfakewav")
        self.client.cancel_stream(step_token="step-tok", stream_key="stream-1", generation=9)

        async def run_async() -> None:
            self.assertEqual(await self.client.atranscribe(step_token="step-tok", audio=b"pcm-bytes", stream_generation=4), "hello world")
            self.assertEqual(await self.client.asynthesize(step_token="step-tok", text="hi"), b"RIFFfakewav")
            await self.client.acancel_stream(step_token="step-tok", stream_key="stream-1", generation=9)

        asyncio.run(run_async())

    def test_structured_http_error(self) -> None:
        with self.assertRaises(ModelGatewayError) as ctx:
            self.client.transcribe(step_token="bad", audio=b"pcm-bytes")
        self.assertEqual(ctx.exception.status, 401)
        self.assertEqual(ctx.exception.code, "invalid_api_key")


if __name__ == "__main__":
    unittest.main()
