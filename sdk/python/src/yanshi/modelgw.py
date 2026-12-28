"""Lightweight HTTP client targeting Yanshi v2's managed ``/v2/model`` endpoint."""

from __future__ import annotations

import asyncio
import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, AsyncIterator

MAX_SNAPSHOT_ARTIFACT_BYTES = 16 * 1024 * 1024
MAX_SPEECH_AUDIO_BYTES = 25 * 1024 * 1024


class ModelGatewayError(RuntimeError):
    """Raised when the model gateway redirects, emits an inline SSE error, or ends prematurely."""

    def __init__(self, status: int, code: str = "", message: str = "") -> None:
        self.status = status
        self.code = code
        self.message = message
        detail = f"model gateway error (status={status}, code={code}): {message}" if code else f"model gateway HTTP status {status}: {message}"
        super().__init__(detail)


def _raise_http_error(exc: urllib.error.HTTPError, default_code: str, default_msg: str) -> None:
    code = default_code
    message = default_msg
    try:
        raw = exc.read(16 * 1024)
        body = json.loads(raw.decode("utf-8")) if raw else {}
        err = body.get("error") if isinstance(body, dict) else None
        if isinstance(err, dict):
            code = str(err.get("code") or code)
            message = str(err.get("message") or message)
        elif isinstance(err, str) and err:
            message = err
            if isinstance(body.get("code"), str) and body["code"]:
                code = body["code"]
    except Exception:
        pass
    finally:
        exc.close()
    raise ModelGatewayError(exc.code, code, message) from exc


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        raise ModelGatewayError(code, "redirect_not_allowed", "redirects are not allowed")


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


class ModelGatewayClient:
    """Calls ``POST <gateway>/v2/model/*`` using a short-lived ``step_token``.

    Automatically propagates W3C ``traceparent`` and ``X-Yanshi-Stream-Generation`` when provided.
    """

    def __init__(self, gateway_url: str, *, timeout: float = 60.0) -> None:
        self.gateway_url = gateway_url.rstrip("/")
        self.timeout = timeout

    def _build_request(
        self,
        *,
        step_token: str,
        model: str,
        messages: list[dict[str, Any]],
        traceparent: str = "",
        stream_generation: int = 0,
        extra: dict[str, Any] | None = None,
        stream: bool = False,
    ) -> urllib.request.Request:
        payload: dict[str, Any] = {"model": model, "messages": messages}
        if extra:
            payload.update(extra)
        if stream:
            payload["stream"] = True
        data = json.dumps(payload).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {step_token}",
        }
        if stream:
            headers["Accept"] = "text/event-stream"
        if traceparent:
            headers["traceparent"] = traceparent
        if stream_generation > 0:
            headers["X-Yanshi-Stream-Generation"] = str(stream_generation)
        return urllib.request.Request(
            f"{self.gateway_url}/v2/model/chat/completions",
            data=data,
            headers=headers,
            method="POST",
        )

    def chat_completions(
        self,
        *,
        step_token: str,
        model: str,
        messages: list[dict[str, Any]],
        traceparent: str = "",
        stream_generation: int = 0,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Issue a synchronous JSON chat completion request against the kernel model gateway."""
        req = self._build_request(
            step_token=step_token,
            model=model,
            messages=messages,
            traceparent=traceparent,
            stream_generation=stream_generation,
            extra=extra,
            stream=False,
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "model_call_failed", "model call failed")
            raise AssertionError("unreachable")

    async def achat_completions(
        self,
        *,
        step_token: str,
        model: str,
        messages: list[dict[str, Any]],
        traceparent: str = "",
        stream_generation: int = 0,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Issue a non-blocking async JSON chat completion request."""
        return await asyncio.to_thread(
            self.chat_completions,
            step_token=step_token,
            model=model,
            messages=messages,
            traceparent=traceparent,
            stream_generation=stream_generation,
            extra=extra,
        )

    async def astream_chat_completions(
        self,
        *,
        step_token: str,
        model: str,
        messages: list[dict[str, Any]],
        traceparent: str = "",
        stream_generation: int = 0,
        extra: dict[str, Any] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream parsed SSE JSON chunks from ``/v2/model/chat/completions`` using stdlib I/O."""
        req = self._build_request(
            step_token=step_token,
            model=model,
            messages=messages,
            traceparent=traceparent,
            stream_generation=stream_generation,
            extra=extra,
            stream=True,
        )
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        stop = threading.Event()
        holder: dict[str, Any] = {}

        def emit(kind: str, value: Any) -> None:
            loop.call_soon_threadsafe(queue.put_nowait, (kind, value))

        def reader() -> None:
            saw_done = False
            status = 0
            try:
                with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                    holder["resp"] = resp
                    status = int(getattr(resp, "status", 200))
                    while not stop.is_set():
                        raw_line = resp.readline()
                        if not raw_line:
                            break
                        line = raw_line.decode("utf-8").rstrip("\r\n")
                        if not line or line.startswith(":"):
                            continue
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].lstrip(" ")
                        if data == "[DONE]":
                            saw_done = True
                            break
                        chunk = json.loads(data)
                        if isinstance(chunk, dict) and chunk.get("error"):
                            err_body = chunk["error"]
                            if isinstance(err_body, dict):
                                emit(
                                    "error",
                                    ModelGatewayError(
                                        status,
                                        str(err_body.get("code", "")),
                                        str(err_body.get("message", "")),
                                    ),
                                )
                            else:
                                emit("error", ModelGatewayError(status, "stream_error", str(err_body)))
                            return
                        emit("chunk", chunk)
                if not stop.is_set() and not saw_done:
                    emit("error", ModelGatewayError(status, "unexpected_eof", "model stream ended before [DONE]"))
            except Exception as exc:
                if not stop.is_set():
                    emit("error", exc)
            finally:
                emit("done", None)

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        try:
            while True:
                kind, value = await queue.get()
                if kind == "done":
                    break
                if kind == "error":
                    raise value
                yield value
        finally:
            stop.set()
            resp = holder.get("resp")
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
            thread.join(timeout=1.0)

    def put_snapshot(
        self,
        *,
        step_token: str,
        data: bytes,
        traceparent: str = "",
    ) -> str:
        """Upload an exact snapshot artifact to ``POST /v2/model/snapshots`` using ``step_token``."""
        if not data or len(data) > MAX_SNAPSHOT_ARTIFACT_BYTES:
            raise ValueError("snapshot size out of bounds")
        headers = {
            "Content-Type": "application/octet-stream",
            "Accept": "application/json",
            "Authorization": f"Bearer {step_token}",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        req = urllib.request.Request(
            f"{self.gateway_url}/v2/model/snapshots",
            data=data,
            headers=headers,
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "snapshot_upload_failed", "snapshot upload failed")
        uri = body.get("uri", "") if isinstance(body, dict) else ""
        if not isinstance(uri, str) or not uri.startswith("artifact://") or uri == "artifact://":
            raise ModelGatewayError(502, "invalid_snapshot_uri", "gateway returned invalid snapshot artifact URI")
        return uri

    async def aput_snapshot(
        self,
        *,
        step_token: str,
        data: bytes,
        traceparent: str = "",
    ) -> str:
        """Async wrapper around :meth:`put_snapshot`."""
        return await asyncio.to_thread(
            self.put_snapshot,
            step_token=step_token,
            data=data,
            traceparent=traceparent,
        )

    def get_snapshot(
        self,
        *,
        step_token: str,
        artifact_ref: str,
        traceparent: str = "",
    ) -> bytes:
        """Download an exact snapshot artifact from ``GET /v2/model/snapshots/{id}``."""
        if not artifact_ref.startswith("artifact://"):
            raise ValueError("invalid snapshot artifact reference")
        artifact_id = artifact_ref[len("artifact://") :]
        if not artifact_id or any(ch in artifact_id for ch in "/?#\\"):
            raise ValueError("invalid snapshot artifact reference")
        headers = {
            "Accept": "application/octet-stream",
            "Authorization": f"Bearer {step_token}",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        quoted_id = urllib.parse.quote(artifact_id, safe="")
        req = urllib.request.Request(
            f"{self.gateway_url}/v2/model/snapshots/{quoted_id}",
            headers=headers,
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                raw = resp.read(MAX_SNAPSHOT_ARTIFACT_BYTES + 1)
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "snapshot_download_failed", "snapshot download failed")
        if len(raw) > MAX_SNAPSHOT_ARTIFACT_BYTES:
            raise ModelGatewayError(413, "snapshot_too_large", "snapshot artifact exceeded maximum size")
        return raw

    async def aget_snapshot(
        self,
        *,
        step_token: str,
        artifact_ref: str,
        traceparent: str = "",
    ) -> bytes:
        """Async wrapper around :meth:`get_snapshot`."""
        return await asyncio.to_thread(
            self.get_snapshot,
            step_token=step_token,
            artifact_ref=artifact_ref,
            traceparent=traceparent,
        )

    def transcribe(
        self,
        *,
        step_token: str,
        audio: bytes,
        traceparent: str = "",
        stream_generation: int = 0,
    ) -> str:
        """Submit raw audio bytes to ``POST /v2/model/speech/transcribe``."""
        if not audio or len(audio) > MAX_SPEECH_AUDIO_BYTES:
            raise ValueError("audio size out of bounds")
        headers = {
            "Content-Type": "application/octet-stream",
            "Accept": "application/json",
            "Authorization": f"Bearer {step_token}",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        if stream_generation > 0:
            headers["X-Yanshi-Stream-Generation"] = str(stream_generation)
        req = urllib.request.Request(
            f"{self.gateway_url}/v2/model/speech/transcribe",
            data=audio,
            headers=headers,
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "transcribe_failed", "transcription failed")
            raise AssertionError("unreachable")
        text = body.get("text") if isinstance(body, dict) else None
        if not isinstance(text, str):
            raise ModelGatewayError(502, "invalid_transcribe_response", "gateway returned invalid transcription payload")
        return text

    async def atranscribe(
        self,
        *,
        step_token: str,
        audio: bytes,
        traceparent: str = "",
        stream_generation: int = 0,
    ) -> str:
        """Async wrapper around :meth:`transcribe`."""
        return await asyncio.to_thread(
            self.transcribe,
            step_token=step_token,
            audio=audio,
            traceparent=traceparent,
            stream_generation=stream_generation,
        )

    def synthesize(
        self,
        *,
        step_token: str,
        text: str,
        traceparent: str = "",
        stream_generation: int = 0,
    ) -> bytes:
        """Request WAV audio from ``POST /v2/model/speech/synthesize``."""
        if not text or not text.strip():
            raise ValueError("text is required")
        headers = {
            "Content-Type": "application/json",
            "Accept": "audio/wav",
            "Authorization": f"Bearer {step_token}",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        if stream_generation > 0:
            headers["X-Yanshi-Stream-Generation"] = str(stream_generation)
        req = urllib.request.Request(
            f"{self.gateway_url}/v2/model/speech/synthesize",
            data=json.dumps({"text": text}).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                raw = resp.read(MAX_SPEECH_AUDIO_BYTES + 1)
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "synthesize_failed", "speech synthesis failed")
            raise AssertionError("unreachable")
        if len(raw) > MAX_SPEECH_AUDIO_BYTES:
            raise ModelGatewayError(413, "audio_too_large", "synthesized audio exceeded maximum size")
        return raw

    async def asynthesize(
        self,
        *,
        step_token: str,
        text: str,
        traceparent: str = "",
        stream_generation: int = 0,
    ) -> bytes:
        """Async wrapper around :meth:`synthesize`."""
        return await asyncio.to_thread(
            self.synthesize,
            step_token=step_token,
            text=text,
            traceparent=traceparent,
            stream_generation=stream_generation,
        )

    def cancel_stream(
        self,
        *,
        step_token: str,
        stream_key: str,
        generation: int,
        traceparent: str = "",
    ) -> None:
        """Cancel an active managed model stream via ``POST /v2/model/streams/{key}/cancel``."""
        if not stream_key or any(ch in stream_key for ch in "/?#\\") or generation <= 0:
            raise ValueError("valid stream_key and positive generation are required")
        headers = {
            "Authorization": f"Bearer {step_token}",
            "X-Yanshi-Stream-Generation": str(generation),
        }
        if traceparent:
            headers["traceparent"] = traceparent
        quoted_key = urllib.parse.quote(stream_key, safe="")
        req = urllib.request.Request(
            f"{self.gateway_url}/v2/model/streams/{quoted_key}/cancel",
            headers=headers,
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                status = int(getattr(resp, "status", 200))
                if status != 204:
                    raise ModelGatewayError(status, "cancel_stream_failed", "unexpected stream cancel status")
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "cancel_stream_failed", "stream cancel failed")

    async def acancel_stream(
        self,
        *,
        step_token: str,
        stream_key: str,
        generation: int,
        traceparent: str = "",
    ) -> None:
        """Async wrapper around :meth:`cancel_stream`."""
        await asyncio.to_thread(
            self.cancel_stream,
            step_token=step_token,
            stream_key=stream_key,
            generation=generation,
            traceparent=traceparent,
        )
