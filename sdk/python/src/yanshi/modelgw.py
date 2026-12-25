"""Lightweight HTTP client targeting Yanshi v2's managed ``/v2/model`` endpoint."""

from __future__ import annotations

import asyncio
import json
import threading
import urllib.request
from typing import Any, AsyncIterator


class ModelGatewayClient:
    """Calls ``POST <gateway>/v2/model/chat/completions`` using a short-lived ``step_token``.

    Automatically propagates W3C ``traceparent`` when provided so spans link back to the kernel worker.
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
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Issue a synchronous JSON chat completion request against the kernel model gateway."""
        req = self._build_request(
            step_token=step_token,
            model=model,
            messages=messages,
            traceparent=traceparent,
            extra=extra,
            stream=False,
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:  # noqa: S310
            return json.loads(resp.read().decode("utf-8"))

    async def achat_completions(
        self,
        *,
        step_token: str,
        model: str,
        messages: list[dict[str, Any]],
        traceparent: str = "",
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Issue a non-blocking async JSON chat completion request."""
        return await asyncio.to_thread(
            self.chat_completions,
            step_token=step_token,
            model=model,
            messages=messages,
            traceparent=traceparent,
            extra=extra,
        )

    async def astream_chat_completions(
        self,
        *,
        step_token: str,
        model: str,
        messages: list[dict[str, Any]],
        traceparent: str = "",
        extra: dict[str, Any] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream parsed SSE JSON chunks from ``/v2/model/chat/completions`` using stdlib I/O."""
        req = self._build_request(
            step_token=step_token,
            model=model,
            messages=messages,
            traceparent=traceparent,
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
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:  # noqa: S310
                    holder["resp"] = resp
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
                            break
                        emit("chunk", json.loads(data))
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
