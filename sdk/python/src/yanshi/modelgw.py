"""Lightweight HTTP client targeting Yanshi v2's managed ``/v2/model`` endpoint."""

from __future__ import annotations

import json
import urllib.request
from typing import Any


class ModelGatewayClient:
    """Calls ``POST <gateway>/v2/model/chat/completions`` using a short-lived ``step_token``.

    Automatically propagates W3C ``traceparent`` when provided so spans link back to the kernel worker.
    """

    def __init__(self, gateway_url: str, *, timeout: float = 60.0) -> None:
        self.gateway_url = gateway_url.rstrip("/")
        self.timeout = timeout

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
        payload: dict[str, Any] = {"model": model, "messages": messages}
        if extra:
            payload.update(extra)
        data = json.dumps(payload).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {step_token}",
        }
        if traceparent:
            headers["traceparent"] = traceparent
        req = urllib.request.Request(
            f"{self.gateway_url}/v2/model/chat/completions",
            data=data,
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:  # noqa: S310
            return json.loads(resp.read().decode("utf-8"))
