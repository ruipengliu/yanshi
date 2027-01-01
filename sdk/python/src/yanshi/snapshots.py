"""Lightweight HTTP client targeting Yanshi v1's ``/v1/snapshots`` endpoints."""

from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

MAX_SNAPSHOT_ARTIFACT_BYTES = 16 * 1024 * 1024


class SnapshotError(RuntimeError):
    """Raised when the gateway rejects a snapshot request or redirects."""

    def __init__(self, status: int, code: str = "", reason: str = "") -> None:
        self.status = status
        self.code = code
        self.reason = reason
        if code and reason:
            detail = f"snapshot gateway error (status={status}, code={code}, reason={reason})"
        elif code:
            detail = f"snapshot gateway error (status={status}, code={code})"
        else:
            detail = f"snapshot gateway HTTP status {status}"
        super().__init__(detail)


def _raise_http_error(exc: urllib.error.HTTPError, default_code: str, _default_msg: str) -> None:
    code = default_code
    reason = ""
    try:
        raw = exc.read(16 * 1024)
        body = json.loads(raw.decode("utf-8")) if raw else {}
        if isinstance(body, dict):
            if isinstance(body.get("code"), str) and body["code"]:
                code = body["code"]
            if isinstance(body.get("reason"), str):
                reason = body["reason"]
            err = body.get("error")
            if isinstance(err, dict) and isinstance(err.get("code"), str) and err["code"]:
                code = err["code"]
    except Exception:
        pass
    finally:
        exc.close()
    raise SnapshotError(exc.code, code, reason) from exc


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        raise SnapshotError(code, "redirect_not_allowed", "redirects are not allowed")


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


class SnapshotClient:
    """Calls ``<gateway>/v1/snapshots`` using a short-lived ``step_token``."""

    def __init__(self, gateway_url: str, *, timeout: float = 60.0) -> None:
        self.gateway_url = gateway_url.rstrip("/")
        self.timeout = timeout

    def put_snapshot(
        self,
        *,
        step_token: str,
        data: bytes,
        traceparent: str = "",
    ) -> str:
        """Upload an exact snapshot artifact to ``POST /v1/snapshots`` using ``step_token``."""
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
            f"{self.gateway_url}/v1/snapshots",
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
            raise SnapshotError(502, "invalid_snapshot_uri", "gateway returned invalid snapshot artifact URI")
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
        """Download an exact snapshot artifact from ``GET /v1/snapshots/{id}``."""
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
            f"{self.gateway_url}/v1/snapshots/{quoted_id}",
            headers=headers,
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                raw = resp.read(MAX_SNAPSHOT_ARTIFACT_BYTES + 1)
        except urllib.error.HTTPError as exc:
            _raise_http_error(exc, "snapshot_download_failed", "snapshot download failed")
        if len(raw) > MAX_SNAPSHOT_ARTIFACT_BYTES:
            raise SnapshotError(413, "snapshot_too_large", "snapshot artifact exceeded maximum size")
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
