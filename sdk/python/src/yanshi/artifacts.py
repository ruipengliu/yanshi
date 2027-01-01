"""Session-scoped Artifact HTTP client for Yanshi v1 with Fail-Closed SHA-256 verification."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import json
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from ._http import make_no_redirect_opener, read_bounded


class ArtifactError(RuntimeError):
    """Base error raised by ``ArtifactClient``."""


class ArtifactIntegrityError(ArtifactError):
    """Raised when downloaded artifact bytes fail SHA-256 verification or lack an authoritative digest."""


_NO_REDIRECT_OPENER = make_no_redirect_opener(
    lambda code: ArtifactError(f"redirects are not allowed (HTTP {code})")
)


@dataclass(frozen=True)
class ArtifactMeta:
    """Metadata returned by Yanshi's ``/v1/sessions/{id}/artifacts`` and ``/v1/artifacts/{id}/meta`` endpoints."""

    id: str
    session_id: str
    name: str
    mime_type: str
    size: int
    sha256: str
    raw: dict[str, Any]


@dataclass(frozen=True)
class ArtifactDownload:
    """Verified artifact payload downloaded from ``GET /v1/artifacts/{id}``."""

    id: str
    name: str
    mime_type: str
    sha256: str
    data: bytes


class ArtifactClient:
    """Uploads, lists, inspects, and downloads verified artifacts from a Yanshi gateway."""

    def __init__(
        self,
        gateway_url: str,
        *,
        token: str = "",
        timeout: float = 30.0,
        max_download_bytes: int = 64 << 20,
    ) -> None:
        if not gateway_url or not (gateway_url.startswith("https://") or gateway_url.startswith("http://")):
            raise ValueError("gateway_url must be an http(s) URL")
        self._base = gateway_url.rstrip("/")
        self._token = token
        self._timeout = float(timeout)
        self._max_download_bytes = int(max_download_bytes)

    def _headers(self, *, token: str | None = None, content_type: str = "", traceparent: str = "") -> dict[str, str]:
        headers: dict[str, str] = {}
        auth_tok = self._token if token is None else token
        if auth_tok:
            headers["Authorization"] = f"Bearer {auth_tok}"
        if content_type:
            headers["Content-Type"] = content_type
        if traceparent:
            headers["traceparent"] = traceparent
        return headers

    def upload(
        self,
        session_id: str,
        name: str,
        data: bytes,
        *,
        mime_type: str = "application/octet-stream",
        token: str | None = None,
        traceparent: str = "",
    ) -> ArtifactMeta:
        """Upload raw bytes as an immutable artifact bound to ``session_id``."""
        if not session_id or not name:
            raise ValueError("session_id and name are required")
        qs = urllib.parse.urlencode({"name": name})
        url = f"{self._base}/v1/sessions/{urllib.parse.quote(session_id, safe='')}/artifacts?{qs}"
        req = urllib.request.Request(
            url,
            data=data,
            headers=self._headers(token=token, content_type=mime_type, traceparent=traceparent),
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout) as resp:  # noqa: S310
                doc = json.loads(read_bounded(resp, 1 << 20).decode("utf-8"))
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact upload failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact upload failed") from exc
        sent_sha = hashlib.sha256(data).hexdigest()
        meta = _parse_meta(doc, default_session=session_id)
        if meta.size != len(data) or (meta.sha256 and meta.sha256.lower() != sent_sha):
            raise ArtifactIntegrityError("artifact upload metadata mismatch")
        raw_uri = meta.raw.get("uri")
        if raw_uri and meta.id and raw_uri != f"artifact://{meta.id}":
            raise ArtifactIntegrityError("artifact upload uri mismatch")
        return meta

    def list_session(
        self,
        session_id: str,
        *,
        token: str | None = None,
        traceparent: str = "",
    ) -> list[ArtifactMeta]:
        """List artifacts belonging to ``session_id``."""
        if not session_id:
            raise ValueError("session_id is required")
        url = f"{self._base}/v1/sessions/{urllib.parse.quote(session_id, safe='')}/artifacts"
        req = urllib.request.Request(
            url,
            headers=self._headers(token=token, traceparent=traceparent),
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout) as resp:  # noqa: S310
                doc = json.loads(read_bounded(resp, 4 << 20).decode("utf-8"))
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact list failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact list failed") from exc
        items = doc.get("artifacts", []) if isinstance(doc, dict) else []
        return [_parse_meta(item, default_session=session_id) for item in items if isinstance(item, dict)]

    def stat(
        self,
        artifact_id: str,
        *,
        token: str | None = None,
        traceparent: str = "",
    ) -> ArtifactMeta:
        """Fetch metadata for ``artifact_id`` without downloading content."""
        artifact_id = artifact_id.removeprefix("artifact://")
        if not artifact_id:
            raise ValueError("artifact_id is required")
        url = f"{self._base}/v1/artifacts/{urllib.parse.quote(artifact_id, safe='')}/meta"
        req = urllib.request.Request(
            url,
            headers=self._headers(token=token, traceparent=traceparent),
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout) as resp:  # noqa: S310
                doc = json.loads(read_bounded(resp, 1 << 20).decode("utf-8"))
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact stat failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact stat failed") from exc
        return _parse_meta(doc, default_session="")

    def download(
        self,
        artifact_id: str,
        *,
        session_id: str = "",
        expected_sha256: str = "",
        token: str | None = None,
        traceparent: str = "",
    ) -> ArtifactDownload:
        """Download artifact bytes and fail closed if ``X-Yanshi-Artifact-SHA256`` is missing or mismatches."""
        artifact_id = artifact_id.removeprefix("artifact://")
        if not artifact_id:
            raise ValueError("artifact_id is required")
        url = f"{self._base}/v1/artifacts/{urllib.parse.quote(artifact_id, safe='')}"
        hdrs = self._headers(token=token, traceparent=traceparent)
        hdrs["Accept-Encoding"] = "identity"
        if session_id:
            hdrs["X-Yanshi-Session"] = session_id
        req = urllib.request.Request(
            url,
            headers=hdrs,
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout) as resp:  # noqa: S310
                raw = read_bounded(resp, self._max_download_bytes)
                header_sha = str(resp.headers.get("X-Yanshi-Artifact-SHA256", "")).strip().lower()
                header_session = str(resp.headers.get("X-Yanshi-Session", "")).strip()
                content_length = resp.headers.get("Content-Length")
                raw_name = str(resp.headers.get("X-Yanshi-Artifact-Name", ""))
                mime_type = str(resp.headers.get("Content-Type", "application/octet-stream"))
        except ValueError as exc:
            raise ArtifactError("artifact exceeds max_download_bytes") from exc
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact download failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact download failed") from exc
        if len(raw) > self._max_download_bytes:
            raise ArtifactError("artifact exceeds max_download_bytes")
        if content_length is not None:
            try:
                if int(content_length) != len(raw):
                    raise ArtifactIntegrityError("artifact content-length mismatch")
            except ValueError as exc:
                raise ArtifactIntegrityError("invalid Content-Length header") from exc
        if session_id and header_session != session_id:
            raise ArtifactIntegrityError("artifact X-Yanshi-Session mismatch")
        if len(header_sha) != 64:
            raise ArtifactIntegrityError("missing or malformed X-Yanshi-Artifact-SHA256 header")
        actual_sha = hashlib.sha256(raw).hexdigest()
        if actual_sha != header_sha:
            raise ArtifactIntegrityError("artifact content sha256 mismatch")
        if expected_sha256 and actual_sha != expected_sha256.strip().lower():
            raise ArtifactIntegrityError("artifact sha256 does not match caller expectation")
        return ArtifactDownload(
            id=artifact_id,
            name=urllib.parse.unquote(raw_name),
            mime_type=mime_type,
            sha256=actual_sha,
            data=raw,
        )

    async def aupload(
        self,
        session_id: str,
        name: str,
        data: bytes,
        *,
        mime_type: str = "application/octet-stream",
        token: str | None = None,
        traceparent: str = "",
    ) -> ArtifactMeta:
        return await asyncio.to_thread(
            self.upload,
            session_id,
            name,
            data,
            mime_type=mime_type,
            token=token,
            traceparent=traceparent,
        )

    async def alist_session(
        self,
        session_id: str,
        *,
        token: str | None = None,
        traceparent: str = "",
    ) -> list[ArtifactMeta]:
        return await asyncio.to_thread(
            self.list_session,
            session_id,
            token=token,
            traceparent=traceparent,
        )

    async def astat(
        self,
        artifact_id: str,
        *,
        token: str | None = None,
        traceparent: str = "",
    ) -> ArtifactMeta:
        return await asyncio.to_thread(
            self.stat,
            artifact_id,
            token=token,
            traceparent=traceparent,
        )

    async def adownload(
        self,
        artifact_id: str,
        *,
        session_id: str = "",
        expected_sha256: str = "",
        token: str | None = None,
        traceparent: str = "",
    ) -> ArtifactDownload:
        return await asyncio.to_thread(
            self.download,
            artifact_id,
            session_id=session_id,
            expected_sha256=expected_sha256,
            token=token,
            traceparent=traceparent,
        )


def _parse_meta(doc: Any, *, default_session: str) -> ArtifactMeta:
    if not isinstance(doc, dict):
        raise ArtifactError("artifact metadata must be a JSON object")
    raw_size = doc.get("size", 0)
    try:
        size = int(raw_size)
    except (TypeError, ValueError) as exc:
        raise ArtifactError("artifact metadata has invalid size") from exc
    return ArtifactMeta(
        id=str(doc.get("id", "")),
        session_id=str(doc.get("sessionId", default_session)),
        name=str(doc.get("name", "")),
        mime_type=str(doc.get("mimeType", "")),
        size=size,
        sha256=str(doc.get("sha256", "")),
        raw=dict(doc),
    )
