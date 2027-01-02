"""Session-scoped Artifact HTTP client for Yanshi v1 with Fail-Closed SHA-256 verification."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import hashlib
import re
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from ._http import make_no_redirect_opener, read_bounded
from .wire import decode_message, load_json

_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class ArtifactError(RuntimeError):
    """Base error raised by ``ArtifactClient``."""


class ArtifactIntegrityError(ArtifactError):
    """Raised when artifact bytes or metadata fail SHA-256, ownership, or binding verification."""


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


def _validate_meta(
    decoded: dict[str, Any],
    *,
    expected_session: str = "",
    expected_id: str = "",
) -> ArtifactMeta:
    art_id = decoded.get("id", "")
    if not isinstance(art_id, str) or not art_id:
        raise ArtifactIntegrityError("artifact metadata missing id")
    if expected_id and art_id != expected_id:
        raise ArtifactIntegrityError("artifact id mismatch")
    uri = decoded.get("uri", "")
    if uri != f"artifact://{art_id}":
        raise ArtifactIntegrityError("artifact uri mismatch")
    sha = decoded.get("sha256", "")
    if not isinstance(sha, str) or not _SHA256_RE.fullmatch(sha):
        raise ArtifactIntegrityError("artifact metadata missing or malformed sha256")
    session_id = decoded.get("sessionId", "")
    if expected_session and session_id != expected_session:
        raise ArtifactIntegrityError("artifact session_id mismatch")
    if "size" not in decoded:
        raise ArtifactIntegrityError("artifact metadata missing size")
    size = decoded["size"]
    if not isinstance(size, int) or isinstance(size, bool) or size < 0:
        raise ArtifactIntegrityError("artifact metadata has invalid size")
    return ArtifactMeta(
        id=art_id,
        session_id=str(session_id),
        name=str(decoded.get("name", "")),
        mime_type=str(decoded.get("mimeType", "")),
        size=size,
        sha256=sha.lower(),
        raw=dict(decoded),
    )


def _parse_meta(
    doc: Any,
    *,
    expected_session: str = "",
    expected_id: str = "",
) -> ArtifactMeta:
    if not isinstance(doc, dict):
        raise ArtifactError("artifact metadata must be a JSON object")
    try:
        decoded = decode_message(doc, "ArtifactMetaView")
    except ValueError as exc:
        raise ArtifactError("invalid artifact metadata") from exc
    return _validate_meta(decoded, expected_session=expected_session, expected_id=expected_id)


def _parse_meta_list(doc: Any, *, expected_session: str = "") -> list[ArtifactMeta]:
    if not isinstance(doc, dict):
        raise ArtifactError("artifact list must be a JSON object")
    try:
        decoded = decode_message(doc, "ListArtifactsResponse")
    except ValueError as exc:
        raise ArtifactError("invalid artifact list response") from exc
    return [_validate_meta(item, expected_session=expected_session) for item in decoded.get("artifacts", [])]


def _verify_upload_meta(doc: Any, *, session_id: str, data: bytes) -> ArtifactMeta:
    meta = _parse_meta(doc, expected_session=session_id)
    sent_sha = hashlib.sha256(data).hexdigest()
    if meta.size != len(data) or meta.sha256.lower() != sent_sha:
        raise ArtifactIntegrityError("artifact upload metadata mismatch")
    return meta


def _verify_download(
    artifact_id: str,
    raw: bytes,
    headers: Any,
    *,
    session_id: str = "",
    expected_sha256: str = "",
    max_download_bytes: int,
) -> ArtifactDownload:
    if len(raw) > max_download_bytes:
        raise ArtifactError("artifact exceeds max_download_bytes")
    content_length = headers.get("Content-Length")
    if content_length is not None:
        try:
            if int(content_length) != len(raw):
                raise ArtifactIntegrityError("artifact content-length mismatch")
        except ValueError as exc:
            raise ArtifactIntegrityError("invalid Content-Length header") from exc
    header_session = str(headers.get("X-Yanshi-Session", "")).strip()
    if session_id and header_session != session_id:
        raise ArtifactIntegrityError("artifact X-Yanshi-Session mismatch")
    header_sha = str(headers.get("X-Yanshi-Artifact-SHA256", "")).strip().lower()
    if not _SHA256_RE.fullmatch(header_sha):
        raise ArtifactIntegrityError("missing or malformed X-Yanshi-Artifact-SHA256 header")
    actual_sha = hashlib.sha256(raw).hexdigest()
    if actual_sha != header_sha:
        raise ArtifactIntegrityError("artifact content sha256 mismatch")
    if expected_sha256:
        want_sha = expected_sha256.strip().lower()
        if not _SHA256_RE.fullmatch(want_sha) or actual_sha != want_sha:
            raise ArtifactIntegrityError("artifact sha256 does not match caller expectation")
    raw_name = str(headers.get("X-Yanshi-Artifact-Name", ""))
    mime_type = str(headers.get("Content-Type", "application/octet-stream"))
    return ArtifactDownload(
        id=artifact_id,
        name=urllib.parse.unquote(raw_name),
        mime_type=mime_type,
        sha256=actual_sha,
        data=raw,
    )


class ArtifactClient:
    """Uploads, lists, inspects, and downloads verified artifacts from a Yanshi gateway."""

    def __init__(
        self,
        gateway_url: str,
        *,
        token: str = "",
        token_source: Callable[[], str] | None = None,
        timeout: float = 30.0,
        max_download_bytes: int = 64 << 20,
    ) -> None:
        parsed = urllib.parse.urlparse(gateway_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("gateway_url must be an http(s) URL without userinfo")
        self._base = gateway_url.rstrip("/")
        self._token = token
        self._token_source = token_source
        self._timeout = float(timeout)
        self._max_download_bytes = int(max_download_bytes)

    def _resolve_token(self, token: str | None) -> str:
        if token is not None:
            if not isinstance(token, str) or not token.strip():
                raise ArtifactError("artifact credentials unavailable")
            return token
        if self._token_source is not None:
            try:
                resolved = self._token_source()
            except Exception as exc:
                raise ArtifactError("artifact credentials unavailable") from exc
            if not isinstance(resolved, str) or not resolved.strip():
                raise ArtifactError("artifact credentials unavailable")
            return resolved
        if not isinstance(self._token, str) or (self._token != "" and not self._token.strip()):
            raise ArtifactError("artifact credentials unavailable")
        return self._token

    def _headers(self, *, token: str | None = None, content_type: str = "", traceparent: str = "") -> dict[str, str]:
        headers: dict[str, str] = {}
        auth_tok = self._resolve_token(token)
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
                status = int(getattr(resp, "status", 201))
                raw = read_bounded(resp, 1 << 20)
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact upload failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact upload failed") from exc
        if status not in (200, 201):
            raise ArtifactError(f"artifact upload returned unexpected HTTP {status}")
        try:
            doc = load_json(raw)
        except Exception as exc:
            raise ArtifactError("invalid artifact upload response JSON") from exc
        return _verify_upload_meta(doc, session_id=session_id, data=data)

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
                status = int(getattr(resp, "status", 200))
                raw = read_bounded(resp, 4 << 20)
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact list failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact list failed") from exc
        if status != 200:
            raise ArtifactError(f"artifact list returned unexpected HTTP {status}")
        try:
            doc = load_json(raw)
        except Exception as exc:
            raise ArtifactError("invalid artifact list response JSON") from exc
        return _parse_meta_list(doc, expected_session=session_id)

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
                status = int(getattr(resp, "status", 200))
                raw = read_bounded(resp, 1 << 20)
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise ArtifactError(f"artifact stat failed with HTTP {code}") from exc
        except ArtifactError:
            raise
        except Exception as exc:
            raise ArtifactError("artifact stat failed") from exc
        if status != 200:
            raise ArtifactError(f"artifact stat returned unexpected HTTP {status}")
        try:
            doc = load_json(raw)
        except Exception as exc:
            raise ArtifactError("invalid artifact metadata JSON") from exc
        return _parse_meta(doc, expected_id=artifact_id)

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
                status = int(getattr(resp, "status", 200))
                raw = read_bounded(resp, self._max_download_bytes)
                resp_headers = resp.headers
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
        if status != 200:
            raise ArtifactError(f"artifact download returned unexpected HTTP {status}")
        return _verify_download(
            artifact_id,
            raw,
            resp_headers,
            session_id=session_id,
            expected_sha256=expected_sha256,
            max_download_bytes=self._max_download_bytes,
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
