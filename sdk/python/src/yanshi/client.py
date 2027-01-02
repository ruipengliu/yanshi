"""Zero-dependency HTTP control-plane client for Yanshi v1."""

from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timezone
import json
import re
import secrets
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, AsyncIterator, Callable

from ._http import decode_error_fields, make_no_redirect_opener, read_bounded
from .artifacts import (
    ArtifactDownload,
    ArtifactError,
    ArtifactIntegrityError,
    ArtifactMeta,
    _parse_meta,
    _parse_meta_list,
    _verify_download,
    _verify_upload_meta,
)
from .wire import decode_message, load_json
from .wire_schema import MESSAGES

MAX_BODY_BYTES = 8 * 1024 * 1024
DEFAULT_STREAM_TIMEOUT = 120.0
DEFAULT_MAX_DOWNLOAD_BYTES = 64 << 20
_MAX_UINT64 = (1 << 64) - 1
_POSITIVE_UINT_RE = re.compile(r"^[1-9][0-9]*$")
_NONNEG_UINT_RE = re.compile(r"^[0-9]+$")
_EVENT_PAYLOAD_FIELDS = frozenset(
    name for name, (_, oneof) in MESSAGES["Event"].items() if oneof == "payload"
)


def new_input_id() -> str:
    """Generate an opaque input ID to save before the first submission."""
    return "in_" + secrets.token_hex(16)


class KernelError(RuntimeError):
    """Base error raised by :class:`KernelClient`."""


class KernelStatusError(KernelError):
    """Raised when the gateway rejects a request with an unexpected HTTP status."""

    def __init__(self, status: int, code: str = "", reason: str = "") -> None:
        self.status = status
        self.code = code
        self.reason = reason
        super().__init__(f"kernel HTTP status {status}")


def is_status(error: BaseException, code: str, reason: str = "") -> bool:
    """Match a gateway code and optionally an exact reason, ignoring message text."""
    return (
        bool(code)
        and isinstance(error, KernelStatusError)
        and error.code == code
        and (not reason or error.reason == reason)
    )


def _status_error(exc: urllib.error.HTTPError, limit: int) -> KernelStatusError:
    result = KernelStatusError(exc.code)
    code, reason = decode_error_fields(exc, limit, strict_tags=True)
    if code:
        result.code = code
        result.reason = reason
    return result


class KernelTransportError(KernelError):
    """Raised when the gateway cannot be reached, redirects, or returns an invalid payload."""


_NO_REDIRECT_OPENER = make_no_redirect_opener(
    lambda code: KernelTransportError(f"redirects are not allowed (HTTP {code})")
)


def _with_query(path: str, params: dict[str, Any]) -> str:
    filtered = {k: str(v) for k, v in params.items() if v is not None and v != ""}
    if not filtered:
        return path
    return f"{path}?{urllib.parse.urlencode(filtered)}"


def _session_path(session_id: str) -> str:
    if not session_id or not session_id.strip():
        raise ValueError("session_id is required")
    return f"/v1/sessions/{urllib.parse.quote(session_id, safe='')}"


def _format_rfc3339(value: str | datetime) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    raise ValueError("timestamp must be a datetime or RFC 3339 string")


def _parse_uint64_decimal(value: str, *, allow_zero: bool = False) -> int | None:
    pattern = _NONNEG_UINT_RE if allow_zero else _POSITIVE_UINT_RE
    if not pattern.fullmatch(value):
        return None
    num = int(value)
    if num > _MAX_UINT64 or (not allow_zero and num <= 0):
        return None
    return num


class KernelClient:
    """HTTP client targeting the Yanshi v1 control-plane gateway.

    All requests reject HTTP redirects so bearer tokens never leave the configured origin.
    Response bodies are bounded by ``max_body_bytes`` (default 8 MiB).
    """

    def __init__(
        self,
        base_url: str,
        *,
        token: str = "",
        token_source: Callable[[], str] | None = None,
        timeout: float = 30.0,
        stream_timeout: float | None = DEFAULT_STREAM_TIMEOUT,
        max_body_bytes: int = MAX_BODY_BYTES,
        max_download_bytes: int = DEFAULT_MAX_DOWNLOAD_BYTES,
    ) -> None:
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("base_url must be an http(s) URL without userinfo")
        if stream_timeout is not None:
            stream_timeout = float(stream_timeout)
            if stream_timeout <= 0:
                raise ValueError("stream_timeout must be positive")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.token_source = token_source
        self.timeout = float(timeout)
        self.stream_timeout = stream_timeout
        self.max_body_bytes = int(max_body_bytes)
        self.max_download_bytes = int(max_download_bytes)

    def _auth_token(self) -> str:
        if self.token_source is not None:
            try:
                tok = self.token_source()
            except Exception as exc:
                raise KernelTransportError("kernel credentials unavailable") from exc
            if not isinstance(tok, str) or not tok.strip():
                raise KernelTransportError("kernel credentials unavailable")
            return tok
        if not isinstance(self.token, str) or (self.token != "" and not self.token.strip()):
            raise KernelTransportError("kernel credentials unavailable")
        return self.token

    def _headers(
        self,
        *,
        content_type: str = "",
        accept: str = "",
        extra: dict[str, str] | None = None,
    ) -> dict[str, str]:
        headers: dict[str, str] = {}
        tok = self._auth_token()
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        if content_type:
            headers["Content-Type"] = content_type
        if accept:
            headers["Accept"] = accept
        if extra:
            headers.update(extra)
        return headers

    def _request_raw(
        self,
        method: str,
        path: str,
        *,
        data: bytes | None = None,
        content_type: str = "",
        accept: str = "",
        extra_headers: dict[str, str] | None = None,
        statuses: tuple[int, ...] = (200,),
        max_bytes: int | None = None,
    ) -> tuple[bytes, Any]:
        limit = self.max_body_bytes if max_bytes is None else int(max_bytes)
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=self._headers(content_type=content_type, accept=accept, extra=extra_headers),
            method=method,
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                status = int(getattr(resp, "status", 200))
                raw = read_bounded(resp, limit)
                resp_headers = getattr(resp, "headers", {})
        except urllib.error.HTTPError as exc:
            raise _status_error(exc, min(4096, self.max_body_bytes)) from None
        except KernelError:
            raise
        except ValueError as exc:
            raise KernelTransportError("kernel response exceeded maximum size") from exc
        except Exception as exc:
            raise KernelTransportError("kernel transport failed") from exc
        if status not in statuses:
            if 200 <= status < 300:
                raise KernelTransportError("unexpected kernel response status")
            raise KernelStatusError(status)
        if len(raw) > limit:
            raise KernelTransportError("kernel response exceeded maximum size")
        return raw, resp_headers

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        statuses: tuple[int, ...] = (200,),
        expect_json: bool = True,
    ) -> Any:
        data: bytes | None = None
        content_type = ""
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            content_type = "application/json"
        raw, _ = self._request_raw(
            method,
            path,
            data=data,
            content_type=content_type,
            accept="application/json" if expect_json else "",
            statuses=statuses,
            max_bytes=self.max_body_bytes,
        )
        if not expect_json:
            if raw:
                raise KernelTransportError("expected empty kernel response body")
            return None
        try:
            return load_json(raw)
        except Exception as exc:
            raise KernelTransportError("invalid kernel JSON response") from exc

    # --- Targets & Nodes ---

    def list_targets(self, business_line: str = "") -> list[dict[str, Any]]:
        doc = self._request_json("GET", _with_query("/v1/targets", {"business_line": business_line}))
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid targets response")
        if "targets" in doc and not isinstance(doc["targets"], list):
            raise KernelTransportError("invalid targets response")
        try:
            decoded = decode_message(doc, "ListTargetsResponse")
        except (ValueError, TypeError) as exc:
            raise KernelTransportError("invalid targets response") from exc
        return decoded.get("targets", [])

    async def alist_targets(self, business_line: str = "") -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.list_targets, business_line)

    def list_nodes(self, *, business_line: str = "", end_user: str = "") -> list[dict[str, Any]]:
        path = _with_query(
            "/v1/nodes",
            {"business_line": business_line, "end_user": end_user},
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict) or not set(doc.keys()) <= {"nodes"}:
            raise KernelTransportError("invalid nodes response")
        nodes = doc.get("nodes", [])
        if not isinstance(nodes, list):
            raise KernelTransportError("invalid nodes response")
        out: list[dict[str, Any]] = []
        for node in nodes:
            if not isinstance(node, dict):
                raise KernelTransportError("invalid node")
            try:
                out.append(decode_message(node, "NodeView"))
            except ValueError as exc:
                raise KernelTransportError("invalid node") from exc
        return out

    async def alist_nodes(self, *, business_line: str = "", end_user: str = "") -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            self.list_nodes,
            business_line=business_line,
            end_user=end_user,
        )

    # --- Sessions ---

    def create_session(
        self,
        *,
        target_id: str,
        target_version: str = "",
        business_line: str = "",
        end_user: str = "",
        idempotency_key: str = "",
        hidden_from_list: bool = False,
        delete_at: str | datetime | None = None,
    ) -> str:
        payload: dict[str, Any] = {"targetId": target_id}
        if target_version:
            payload["targetVersion"] = target_version
        if business_line:
            payload["businessLine"] = business_line
        if end_user:
            payload["endUser"] = end_user
        if idempotency_key:
            payload["idempotencyKey"] = idempotency_key
        if hidden_from_list:
            payload["hiddenFromList"] = True
        if delete_at is not None:
            formatted = _format_rfc3339(delete_at)
            if formatted:
                payload["deleteAt"] = formatted
        doc = self._request_json("POST", "/v1/sessions", body=payload, statuses=(200, 201))
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid create_session response")
        try:
            decoded = decode_message(doc, "CreateSessionResponse")
        except (ValueError, TypeError) as exc:
            raise KernelTransportError("invalid create_session response") from exc
        sid = decoded.get("sessionId")
        if not isinstance(sid, str) or not sid.strip():
            raise KernelTransportError("invalid create_session response")
        return sid

    async def acreate_session(
        self,
        *,
        target_id: str,
        target_version: str = "",
        business_line: str = "",
        end_user: str = "",
        idempotency_key: str = "",
        hidden_from_list: bool = False,
        delete_at: str | datetime | None = None,
    ) -> str:
        return await asyncio.to_thread(
            self.create_session,
            target_id=target_id,
            target_version=target_version,
            business_line=business_line,
            end_user=end_user,
            idempotency_key=idempotency_key,
            hidden_from_list=hidden_from_list,
            delete_at=delete_at,
        )

    def get_session(self, session_id: str) -> dict[str, Any]:
        doc = self._request_json("GET", _session_path(session_id))
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid get_session response")
        try:
            decoded = decode_message(doc, "GetSessionResponse")
        except (ValueError, TypeError) as exc:
            raise KernelTransportError("invalid get_session response") from exc
        sid = decoded.get("sessionId")
        if not isinstance(sid, str) or not sid.strip():
            raise KernelTransportError("invalid get_session response")
        return decoded

    async def aget_session(self, session_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_session, session_id)

    def list_sessions(
        self,
        *,
        business_line: str = "",
        end_user: str = "",
        cursor: str = "",
        limit: int = 0,
        order: str = "",
    ) -> dict[str, Any]:
        path = _with_query(
            "/v1/sessions",
            {
                "business_line": business_line,
                "end_user": end_user,
                "cursor": cursor,
                "limit": limit if limit > 0 else "",
                "order": order,
            },
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid list_sessions response")
        if "sessions" in doc and not isinstance(doc["sessions"], list):
            raise KernelTransportError("invalid list_sessions response")
        try:
            out = decode_message(doc, "ListSessionsResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid list_sessions response") from exc
        out.setdefault("sessions", [])
        return out

    async def alist_sessions(self, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.list_sessions, **kwargs)

    def close_session(self, session_id: str, reason: str = "") -> None:
        body = {"reason": reason} if reason else None
        self._request_json(
            "POST",
            f"{_session_path(session_id)}/close",
            body=body,
            statuses=(204,),
            expect_json=False,
        )

    async def aclose_session(self, session_id: str, reason: str = "") -> None:
        await asyncio.to_thread(self.close_session, session_id, reason)

    def delete_session(self, session_id: str) -> None:
        self._request_json("DELETE", _session_path(session_id), statuses=(202,), expect_json=False)

    async def adelete_session(self, session_id: str) -> None:
        await asyncio.to_thread(self.delete_session, session_id)

    def get_session_deletion(self, session_id: str, *, business_line: str = "") -> dict[str, Any]:
        path = _with_query(f"{_session_path(session_id)}/deletion", {"business_line": business_line})
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid get_session_deletion response")
        try:
            out = decode_message(doc, "SessionDeletionResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid get_session_deletion response") from exc
        if not out.get("requestedAt"):
            raise KernelTransportError("invalid get_session_deletion response")
        return out

    async def aget_session_deletion(self, session_id: str, *, business_line: str = "") -> dict[str, Any]:
        return await asyncio.to_thread(self.get_session_deletion, session_id, business_line=business_line)

    # --- Inputs & Executions ---

    def get_input_status(self, session_id: str, input_id: str) -> dict[str, Any]:
        """Return acceptance evidence or a miss through the reported watermark."""
        if not input_id:
            raise ValueError("input_id is required")
        path = _with_query(f"{_session_path(session_id)}/inputs", {"input_id": input_id})
        doc = self._request_json("GET", path)
        try:
            if not isinstance(doc, dict) or None in doc.values():
                raise ValueError
            status = decode_message(doc, "InputStatusResponse")
            miss_keys = {"found", "asOfSeq"}
            if not miss_keys <= doc.keys():
                raise ValueError
            if status["found"]:
                hit_required = MESSAGES["InputStatusResponse"].keys() - {"sinceAcceptance"}
                if not hit_required <= doc.keys():
                    raise ValueError
                if (
                    status["inputId"] != input_id
                    or not status["execId"]
                    or not status["eventId"]
                    or not 0 < status["acceptedSeq"] <= status["asOfSeq"]
                ):
                    raise ValueError
                if status["effects"].keys() != MESSAGES["InputEffectEvidence"].keys():
                    raise ValueError
                since = status.get("sinceAcceptance")
                if since is not None and (
                    since.keys() != MESSAGES["InputAcceptanceEvidence"].keys()
                    or since["effects"].keys() != MESSAGES["InputEffectEvidence"].keys()
                ):
                    raise ValueError
            elif doc.keys() != miss_keys:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise KernelTransportError("invalid input status response") from None
        return doc

    async def aget_input_status(self, session_id: str, input_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_input_status, session_id, input_id)

    def submit_input(
        self,
        session_id: str,
        *,
        text: str = "",
        input_id: str = "",
        content: list[dict[str, Any]] | None = None,
        redo: bool = False,
        expected_exec_id: str = "",
    ) -> dict[str, Any]:
        if not redo and not text and not content:
            raise ValueError("text or content is required unless redo=True")
        payload: dict[str, Any] = {}
        if text:
            payload["text"] = text
        if input_id:
            payload["inputId"] = input_id
        if content:
            payload["content"] = content
        if redo:
            payload["redo"] = True
        if expected_exec_id:
            payload["expectedExecId"] = expected_exec_id
        doc = self._request_json("POST", f"{_session_path(session_id)}/inputs", body=payload, statuses=(202,))
        try:
            decoded = decode_message(doc, "SubmitInputResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid submit_input response") from exc
        if not isinstance(decoded.get("execId"), str) or not decoded["execId"].strip():
            raise KernelTransportError("invalid submit_input response")
        return decoded

    async def asubmit_input(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.submit_input, session_id, **kwargs)

    def redo(
        self,
        session_id: str,
        *,
        expected_exec_id: str = "",
        input_id: str = "",
    ) -> dict[str, Any]:
        """Re-run the latest user turn in ``session_id`` with optional CAS fencing."""
        return self.submit_input(
            session_id,
            redo=True,
            expected_exec_id=expected_exec_id,
            input_id=input_id,
        )

    async def aredo(
        self,
        session_id: str,
        *,
        expected_exec_id: str = "",
        input_id: str = "",
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            self.redo,
            session_id,
            expected_exec_id=expected_exec_id,
            input_id=input_id,
        )

    def submit_text(self, session_id: str, text: str, *, input_id: str | None = None) -> str:
        """Submit once. Supply a saved new_input_id() to query or retry the same text."""
        if input_id == "":
            raise ValueError("input_id must be nonempty")
        return str(self.submit_input(session_id, text=text, input_id=input_id or new_input_id())["execId"])

    async def asubmit_text(self, session_id: str, text: str, *, input_id: str | None = None) -> str:
        """Asynchronously submit text with an optional stable input ID."""
        return await asyncio.to_thread(self.submit_text, session_id, text, input_id=input_id)

    def interrupt_execution(self, session_id: str, exec_id: str) -> None:
        if not exec_id or not exec_id.strip():
            raise ValueError("exec_id is required")
        path = f"{_session_path(session_id)}/executions/{urllib.parse.quote(exec_id, safe='')}/interrupt"
        self._request_json("POST", path, statuses=(204,), expect_json=False)

    async def ainterrupt_execution(self, session_id: str, exec_id: str) -> None:
        await asyncio.to_thread(self.interrupt_execution, session_id, exec_id)

    # --- Artifacts ---

    def upload_artifact(
        self,
        session_id: str,
        name: str,
        data: bytes,
        *,
        mime_type: str = "application/octet-stream",
        traceparent: str = "",
    ) -> ArtifactMeta:
        """Upload raw bytes as an immutable artifact bound to ``session_id``."""
        if not session_id or not session_id.strip() or not name:
            raise ValueError("session_id and name are required")
        path = _with_query(f"{_session_path(session_id)}/artifacts", {"name": name})
        extra = {"traceparent": traceparent} if traceparent else None
        raw, _ = self._request_raw(
            "POST",
            path,
            data=data,
            content_type=mime_type,
            accept="application/json",
            extra_headers=extra,
            statuses=(200, 201),
            max_bytes=min(1 << 20, self.max_body_bytes),
        )
        try:
            doc = load_json(raw)
        except Exception as exc:
            raise KernelTransportError("invalid artifact upload JSON response") from exc
        try:
            return _verify_upload_meta(doc, session_id=session_id, data=data)
        except ArtifactIntegrityError:
            raise
        except ArtifactError as exc:
            raise KernelTransportError("invalid artifact upload response") from exc

    async def aupload_artifact(
        self,
        session_id: str,
        name: str,
        data: bytes,
        *,
        mime_type: str = "application/octet-stream",
        traceparent: str = "",
    ) -> ArtifactMeta:
        return await asyncio.to_thread(
            self.upload_artifact,
            session_id,
            name,
            data,
            mime_type=mime_type,
            traceparent=traceparent,
        )

    def list_artifacts(self, session_id: str, *, traceparent: str = "") -> list[ArtifactMeta]:
        """List verified artifacts belonging to ``session_id``."""
        path = f"{_session_path(session_id)}/artifacts"
        extra = {"traceparent": traceparent} if traceparent else None
        raw, _ = self._request_raw(
            "GET",
            path,
            accept="application/json",
            extra_headers=extra,
            statuses=(200,),
            max_bytes=min(4 << 20, self.max_body_bytes),
        )
        try:
            doc = load_json(raw)
        except Exception as exc:
            raise KernelTransportError("invalid artifact list JSON response") from exc
        try:
            return _parse_meta_list(doc, expected_session=session_id)
        except ArtifactIntegrityError:
            raise
        except ArtifactError as exc:
            raise KernelTransportError("invalid artifact list response") from exc

    async def alist_artifacts(self, session_id: str, *, traceparent: str = "") -> list[ArtifactMeta]:
        return await asyncio.to_thread(self.list_artifacts, session_id, traceparent=traceparent)

    def get_artifact_meta(self, artifact_id: str, *, traceparent: str = "") -> ArtifactMeta:
        """Fetch verified metadata for ``artifact_id`` without downloading content."""
        artifact_id = artifact_id.removeprefix("artifact://")
        if not artifact_id:
            raise ValueError("artifact_id is required")
        path = f"/v1/artifacts/{urllib.parse.quote(artifact_id, safe='')}/meta"
        extra = {"traceparent": traceparent} if traceparent else None
        raw, _ = self._request_raw(
            "GET",
            path,
            accept="application/json",
            extra_headers=extra,
            statuses=(200,),
            max_bytes=min(1 << 20, self.max_body_bytes),
        )
        try:
            doc = load_json(raw)
        except Exception as exc:
            raise KernelTransportError("invalid artifact metadata JSON response") from exc
        try:
            return _parse_meta(doc, expected_id=artifact_id)
        except ArtifactIntegrityError:
            raise
        except ArtifactError as exc:
            raise KernelTransportError("invalid artifact metadata response") from exc

    async def aget_artifact_meta(self, artifact_id: str, *, traceparent: str = "") -> ArtifactMeta:
        return await asyncio.to_thread(self.get_artifact_meta, artifact_id, traceparent=traceparent)

    def download_artifact(
        self,
        artifact_id: str,
        *,
        session_id: str = "",
        expected_sha256: str = "",
        traceparent: str = "",
    ) -> ArtifactDownload:
        """Download artifact bytes and fail closed on missing or mismatched SHA-256."""
        artifact_id = artifact_id.removeprefix("artifact://")
        if not artifact_id:
            raise ValueError("artifact_id is required")
        path = f"/v1/artifacts/{urllib.parse.quote(artifact_id, safe='')}"
        extra: dict[str, str] = {"Accept-Encoding": "identity"}
        if session_id:
            extra["X-Yanshi-Session"] = session_id
        if traceparent:
            extra["traceparent"] = traceparent
        raw, resp_headers = self._request_raw(
            "GET",
            path,
            extra_headers=extra,
            statuses=(200,),
            max_bytes=self.max_download_bytes,
        )
        try:
            return _verify_download(
                artifact_id,
                raw,
                resp_headers,
                session_id=session_id,
                expected_sha256=expected_sha256,
                max_download_bytes=self.max_download_bytes,
            )
        except ArtifactIntegrityError:
            raise
        except ArtifactError as exc:
            raise KernelTransportError("artifact download failed") from exc

    async def adownload_artifact(
        self,
        artifact_id: str,
        *,
        session_id: str = "",
        expected_sha256: str = "",
        traceparent: str = "",
    ) -> ArtifactDownload:
        return await asyncio.to_thread(
            self.download_artifact,
            artifact_id,
            session_id=session_id,
            expected_sha256=expected_sha256,
            traceparent=traceparent,
        )

    # --- Events & SSE ---

    def list_events(
        self,
        session_id: str,
        *,
        after: int = 0,
        limit: int = 0,
        exclude_superseded: bool = False,
        event_view: str = "",
        audit_through: int = 0,
    ) -> dict[str, Any]:
        if (
            isinstance(after, bool)
            or after < 0
            or isinstance(limit, bool)
            or limit < 0
            or isinstance(audit_through, bool)
            or audit_through < 0
        ):
            raise ValueError("after, limit, and audit_through must be non-negative integers")
        path = _with_query(
            f"{_session_path(session_id)}/events",
            {
                "after": after if after > 0 else "",
                "limit": limit if limit > 0 else "",
                "exclude_superseded": "true" if exclude_superseded else "",
                "event_view": event_view,
                "audit_through": audit_through if audit_through > 0 else "",
            },
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid list_events response")
        events = doc.get("events", [])
        if not isinstance(events, list):
            raise KernelTransportError("invalid list_events response")
        try:
            out = decode_message(doc, "ListEventsResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid list_events response") from exc
        out.setdefault("events", [])
        return out

    async def alist_events(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.list_events, session_id, **kwargs)

    async def astream_events(
        self,
        session_id: str,
        *,
        after: int = 0,
        last_event_id: str = "",
        event_view: str = "",
        stream_timeout: float | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream strictly validated SSE frames from ``GET /v1/sessions/{id}/stream``."""
        if isinstance(after, bool) or not isinstance(after, int) or after < 0 or after > _MAX_UINT64:
            raise ValueError("after must be a non-negative uint64")
        last_seq = int(after)
        if last_event_id:
            parsed_last_id = _parse_uint64_decimal(last_event_id, allow_zero=False)
            if parsed_last_id is None:
                raise ValueError("last_event_id must be a positive uint64 decimal string")
            if parsed_last_id > last_seq:
                last_seq = parsed_last_id
        effective_timeout = self.stream_timeout if stream_timeout is None else float(stream_timeout)
        if effective_timeout is not None and effective_timeout <= 0:
            raise ValueError("stream_timeout must be positive")

        path = _with_query(
            f"{_session_path(session_id)}/stream",
            {
                "after": after if after > 0 else "",
                "event_view": event_view,
            },
        )
        extra = {"Last-Event-ID": last_event_id} if last_event_id else None
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            headers=self._headers(accept="text/event-stream", extra=extra),
            method="GET",
        )
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        stop = threading.Event()
        holder: dict[str, Any] = {}

        def emit(kind: str, value: Any) -> None:
            try:
                loop.call_soon_threadsafe(queue.put_nowait, (kind, value))
            except RuntimeError:
                pass

        def reader() -> None:
            nonlocal last_seq
            has_id = False
            cur_id = ""
            has_event = False
            cur_event = ""
            cur_data: list[str] = []
            frame_bytes = 0
            open_kwargs: dict[str, Any] = {}
            if effective_timeout is not None:
                open_kwargs["timeout"] = effective_timeout
            try:
                with _NO_REDIRECT_OPENER.open(req, **open_kwargs) as resp:  # noqa: S310
                    holder["resp"] = resp
                    ctype = str(resp.headers.get("Content-Type", "")).split(";", 1)[0].strip().lower()
                    if ctype != "text/event-stream":
                        raise KernelTransportError("unexpected stream content-type")
                    while not stop.is_set():
                        raw_line = resp.readline(self.max_body_bytes + 1)
                        if not raw_line:
                            break
                        if len(raw_line) > self.max_body_bytes:
                            raise KernelTransportError("stream event exceeds max_body_bytes")
                        frame_bytes += len(raw_line)
                        if frame_bytes > self.max_body_bytes:
                            raise KernelTransportError("stream event exceeds max_body_bytes")
                        if not raw_line.endswith(b"\n"):
                            if not stop.is_set():
                                raise KernelTransportError("truncated SSE frame")
                            break
                        try:
                            line = raw_line[:-1].decode("utf-8")
                        except UnicodeDecodeError as exc:
                            raise KernelTransportError("invalid stream utf-8") from exc
                        if line.endswith("\r"):
                            line = line[:-1]
                        if not line:
                            if not has_event and not has_id and not cur_data:
                                frame_bytes = 0
                                continue
                            if not cur_data:
                                raise KernelTransportError("invalid SSE frame: missing data")
                            if not has_event:
                                raise KernelTransportError("invalid SSE event type")
                            raw_data = "\n".join(cur_data)
                            try:
                                parsed: Any = load_json(raw_data.encode("utf-8"))
                            except Exception as exc:
                                raise KernelTransportError("invalid stream event json") from exc
                            if not isinstance(parsed, dict):
                                raise KernelTransportError("invalid stream event json")

                            if cur_event == "event":
                                frame_id = _parse_uint64_decimal(cur_id, allow_zero=False) if has_id else None
                                if frame_id is None:
                                    raise KernelTransportError("invalid SSE event id")
                                try:
                                    ev = decode_message(parsed, "Event")
                                except ValueError as exc:
                                    raise KernelTransportError("invalid SSE event payload") from exc
                                if (
                                    ev.get("sessionId") != session_id
                                    or ev.get("seq") != frame_id
                                    or ev["seq"] <= last_seq
                                    or not any(k in ev for k in _EVENT_PAYLOAD_FIELDS)
                                ):
                                    raise KernelTransportError("invalid SSE event invariant")
                                last_seq = ev["seq"]
                                emit("event", {"id": cur_id, "event": "event", "data": ev})
                            elif cur_event == "delta":
                                if has_id:
                                    raise KernelTransportError("SSE delta must not carry id")
                                try:
                                    delta = decode_message(parsed, "LiveDelta")
                                except ValueError as exc:
                                    raise KernelTransportError("invalid SSE delta payload") from exc
                                if delta.get("sessionId") != session_id or not delta.get("execId"):
                                    raise KernelTransportError("invalid SSE delta payload")
                                emit("event", {"id": "", "event": "delta", "data": delta})
                            elif cur_event == "stream_cancelled":
                                if has_id:
                                    raise KernelTransportError("SSE stream_cancelled must not carry id")
                                try:
                                    cancel = decode_message(parsed, "StreamCancelled")
                                except ValueError as exc:
                                    raise KernelTransportError("invalid SSE stream_cancelled payload") from exc
                                if not cancel.get("streamId") or not cancel.get("cancelId"):
                                    raise KernelTransportError("invalid SSE stream_cancelled payload")
                                emit("event", {"id": "", "event": "stream_cancelled", "data": cancel})
                            elif cur_event in ("token_expired", "session_deleted"):
                                if has_id:
                                    raise KernelTransportError(f"SSE {cur_event} must not carry id")
                                if parsed:
                                    raise KernelTransportError(f"SSE {cur_event} payload must be empty")
                                emit("event", {"id": "", "event": cur_event, "data": parsed})
                                has_id = False
                                cur_id = ""
                                has_event = False
                                cur_event = ""
                                cur_data = []
                                frame_bytes = 0
                                break
                            else:
                                raise KernelTransportError("invalid SSE event type")

                            has_id = False
                            cur_id = ""
                            has_event = False
                            cur_event = ""
                            cur_data = []
                            frame_bytes = 0
                            continue
                        if line.startswith(":"):
                            if not has_event and not has_id and not cur_data:
                                frame_bytes = 0
                            continue
                        if ":" not in line:
                            raise KernelTransportError("invalid SSE field")
                        field_name, raw_val = line.split(":", 1)
                        val = raw_val[1:] if raw_val.startswith(" ") else raw_val
                        if field_name == "id":
                            if has_id:
                                raise KernelTransportError("duplicate SSE id")
                            has_id = True
                            cur_id = val
                        elif field_name == "event":
                            if has_event or not val:
                                raise KernelTransportError("invalid SSE event type")
                            has_event = True
                            cur_event = val
                        elif field_name == "data":
                            cur_data.append(val)
                        elif field_name == "retry":
                            if not _NONNEG_UINT_RE.fullmatch(val):
                                raise KernelTransportError("invalid SSE retry")
                        else:
                            raise KernelTransportError("invalid SSE field")
                    if not stop.is_set() and (has_event or has_id or cur_data):
                        raise KernelTransportError("truncated SSE frame")
            except urllib.error.HTTPError as exc:
                error = _status_error(exc, min(4096, self.max_body_bytes))
                if not stop.is_set():
                    emit("error", error)
            except Exception as exc:
                if not stop.is_set():
                    emit(
                        "error",
                        exc if isinstance(exc, KernelError) else KernelTransportError("kernel stream failed"),
                    )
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
            await asyncio.to_thread(thread.join, 1.0)

    # --- Approvals, Interactions & Effects ---

    def decide_approval(
        self,
        session_id: str,
        effect_id: str,
        *,
        approve: bool,
        by: str = "",
    ) -> None:
        if not effect_id or not effect_id.strip():
            raise ValueError("effect_id is required")
        path = f"{_session_path(session_id)}/approvals/{urllib.parse.quote(effect_id, safe='')}"
        payload: dict[str, Any] = {"approve": bool(approve)}
        if by:
            payload["by"] = by
        self._request_json("POST", path, body=payload, statuses=(204,), expect_json=False)

    async def adecide_approval(
        self,
        session_id: str,
        effect_id: str,
        *,
        approve: bool,
        by: str = "",
    ) -> None:
        await asyncio.to_thread(self.decide_approval, session_id, effect_id, approve=approve, by=by)

    def respond_interaction(
        self,
        session_id: str,
        interaction_id: str,
        *,
        version: int,
        response_id: str,
        response: Any = None,
        response_ref: str = "",
        response_sha256: str = "",
        data_labels: list[str] | None = None,
    ) -> dict[str, Any]:
        if not interaction_id or not interaction_id.strip():
            raise ValueError("interaction_id is required")
        payload: dict[str, Any] = {"version": str(int(version)), "responseId": response_id}
        if response is not None:
            raw_bytes = (
                response
                if isinstance(response, (bytes, bytearray))
                else json.dumps(response, separators=(",", ":")).encode("utf-8")
            )
            payload["response"] = base64.b64encode(raw_bytes).decode("ascii")
        if response_ref:
            payload["responseRef"] = response_ref
        if response_sha256:
            payload["responseSha256"] = response_sha256
        if data_labels:
            payload["dataLabels"] = list(data_labels)
        path = f"{_session_path(session_id)}/interactions/{urllib.parse.quote(interaction_id, safe='')}/responses"
        doc = self._request_json("POST", path, body=payload)
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid respond_interaction response")
        try:
            out = decode_message(doc, "RespondInteractionResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid respond_interaction response") from exc
        if not out.get("interactionId"):
            raise KernelTransportError("invalid respond_interaction response")
        return out

    async def arespond_interaction(self, session_id: str, interaction_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.respond_interaction, session_id, interaction_id, **kwargs)

    def cancel_effect(self, session_id: str, effect_id: str) -> None:
        if not effect_id or not effect_id.strip():
            raise ValueError("effect_id is required")
        path = f"{_session_path(session_id)}/effects/{urllib.parse.quote(effect_id, safe='')}/cancel"
        self._request_json("POST", path, statuses=(204,), expect_json=False)

    async def acancel_effect(self, session_id: str, effect_id: str) -> None:
        await asyncio.to_thread(self.cancel_effect, session_id, effect_id)

    # --- Erasure ---

    def delete_end_user(self, business_line: str, end_user: str) -> str:
        path = _with_query(
            f"/v1/end_users/{urllib.parse.quote(end_user, safe='')}",
            {"business_line": business_line},
        )
        doc = self._request_json("DELETE", path, statuses=(202,))
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid delete_end_user response")
        try:
            out = decode_message(doc, "DeleteEndUserResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid delete_end_user response") from exc
        req_id = out.get("requestId")
        if not isinstance(req_id, str) or not req_id.strip():
            raise KernelTransportError("invalid delete_end_user response")
        return req_id

    async def adelete_end_user(self, business_line: str, end_user: str) -> str:
        return await asyncio.to_thread(self.delete_end_user, business_line, end_user)

    def get_deletion(self, business_line: str, request_id: str) -> dict[str, Any]:
        path = _with_query(
            f"/v1/deletions/{urllib.parse.quote(request_id, safe='')}",
            {"business_line": business_line},
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid get_deletion response")
        try:
            out = decode_message(doc, "DeletionRequestResponse")
        except ValueError as exc:
            raise KernelTransportError("invalid get_deletion response") from exc
        if (
            not request_id
            or out.get("requestId") != request_id
            or not out.get("createdAt")
            or "sessions" not in out
            or "completed" not in out
            or "done" not in out
        ):
            raise KernelTransportError("invalid get_deletion response")
        sessions = out["sessions"]
        completed = out["completed"]
        done = out["done"]
        if (
            not isinstance(sessions, int)
            or isinstance(sessions, bool)
            or not isinstance(completed, int)
            or isinstance(completed, bool)
            or not isinstance(done, bool)
            or completed < 0
            or completed > sessions
            or done != (completed == sessions)
        ):
            raise KernelTransportError("invalid get_deletion response")
        return out

    async def aget_deletion(self, business_line: str, request_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_deletion, business_line, request_id)
