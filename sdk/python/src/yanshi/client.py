"""Zero-dependency HTTP control-plane client for Yanshi v1."""

from __future__ import annotations

import asyncio
import base64
import json
import re
import secrets
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, AsyncIterator, Callable

from .wire import decode_message, load_json
from .wire_schema import MESSAGES

MAX_BODY_BYTES = 8 * 1024 * 1024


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
    return (bool(code) and isinstance(error, KernelStatusError) and error.code == code
            and (not reason or error.reason == reason))


def _status_error(exc: urllib.error.HTTPError, limit: int) -> KernelStatusError:
    result = KernelStatusError(exc.code)
    try:
        raw = exc.read(limit + 1)
        if len(raw) <= limit:
            body = decode_message(load_json(raw), "ErrorResponse")
            if re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", body.get("code", "")):
                result.code = body["code"]
                if re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", body.get("reason", "")):
                    result.reason = body["reason"]
    except Exception:
        # 错误体缺失或损坏时只保留 HTTP 状态，禁止回显正文。
        pass
    finally:
        exc.close()
    return result


class KernelTransportError(KernelError):
    """Raised when the gateway cannot be reached, redirects, or returns an invalid payload."""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        raise KernelTransportError(f"redirects are not allowed (HTTP {code})")


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def _with_query(path: str, params: dict[str, Any]) -> str:
    filtered = {k: str(v) for k, v in params.items() if v is not None and v != ""}
    if not filtered:
        return path
    return f"{path}?{urllib.parse.urlencode(filtered)}"


def _session_path(session_id: str) -> str:
    if not session_id or not session_id.strip():
        raise ValueError("session_id is required")
    return f"/v1/sessions/{urllib.parse.quote(session_id, safe='')}"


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
        max_body_bytes: int = MAX_BODY_BYTES,
    ) -> None:
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("base_url must be an http(s) URL without userinfo")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.token_source = token_source
        self.timeout = float(timeout)
        self.max_body_bytes = int(max_body_bytes)

    def _headers(self, *, content_type: str = "", accept: str = "", extra: dict[str, str] | None = None) -> dict[str, str]:
        headers: dict[str, str] = {}
        tok = self.token_source() if self.token_source is not None else self.token
        if self.token_source is not None and (not tok or not tok.strip()):
            raise KernelTransportError("kernel credentials unavailable")
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        if content_type:
            headers["Content-Type"] = content_type
        if accept:
            headers["Accept"] = accept
        if extra:
            headers.update(extra)
        return headers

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
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=self._headers(content_type=content_type, accept="application/json" if expect_json else ""),
            method=method,
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                status = int(getattr(resp, "status", 200))
                raw = resp.read(self.max_body_bytes + 1)
        except urllib.error.HTTPError as exc:
            raise _status_error(exc, min(4096, self.max_body_bytes)) from None
        except KernelError:
            raise
        except Exception as exc:
            raise KernelTransportError("kernel transport failed") from exc
        if status not in statuses:
            if 200 <= status < 300:
                raise KernelTransportError("unexpected kernel response status")
            raise KernelStatusError(status)
        if len(raw) > self.max_body_bytes:
            raise KernelTransportError("kernel response exceeded maximum size")
        if not expect_json:
            if raw:
                raise KernelTransportError("expected empty kernel response body")
            return None
        try:
            return load_json(raw)
        except Exception as exc:
            raise KernelTransportError("invalid kernel JSON response") from exc

    # --- Targets ---

    def list_targets(self, business_line: str = "") -> list[dict[str, Any]]:
        doc = self._request_json("GET", _with_query("/v1/targets", {"business_line": business_line}))
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid targets response")
        targets = doc.get("targets", [])
        if not isinstance(targets, list):
            raise KernelTransportError("invalid targets response")
        out: list[dict[str, Any]] = []
        for target in targets:
            if not isinstance(target, dict):
                raise KernelTransportError("invalid target")
            out.append(decode_message(target, "TargetView"))
        return out

    async def alist_targets(self, business_line: str = "") -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.list_targets, business_line)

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
        doc = self._request_json("POST", "/v1/sessions", body=payload, statuses=(200, 201))
        sid = doc.get("sessionId") if isinstance(doc, dict) else None
        if not isinstance(sid, str) or not sid.strip():
            raise KernelTransportError("invalid create_session response")
        return sid

    async def acreate_session(self, **kwargs: Any) -> str:
        return await asyncio.to_thread(self.create_session, **kwargs)

    def get_session(self, session_id: str) -> dict[str, Any]:
        doc = self._request_json("GET", _session_path(session_id))
        if not isinstance(doc, dict) or not doc.get("sessionId"):
            raise KernelTransportError("invalid get_session response")
        return decode_message(doc, "GetSessionResponse")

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
        sessions = doc.get("sessions", [])
        if not isinstance(sessions, list):
            raise KernelTransportError("invalid list_sessions response")
        out = dict(doc)
        out["sessions"] = sessions
        return out

    async def alist_sessions(self, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.list_sessions, **kwargs)

    def close_session(self, session_id: str, reason: str = "") -> None:
        body = {"reason": reason} if reason else None
        self._request_json("POST", f"{_session_path(session_id)}/close", body=body, statuses=(204,), expect_json=False)

    async def aclose_session(self, session_id: str, reason: str = "") -> None:
        await asyncio.to_thread(self.close_session, session_id, reason)

    def delete_session(self, session_id: str, *, erasure: bool = False) -> None:
        path = f"{_session_path(session_id)}?reason=erasure" if erasure else _session_path(session_id)
        self._request_json("DELETE", path, statuses=(202,), expect_json=False)

    async def adelete_session(self, session_id: str, *, erasure: bool = False) -> None:
        await asyncio.to_thread(self.delete_session, session_id, erasure=erasure)

    def get_session_deletion(self, session_id: str, *, business_line: str = "") -> dict[str, Any]:
        path = _with_query(f"{_session_path(session_id)}/deletion", {"business_line": business_line})
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict) or not doc.get("requestedAt"):
            raise KernelTransportError("invalid get_session_deletion response")
        return doc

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
                if (status["inputId"] != input_id or not status["execId"] or not status["eventId"]
                        or not 0 < status["acceptedSeq"] <= status["asOfSeq"]):
                    raise ValueError
                if status["calls"].keys() != MESSAGES["InputCallEvidence"].keys():
                    raise ValueError
                since = status.get("sinceAcceptance")
                if since is not None and (since.keys() != MESSAGES["InputAcceptanceEvidence"].keys()
                                          or since["calls"].keys() != MESSAGES["InputCallEvidence"].keys()):
                    raise ValueError
            elif doc.keys() != miss_keys:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise KernelTransportError("invalid input status response") from None
        return doc

    async def aget_input_status(self, session_id: str, input_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_input_status, session_id, input_id)

    def input_status(self, session_id: str, input_id: str) -> dict[str, Any]:
        """Look up acceptance through asOfSeq. An in-flight input may arrive later."""
        return self.get_input_status(session_id, input_id)

    async def ainput_status(self, session_id: str, input_id: str) -> dict[str, Any]:
        """Asynchronously look up input acceptance evidence."""
        return await asyncio.to_thread(self.input_status, session_id, input_id)

    def submit_input(
        self,
        session_id: str,
        *,
        text: str = "",
        input_id: str = "",
        content: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if text:
            payload["text"] = text
        if input_id:
            payload["inputId"] = input_id
        if content:
            payload["content"] = content
        doc = self._request_json("POST", f"{_session_path(session_id)}/inputs", body=payload, statuses=(202,))
        if not isinstance(doc, dict) or not isinstance(doc.get("execId"), str) or not doc["execId"].strip():
            raise KernelTransportError("invalid submit_input response")
        return doc

    async def asubmit_input(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.submit_input, session_id, **kwargs)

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

    # --- Events & SSE ---

    def list_events(
        self,
        session_id: str,
        *,
        after: int = 0,
        limit: int = 0,
        exclude_superseded: bool = False,
    ) -> dict[str, Any]:
        path = _with_query(
            f"{_session_path(session_id)}/events",
            {
                "after": after if after > 0 else "",
                "limit": limit if limit > 0 else "",
                "exclude_superseded": "true" if exclude_superseded else "",
            },
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid list_events response")
        events = doc.get("events", [])
        if not isinstance(events, list):
            raise KernelTransportError("invalid list_events response")
        out = decode_message(doc, "ListEventsResponse")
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
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream SSE frames from ``GET /v1/sessions/{id}/stream``."""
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
            loop.call_soon_threadsafe(queue.put_nowait, (kind, value))

        def reader() -> None:
            cur_id = ""
            cur_event = "message"
            cur_data: list[str] = []
            cur_bytes = 0
            try:
                with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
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
                        line = raw_line.decode("utf-8").rstrip("\r\n")
                        if not line:
                            if cur_data:
                                raw_data = "\n".join(cur_data)
                                try:
                                    parsed: Any = json.loads(raw_data)
                                except Exception as exc:
                                    raise KernelTransportError("invalid stream event json") from exc
                                emit("event", {"id": cur_id, "event": cur_event, "data": parsed})
                                cur_id = ""
                                cur_event = "message"
                                cur_data = []
                                cur_bytes = 0
                            continue
                        if line.startswith(":"):
                            continue
                        if line.startswith("id:"):
                            cur_id = line[3:].lstrip(" ")
                        elif line.startswith("event:"):
                            cur_event = line[6:].lstrip(" ")
                        elif line.startswith("data:"):
                            piece = line[5:].lstrip(" ")
                            cur_bytes += len(piece.encode("utf-8"))
                            if cur_bytes > self.max_body_bytes:
                                raise KernelTransportError("stream event exceeds max_body_bytes")
                            cur_data.append(piece)
            except urllib.error.HTTPError as exc:
                error = _status_error(exc, min(4096, self.max_body_bytes))
                if not stop.is_set():
                    emit("error", error)
            except Exception as exc:
                if not stop.is_set():
                    emit("error", exc if isinstance(exc, KernelError) else KernelTransportError("kernel stream failed"))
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

    # --- Approvals, Interactions & Effects ---

    def decide_approval(self, session_id: str, effect_id: str, *, approve: bool) -> None:
        if not effect_id or not effect_id.strip():
            raise ValueError("effect_id is required")
        path = f"{_session_path(session_id)}/approvals/{urllib.parse.quote(effect_id, safe='')}"
        self._request_json("POST", path, body={"approve": bool(approve)}, statuses=(204,), expect_json=False)

    async def adecide_approval(self, session_id: str, effect_id: str, *, approve: bool) -> None:
        await asyncio.to_thread(self.decide_approval, session_id, effect_id, approve=approve)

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
            raw_bytes = response if isinstance(response, (bytes, bytearray)) else json.dumps(response, separators=(",", ":")).encode("utf-8")
            payload["response"] = base64.b64encode(raw_bytes).decode("ascii")
        if response_ref:
            payload["responseRef"] = response_ref
        if response_sha256:
            payload["responseSha256"] = response_sha256
        if data_labels:
            payload["dataLabels"] = list(data_labels)
        path = f"{_session_path(session_id)}/interactions/{urllib.parse.quote(interaction_id, safe='')}/responses"
        doc = self._request_json("POST", path, body=payload)
        if not isinstance(doc, dict) or not doc.get("interactionId"):
            raise KernelTransportError("invalid respond_interaction response")
        return doc

    async def arespond_interaction(self, session_id: str, interaction_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.respond_interaction, session_id, interaction_id, **kwargs)

    def cancel_effect(self, session_id: str, effect_id: str) -> None:
        if not effect_id or not effect_id.strip():
            raise ValueError("effect_id is required")
        path = f"{_session_path(session_id)}/effects/{urllib.parse.quote(effect_id, safe='')}/cancel"
        self._request_json("POST", path, statuses=(204,), expect_json=False)

    async def acancel_effect(self, session_id: str, effect_id: str) -> None:
        await asyncio.to_thread(self.cancel_effect, session_id, effect_id)

    # --- Schedules (one-shot UTC WakeAt) ---

    def create_schedule(
        self,
        session_id: str,
        *,
        input_text: str,
        due_at: str,
        schedule_id: str = "",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"input": input_text, "dueAt": due_at}
        if schedule_id:
            payload["scheduleId"] = schedule_id
        doc = self._request_json("POST", f"{_session_path(session_id)}/schedules", body=payload, statuses=(201,))
        if not isinstance(doc, dict) or not doc.get("scheduleId"):
            raise KernelTransportError("invalid create_schedule response")
        return doc

    async def acreate_schedule(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.create_schedule, session_id, **kwargs)

    def list_schedules(self, session_id: str) -> list[dict[str, Any]]:
        doc = self._request_json("GET", f"{_session_path(session_id)}/schedules")
        if not isinstance(doc, dict):
            raise KernelTransportError("invalid list_schedules response")
        schedules = doc.get("schedules", [])
        if not isinstance(schedules, list):
            raise KernelTransportError("invalid list_schedules response")
        return schedules

    async def alist_schedules(self, session_id: str) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.list_schedules, session_id)

    def cancel_schedule(self, session_id: str, schedule_id: str) -> None:
        if not schedule_id or not schedule_id.strip():
            raise ValueError("schedule_id is required")
        path = f"{_session_path(session_id)}/schedules/{urllib.parse.quote(schedule_id, safe='')}"
        self._request_json("DELETE", path, statuses=(204,), expect_json=False)

    async def acancel_schedule(self, session_id: str, schedule_id: str) -> None:
        await asyncio.to_thread(self.cancel_schedule, session_id, schedule_id)

    # --- Erasure ---

    def delete_end_user(self, business_line: str, end_user: str) -> str:
        path = _with_query(f"/v1/end_users/{urllib.parse.quote(end_user, safe='')}", {"business_line": business_line})
        doc = self._request_json("DELETE", path, statuses=(202,))
        req_id = doc.get("requestId") if isinstance(doc, dict) else None
        if not isinstance(req_id, str) or not req_id.strip():
            raise KernelTransportError("invalid delete_end_user response")
        return req_id

    async def adelete_end_user(self, business_line: str, end_user: str) -> str:
        return await asyncio.to_thread(self.delete_end_user, business_line, end_user)

    def get_deletion(self, business_line: str, request_id: str) -> dict[str, Any]:
        path = _with_query(f"/v1/deletions/{urllib.parse.quote(request_id, safe='')}", {"business_line": business_line})
        doc = self._request_json("GET", path)
        if (
            not isinstance(doc, dict)
            or not request_id
            or doc.get("requestId") != request_id
            or not doc.get("createdAt")
            or "sessions" not in doc
            or "completed" not in doc
            or "done" not in doc
        ):
            raise KernelTransportError("invalid get_deletion response")
        sessions = doc["sessions"]
        completed = doc["completed"]
        done = doc["done"]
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
        return dict(doc)

    async def aget_deletion(self, business_line: str, request_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_deletion, business_line, request_id)
