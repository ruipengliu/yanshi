"""Zero-dependency HTTP control-plane client for Yanshi v2."""

from __future__ import annotations

import asyncio
import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, AsyncIterator, Callable

MAX_BODY_BYTES = 8 * 1024 * 1024


class KernelError(RuntimeError):
    """Base error raised by :class:`KernelClient`."""


class KernelStatusError(KernelError):
    """Raised when the gateway rejects a request with an unexpected HTTP status."""

    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(f"kernel HTTP status {status}")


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
    return f"/v2/sessions/{urllib.parse.quote(session_id, safe='')}"


class KernelClient:
    """HTTP client targeting the Yanshi v2 control-plane gateway.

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
            code = exc.code
            exc.close()
            raise KernelStatusError(code) from exc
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
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise KernelTransportError("invalid kernel JSON response") from exc

    # --- Targets ---

    def list_targets(self, business_line: str = "") -> list[dict[str, Any]]:
        doc = self._request_json("GET", _with_query("/v2/targets", {"business_line": business_line}))
        targets = doc.get("targets") if isinstance(doc, dict) else None
        if not isinstance(targets, list):
            raise KernelTransportError("invalid targets response")
        return targets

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
        time_zone: str = "",
        hidden_from_list: bool = False,
    ) -> str:
        payload: dict[str, Any] = {"target_id": target_id}
        if target_version:
            payload["target_version"] = target_version
        if business_line:
            payload["business_line"] = business_line
        if end_user:
            payload["end_user"] = end_user
        if idempotency_key:
            payload["idempotency_key"] = idempotency_key
        if time_zone:
            payload["time_zone"] = time_zone
        if hidden_from_list:
            payload["hidden_from_list"] = True
        doc = self._request_json("POST", "/v2/sessions", body=payload, statuses=(200, 201))
        sid = doc.get("session_id") if isinstance(doc, dict) else None
        if not isinstance(sid, str) or not sid.strip():
            raise KernelTransportError("invalid create_session response")
        return sid

    async def acreate_session(self, **kwargs: Any) -> str:
        return await asyncio.to_thread(self.create_session, **kwargs)

    def get_session(self, session_id: str) -> dict[str, Any]:
        doc = self._request_json("GET", _session_path(session_id))
        if not isinstance(doc, dict) or not doc.get("session_id"):
            raise KernelTransportError("invalid get_session response")
        return doc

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
            "/v2/sessions",
            {
                "business_line": business_line,
                "end_user": end_user,
                "cursor": cursor,
                "limit": limit if limit > 0 else "",
                "order": order,
            },
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict) or not isinstance(doc.get("sessions"), list):
            raise KernelTransportError("invalid list_sessions response")
        return doc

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
        if not isinstance(doc, dict) or not doc.get("requested_at"):
            raise KernelTransportError("invalid get_session_deletion response")
        return doc

    async def aget_session_deletion(self, session_id: str, *, business_line: str = "") -> dict[str, Any]:
        return await asyncio.to_thread(self.get_session_deletion, session_id, business_line=business_line)

    # --- Inputs & Executions ---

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
            payload["input_id"] = input_id
        if content:
            payload["content"] = content
        doc = self._request_json("POST", f"{_session_path(session_id)}/inputs", body=payload, statuses=(202,))
        if not isinstance(doc, dict) or not isinstance(doc.get("exec_id"), str) or not doc["exec_id"].strip():
            raise KernelTransportError("invalid submit_input response")
        return doc

    async def asubmit_input(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.submit_input, session_id, **kwargs)

    def submit_text(self, session_id: str, text: str) -> str:
        return str(self.submit_input(session_id, text=text)["exec_id"])

    async def asubmit_text(self, session_id: str, text: str) -> str:
        return await asyncio.to_thread(self.submit_text, session_id, text)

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
        if not isinstance(doc, dict) or not isinstance(doc.get("events"), list):
            raise KernelTransportError("invalid list_events response")
        return doc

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
        """Stream SSE frames from ``GET /v2/sessions/{id}/stream``."""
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
            try:
                with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout) as resp:  # noqa: S310
                    holder["resp"] = resp
                    while not stop.is_set():
                        raw_line = resp.readline()
                        if not raw_line:
                            break
                        line = raw_line.decode("utf-8").rstrip("\r\n")
                        if not line:
                            if cur_data:
                                raw_data = "\n".join(cur_data)
                                parsed: Any = raw_data
                                try:
                                    parsed = json.loads(raw_data)
                                except Exception:
                                    pass
                                emit("event", {"id": cur_id, "event": cur_event, "data": parsed})
                                cur_id = ""
                                cur_event = "message"
                                cur_data = []
                            continue
                        if line.startswith(":"):
                            continue
                        if line.startswith("id:"):
                            cur_id = line[3:].lstrip(" ")
                        elif line.startswith("event:"):
                            cur_event = line[6:].lstrip(" ")
                        elif line.startswith("data:"):
                            cur_data.append(line[5:].lstrip(" "))
            except urllib.error.HTTPError as exc:
                code = exc.code
                exc.close()
                if not stop.is_set():
                    emit("error", KernelStatusError(code))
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
        payload: dict[str, Any] = {"version": int(version), "response_id": response_id}
        if response is not None:
            payload["response"] = response
        if response_ref:
            payload["response_ref"] = response_ref
        if response_sha256:
            payload["response_sha256"] = response_sha256
        if data_labels:
            payload["data_labels"] = list(data_labels)
        path = f"{_session_path(session_id)}/interactions/{urllib.parse.quote(interaction_id, safe='')}/responses"
        doc = self._request_json("POST", path, body=payload)
        if not isinstance(doc, dict) or not doc.get("interaction_id"):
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

    # --- Schedules ---

    def create_schedule(
        self,
        session_id: str,
        *,
        input_text: str,
        schedule_id: str = "",
        at: str = "",
        rrule: str = "",
        time_zone: str = "",
        until: str = "",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"input": input_text}
        if schedule_id:
            payload["schedule_id"] = schedule_id
        if at:
            payload["at"] = at
        if rrule:
            payload["rrule"] = rrule
        if time_zone:
            payload["time_zone"] = time_zone
        if until:
            payload["until"] = until
        doc = self._request_json("POST", f"{_session_path(session_id)}/schedules", body=payload, statuses=(201,))
        if not isinstance(doc, dict) or not doc.get("schedule_id"):
            raise KernelTransportError("invalid create_schedule response")
        return doc

    async def acreate_schedule(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.create_schedule, session_id, **kwargs)

    def list_schedules(self, session_id: str) -> list[dict[str, Any]]:
        doc = self._request_json("GET", f"{_session_path(session_id)}/schedules")
        schedules = doc.get("schedules") if isinstance(doc, dict) else None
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

    # --- Grants, Consents, Tiers, Quota, Usage, Revocations, Erasure ---

    def create_grant(
        self,
        *,
        business_line: str,
        end_user: str,
        to_line: str,
        scopes: list[str],
        expires_at: str | None = None,
    ) -> dict[str, Any]:
        doc = self._request_json(
            "POST",
            "/v2/grants",
            body={
                "business_line": business_line,
                "end_user": end_user,
                "to_line": to_line,
                "scopes": list(scopes),
                "expires_at": expires_at,
            },
            statuses=(201,),
        )
        if not isinstance(doc, dict) or not doc.get("id"):
            raise KernelTransportError("invalid create_grant response")
        return doc

    async def acreate_grant(self, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.create_grant, **kwargs)

    def list_grants(self, business_line: str = "", end_user: str = "") -> list[dict[str, Any]]:
        path = _with_query("/v2/grants", {"business_line": business_line, "end_user": end_user})
        doc = self._request_json("GET", path)
        grants = doc.get("grants") if isinstance(doc, dict) else None
        if not isinstance(grants, list):
            raise KernelTransportError("invalid list_grants response")
        return grants

    async def alist_grants(self, business_line: str = "", end_user: str = "") -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.list_grants, business_line, end_user)

    def revoke_grant(self, grant_id: str, *, business_line: str = "", end_user: str = "") -> None:
        path = _with_query(
            f"/v2/grants/{urllib.parse.quote(grant_id, safe='')}",
            {"business_line": business_line, "end_user": end_user},
        )
        self._request_json("DELETE", path, statuses=(204,), expect_json=False)

    async def arevoke_grant(self, grant_id: str, *, business_line: str = "", end_user: str = "") -> None:
        await asyncio.to_thread(self.revoke_grant, grant_id, business_line=business_line, end_user=end_user)

    def put_consent(self, business_line: str, end_user: str, kind: str) -> dict[str, Any]:
        path = _with_query(
            f"/v2/end_users/{urllib.parse.quote(end_user, safe='')}/consents/{urllib.parse.quote(kind, safe='')}",
            {"business_line": business_line},
        )
        doc = self._request_json("PUT", path)
        if not isinstance(doc, dict) or doc.get("kind") != kind or not doc.get("granted_at"):
            raise KernelTransportError("invalid put_consent response")
        return doc

    async def aput_consent(self, business_line: str, end_user: str, kind: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.put_consent, business_line, end_user, kind)

    def delete_consent(self, business_line: str, end_user: str, kind: str) -> dict[str, Any]:
        path = _with_query(
            f"/v2/end_users/{urllib.parse.quote(end_user, safe='')}/consents/{urllib.parse.quote(kind, safe='')}",
            {"business_line": business_line},
        )
        doc = self._request_json("DELETE", path)
        if not isinstance(doc, dict) or doc.get("kind") != kind or doc.get("granted_at") is not None:
            raise KernelTransportError("invalid delete_consent response")
        return doc

    async def adelete_consent(self, business_line: str, end_user: str, kind: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.delete_consent, business_line, end_user, kind)

    def put_tier(self, business_line: str, end_user: str, tier: str) -> dict[str, Any]:
        path = f"/v2/end_users/{urllib.parse.quote(end_user, safe='')}/tier"
        return dict(self._request_json("PUT", path, body={"business_line": business_line, "tier": tier}))

    async def aput_tier(self, business_line: str, end_user: str, tier: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.put_tier, business_line, end_user, tier)

    def delete_tier(self, business_line: str, end_user: str) -> dict[str, Any]:
        path = _with_query(f"/v2/end_users/{urllib.parse.quote(end_user, safe='')}/tier", {"business_line": business_line})
        return dict(self._request_json("DELETE", path))

    async def adelete_tier(self, business_line: str, end_user: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.delete_tier, business_line, end_user)

    def get_quota(self, business_line: str = "", end_user: str = "") -> list[dict[str, Any]]:
        path = _with_query("/v2/quota", {"business_line": business_line, "end_user": end_user})
        doc = self._request_json("GET", path)
        periods = doc.get("periods") if isinstance(doc, dict) else None
        if not isinstance(periods, list):
            raise KernelTransportError("invalid get_quota response")
        return periods

    async def aget_quota(self, business_line: str = "", end_user: str = "") -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.get_quota, business_line, end_user)

    def get_usage(
        self,
        *,
        business_line: str = "",
        end_user: str = "",
        from_date: str = "",
        to_date: str = "",
        group_by: str = "",
    ) -> dict[str, Any]:
        path = _with_query(
            "/v2/usage",
            {
                "business_line": business_line,
                "end_user": end_user,
                "from": from_date,
                "to": to_date,
                "group_by": group_by,
            },
        )
        doc = self._request_json("GET", path)
        if not isinstance(doc, dict) or not isinstance(doc.get("rows"), list):
            raise KernelTransportError("invalid get_usage response")
        return doc

    async def aget_usage(self, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_usage, **kwargs)

    def revoke_source(
        self,
        *,
        end_user: str,
        kind: str,
        source_id: str,
        min_valid_epoch: int,
        business_line: str = "",
        session_id: str = "",
        reason: str = "",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "end_user": end_user,
            "kind": kind,
            "id": source_id,
            "min_valid_epoch": int(min_valid_epoch),
        }
        if business_line:
            payload["business_line"] = business_line
        if session_id:
            payload["session_id"] = session_id
        if reason:
            payload["reason"] = reason
        doc = self._request_json("POST", "/v2/revocations", body=payload)
        if not isinstance(doc, dict) or not doc.get("kind") or not doc.get("id"):
            raise KernelTransportError("invalid revoke_source response")
        return doc

    async def arevoke_source(self, **kwargs: Any) -> dict[str, Any]:
        return await asyncio.to_thread(self.revoke_source, **kwargs)

    def delete_end_user(self, business_line: str, end_user: str) -> str:
        path = _with_query(f"/v2/end_users/{urllib.parse.quote(end_user, safe='')}", {"business_line": business_line})
        doc = self._request_json("DELETE", path, statuses=(202,))
        req_id = doc.get("request_id") if isinstance(doc, dict) else None
        if not isinstance(req_id, str) or not req_id.strip():
            raise KernelTransportError("invalid delete_end_user response")
        return req_id

    async def adelete_end_user(self, business_line: str, end_user: str) -> str:
        return await asyncio.to_thread(self.delete_end_user, business_line, end_user)

    def get_deletion(self, business_line: str, request_id: str) -> dict[str, Any]:
        path = _with_query(f"/v2/deletions/{urllib.parse.quote(request_id, safe='')}", {"business_line": business_line})
        doc = self._request_json("GET", path)
        if (
            not isinstance(doc, dict)
            or not request_id
            or doc.get("request_id") != request_id
            or not doc.get("created_at")
            or not isinstance(doc.get("sessions"), int)
            or not isinstance(doc.get("completed"), int)
            or not isinstance(doc.get("done"), bool)
        ):
            raise KernelTransportError("invalid get_deletion response")
        return doc

    async def aget_deletion(self, business_line: str, request_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.get_deletion, business_line, request_id)
