"""Shared fail-closed HTTP transport helpers for Yanshi Python SDK clients."""

from __future__ import annotations

import re
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

from .wire import load_json

_TAG_RE = re.compile(r"[a-z][a-z0-9_-]{0,63}")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def __init__(self, on_redirect: Callable[[int], Exception] | None = None) -> None:
        super().__init__()
        self._on_redirect = on_redirect

    def redirect_request(
        self,
        req: Any,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> None:
        if self._on_redirect is not None:
            raise self._on_redirect(code)
        return None


def make_no_redirect_opener(
    on_redirect: Callable[[int], Exception] | None = None,
) -> urllib.request.OpenerDirector:
    """Build a urllib opener that refuses all HTTP redirects."""
    return urllib.request.build_opener(_NoRedirectHandler(on_redirect))


def read_bounded(response: Any, limit: int, *, check_length: bool = False) -> bytes:
    """Read at most ``limit`` bytes from a response stream, failing closed on overflow or truncation."""
    raw: bytes = response.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("HTTP response exceeds byte limit")
    if check_length and getattr(response, "length", None) not in (0, None):
        raise ValueError("HTTP response truncated")
    return raw


def decode_error_fields(
    exc: urllib.error.HTTPError,
    limit: int = 4096,
    *,
    strict_tags: bool = False,
) -> tuple[str, str]:
    """Extract safe ``(code, reason)`` fields from an HTTPError body and always close ``exc``."""
    code = ""
    reason = ""
    try:
        raw = exc.read(limit + 1)
        if len(raw) <= limit and raw:
            body = load_json(raw)
            if isinstance(body, dict):
                raw_code = body.get("code")
                raw_reason = body.get("reason")
                if isinstance(raw_code, str) and raw_code:
                    if not strict_tags or _TAG_RE.fullmatch(raw_code):
                        code = raw_code
                        if isinstance(raw_reason, str) and (not strict_tags or _TAG_RE.fullmatch(raw_reason)):
                            reason = raw_reason
                if not code and not strict_tags:
                    err = body.get("error")
                    if isinstance(err, dict) and isinstance(err.get("code"), str) and err["code"]:
                        code = err["code"]
    except Exception:
        pass
    finally:
        exc.close()
    return code, reason
