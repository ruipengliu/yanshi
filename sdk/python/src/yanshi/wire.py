"""Strict JSON loader and schema validator for Yanshi v1 wire messages."""

from __future__ import annotations

import base64
import json
import math
import re
from datetime import datetime
from typing import Any

from .wire_schema import ENUMS, MESSAGES


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        key.encode("utf-8")
        if isinstance(value, str):
            value.encode("utf-8")
        if key in out:
            raise ValueError("duplicate JSON field")
        out[key] = value
    return out


def _invalid_number(_: str) -> None:
    raise ValueError("invalid JSON number")


def load_json(body: bytes) -> Any:
    """Parse UTF-8 JSON, rejecting duplicate keys and non-finite numeric constants."""
    return json.loads(body.decode("utf-8"), object_pairs_hook=_object, parse_constant=_invalid_number)


def decode_message(value: Any, name: str) -> dict[str, Any]:
    """Validate a decoded Yanshi v1 message and normalize its fields against the generated wire schema."""
    fields = MESSAGES[name]
    if not isinstance(value, dict):
        raise ValueError("invalid contract message")
    out: dict[str, Any] = {}
    oneofs: set[str] = set()
    for key, item in value.items():
        if not isinstance(key, str):
            raise ValueError("invalid contract field name")
        if key not in fields:
            alternate = re.sub(r"_([a-z])", lambda m: m[1].upper(), key)
            if not all(c.isalnum() or c == "_" for c in key) or key != _snake(alternate):
                raise ValueError("unknown contract field")
            key = alternate
        if key not in fields or key in out:
            raise ValueError("unknown or duplicate contract field")
        kind, oneof = fields[key]
        if item is not None:
            if oneof and oneof in oneofs:
                raise ValueError("multiple fields in contract oneof")
            if oneof:
                oneofs.add(oneof)
            out[key] = _value(item, kind)
        else:
            out[key] = None
    return {key: item for key, item in out.items() if item is not None}


def _snake(key: str) -> str:
    return re.sub(r"[A-Z]", lambda m: "_" + m[0].lower(), key)


def _integer(value: Any, kind: str) -> int:
    signed = kind == "int64"
    if isinstance(value, str) and re.fullmatch(r"-?[0-9]+" if signed else r"[0-9]+", value):
        value = int(value)
    minimum, maximum = (-(2**63), 2**63) if signed else (0, 2**int(kind[4:]))
    if type(value) is not int or not minimum <= value < maximum:
        raise ValueError("invalid contract integer")
    return value


def _decode_base64(value: str) -> bytes:
    return base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)


def _value(value: Any, kind: str) -> Any:
    if kind.startswith("[]") and isinstance(value, list):
        return [_value(item, kind[2:]) for item in value]
    if kind == "map" and isinstance(value, dict) and all(isinstance(v, str) for v in value.values()):
        return value
    if kind == "string" and isinstance(value, str):
        value.encode("utf-8")
        return value
    if kind == "bytes" and isinstance(value, str):
        return base64.b64encode(_decode_base64(value)).decode()
    if kind == "bool" and type(value) is bool:
        return value
    if kind == "float" and type(value) in (int, float) and math.isfinite(value):
        return value
    if kind in ("uint32", "uint64", "int64"):
        return _integer(value, kind)
    if kind in ENUMS:
        values = ENUMS[kind]
        if isinstance(value, str) and value in values:
            return value
        if type(value) is int:
            for item, code in values.items():
                if value == code:
                    return item
    if kind == "Timestamp" and isinstance(value, str):
        if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)", value):
            raise ValueError("invalid timestamp")
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return value
    if kind in MESSAGES:
        return decode_message(value, kind)
    raise ValueError("invalid contract field value")
