"""Zero-dependency proto3 binary wire encoder/decoder driven by wire_schema.py."""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import math
import re
import struct
from typing import Any

from .wire_schema import ENUMS, MESSAGES, WIRE_FIELDS

_VARINT_KINDS = {"bool", "uint32", "uint64", "int64"}
_ENUM_REVERSE: dict[str, dict[int, str]] = {
    name: {num: sym for sym, num in mapping.items()} for name, mapping in ENUMS.items()
}
_STRICT_BINARY_MESSAGES = {
    "ControlledDispatch",
    "BoundCommand",
    "JsonCommand",
    "PrepareResponse",
    "Authorization",
    "ApprovedExecution",
    "ExemptExecution",
    "ExecutionCheckRequest",
    "ExecutionCheckResponse",
    "InboxItem",
}
_MAX_DECODE_DEPTH = 32
_RFC3339_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$"
)


def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            return bytes(out)


def _decode_varint(buf: memoryview, pos: int) -> tuple[int, int]:
    shift = 0
    result = 0
    length = len(buf)
    while True:
        if pos >= length:
            raise ValueError("truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
        if shift > 63:
            raise ValueError("varint overflow")


def _encode_tag(field_no: int, wire_type: int) -> bytes:
    return _encode_varint((field_no << 3) | wire_type)


def _encode_timestamp(value: Any) -> bytes:
    if isinstance(value, (int, float)):
        secs = int(value)
        nanos = int(round((value - secs) * 1_000_000_000))
    elif isinstance(value, str):
        m = _RFC3339_RE.match(value)
        if m:
            base_str, frac_str, tz_str = m.groups()
            dt = datetime.fromisoformat(base_str + ("+00:00" if tz_str == "Z" else tz_str))
            secs = int(dt.timestamp())
            nanos = int(frac_str.ljust(9, "0")) if frac_str else 0
        else:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            secs = int(dt.timestamp())
            nanos = dt.microsecond * 1000
    elif isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        secs = int(dt.timestamp())
        nanos = dt.microsecond * 1000
    else:
        raise TypeError(f"unsupported timestamp value: {type(value)!r}")
    out = bytearray()
    if secs:
        out += _encode_tag(1, 0) + _encode_varint(secs)
    if nanos:
        out += _encode_tag(2, 0) + _encode_varint(nanos)
    return bytes(out)


def _decode_timestamp(data: bytes, *, strict: bool = False) -> str:
    view = memoryview(data)
    pos = 0
    secs = 0
    nanos = 0
    seen: set[int] = set()
    while pos < len(view):
        tag, pos = _decode_varint(view, pos)
        field_no, wire_type = tag >> 3, tag & 0x7
        if field_no in (1, 2) and wire_type == 0:
            if strict and field_no in seen:
                raise ValueError(f"duplicate Timestamp field {field_no}")
            seen.add(field_no)
            val, pos = _decode_varint(view, pos)
            if field_no == 1:
                secs = val - (1 << 64) if val >= (1 << 63) else val
            else:
                nanos = val
                if strict and (nanos < 0 or nanos >= 1_000_000_000):
                    raise ValueError("invalid Timestamp nanos")
        elif strict:
            raise ValueError(f"unknown or invalid Timestamp field {field_no} (wire {wire_type})")
        else:
            pos = _skip_field(view, pos, wire_type)
    dt = datetime.fromtimestamp(secs, tz=timezone.utc)
    if nanos:
        frac = f"{nanos:09d}".rstrip("0")
        return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{frac}Z"
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _encode_single(field_no: int, kind: str, value: Any, *, explicit_presence: bool = False) -> bytes:
    if value is None:
        return b""
    if kind == "string":
        if not value and not explicit_presence:
            return b""
        raw = value.encode("utf-8")
        return _encode_tag(field_no, 2) + _encode_varint(len(raw)) + raw
    if kind == "bytes":
        if isinstance(value, str):
            raw = base64.b64decode(value)
        else:
            raw = bytes(value)
        if not raw and not explicit_presence:
            return b""
        return _encode_tag(field_no, 2) + _encode_varint(len(raw)) + raw
    if kind == "bool":
        if not value:
            if explicit_presence:
                return _encode_tag(field_no, 0) + b"\x00"
            return b""
        return _encode_tag(field_no, 0) + b"\x01"
    if kind in ("uint32", "uint64", "int64"):
        iv = int(value)
        if iv == 0 and not explicit_presence:
            return b""
        return _encode_tag(field_no, 0) + _encode_varint(iv)
    if kind == "float":
        fv = float(value)
        if fv == 0.0 and not explicit_presence:
            return b""
        return _encode_tag(field_no, 5) + struct.pack("<f", fv)
    if kind == "Timestamp":
        raw = _encode_timestamp(value)
        return _encode_tag(field_no, 2) + _encode_varint(len(raw)) + raw
    if kind == "map":
        out = bytearray()
        for k, v in value.items():
            entry = bytearray()
            kb = str(k).encode("utf-8")
            vb = str(v).encode("utf-8")
            if kb:
                entry += _encode_tag(1, 2) + _encode_varint(len(kb)) + kb
            if vb:
                entry += _encode_tag(2, 2) + _encode_varint(len(vb)) + vb
            out += _encode_tag(field_no, 2) + _encode_varint(len(entry)) + entry
        return bytes(out)
    if kind in ENUMS:
        iv = ENUMS[kind][value] if isinstance(value, str) else int(value)
        if iv == 0 and not explicit_presence:
            return b""
        return _encode_tag(field_no, 0) + _encode_varint(iv)
    if kind in WIRE_FIELDS:
        raw = encode_message(kind, value)
        return _encode_tag(field_no, 2) + _encode_varint(len(raw)) + raw
    raise ValueError(f"unsupported proto3 kind: {kind}")


def encode_message(message_name: str, obj: dict[str, Any]) -> bytes:
    """Encode a dict (using proto3 JSON camelCase field names) into proto3 wire bytes."""
    fields = WIRE_FIELDS[message_name]
    out = bytearray()
    for field_no, (json_name, kind, is_list, has_presence) in fields.items():
        if json_name not in obj or obj[json_name] is None:
            continue
        val = obj[json_name]
        if is_list:
            for item in val:
                out += _encode_single(field_no, kind, item)
        else:
            out += _encode_single(field_no, kind, val, explicit_presence=has_presence)
    return bytes(out)


def _skip_field(view: memoryview, pos: int, wire_type: int) -> int:
    if wire_type == 0:
        _, pos = _decode_varint(view, pos)
        return pos
    if wire_type == 1:
        if pos + 8 > len(view):
            raise ValueError("truncated fixed64")
        return pos + 8
    if wire_type == 2:
        size, pos = _decode_varint(view, pos)
        if pos + size > len(view):
            raise ValueError("truncated length-delimited field")
        return pos + size
    if wire_type == 5:
        if pos + 4 > len(view):
            raise ValueError("truncated fixed32")
        return pos + 4
    raise ValueError(f"unsupported wire type {wire_type}")


def decode_message_binary(
    message_name: str,
    data: bytes,
    *,
    strict: bool = False,
    _depth: int = 0,
) -> dict[str, Any]:
    """Decode proto3 wire bytes into a dict keyed by proto3 JSON camelCase names.

    Security-sensitive contract envelopes (e.g. ControlledDispatch, InboxItem,
    ExecutionCheckRequest/Response) automatically enforce strict mode: rejecting
    unknown fields, duplicate scalar fields, conflicting oneofs, duplicate map keys,
    invalid bool/uint32/enum/float values, and excessive nesting depth.
    """
    if _depth > _MAX_DECODE_DEPTH:
        raise ValueError("protobuf nesting depth exceeded")
    strict = strict or (message_name in _STRICT_BINARY_MESSAGES)
    fields = WIRE_FIELDS[message_name]
    msg_meta = MESSAGES.get(message_name, {})
    view = memoryview(data)
    pos = 0
    end = len(view)
    out: dict[str, Any] = {}
    seen_slots: set[str] = set()

    while pos < end:
        tag, pos = _decode_varint(view, pos)
        field_no, wire_type = tag >> 3, tag & 0x7
        spec = fields.get(field_no)
        if spec is None:
            if strict:
                raise ValueError(f"unknown field {field_no} in {message_name}")
            pos = _skip_field(view, pos, wire_type)
            continue
        json_name, kind, is_list, _has_presence = spec
        if strict and not is_list and kind != "map":
            oneof_group = msg_meta.get(json_name, ("", ""))[1]
            slot = f"oneof:{oneof_group}" if oneof_group else json_name
            if slot in seen_slots:
                raise ValueError(f"duplicate field or conflicting oneof {slot} in {message_name}")
            seen_slots.add(slot)

        if wire_type == 0:
            if strict and kind not in _VARINT_KINDS and kind not in ENUMS:
                raise ValueError(f"invalid wire type 0 for {message_name}.{json_name}")
            raw_val, pos = _decode_varint(view, pos)
            val = _convert_varint(kind, raw_val, strict=strict)
            _assign(out, json_name, val, is_list)
        elif wire_type == 5:
            if strict and kind != "float":
                raise ValueError(f"invalid wire type 5 for {message_name}.{json_name}")
            if pos + 4 > end:
                raise ValueError("truncated fixed32")
            (val,) = struct.unpack("<f", view[pos : pos + 4])
            if strict and not math.isfinite(val):
                raise ValueError(f"non-finite float for {message_name}.{json_name}")
            pos += 4
            _assign(out, json_name, val, is_list)
        elif wire_type == 2:
            size, pos = _decode_varint(view, pos)
            if pos + size > end:
                raise ValueError("truncated length-delimited field")
            chunk = bytes(view[pos : pos + size])
            pos += size
            if is_list and (kind in _VARINT_KINDS or kind in ENUMS):
                # Packed repeated varints.
                sub = memoryview(chunk)
                sub_pos = 0
                while sub_pos < len(sub):
                    rv, sub_pos = _decode_varint(sub, sub_pos)
                    _assign(out, json_name, _convert_varint(kind, rv, strict=strict), True)
            elif kind == "string":
                _assign(out, json_name, chunk.decode("utf-8"), is_list)
            elif kind == "bytes":
                _assign(out, json_name, chunk, is_list)
            elif kind == "Timestamp":
                _assign(out, json_name, _decode_timestamp(chunk, strict=strict), is_list)
            elif kind == "map":
                k, v = _decode_map_entry(chunk, strict=strict)
                bucket = out.setdefault(json_name, {})
                if strict and k in bucket:
                    raise ValueError(f"duplicate map key in {message_name}.{json_name}")
                bucket[k] = v
            elif kind in WIRE_FIELDS:
                _assign(
                    out,
                    json_name,
                    decode_message_binary(kind, chunk, strict=strict, _depth=_depth + 1),
                    is_list,
                )
            else:
                raise ValueError(f"unsupported wire kind {kind}")
        else:
            if strict:
                raise ValueError(f"invalid wire type {wire_type} for {message_name}.{json_name}")
            pos = _skip_field(view, pos, wire_type)
    return out


def _convert_varint(kind: str, val: int, *, strict: bool = False) -> Any:
    if kind == "bool":
        if strict and val > 1:
            raise ValueError("invalid boolean varint")
        return val != 0
    if kind == "uint32":
        if strict and val > 0xFFFFFFFF:
            raise ValueError("uint32 out of range")
        return val
    if kind == "int64":
        return val - (1 << 64) if val >= (1 << 63) else val
    if kind in _ENUM_REVERSE:
        sym = _ENUM_REVERSE[kind].get(val)
        if sym is None:
            if strict:
                raise ValueError(f"unknown enum value {val} for {kind}")
            return val
        return sym
    return val


def _assign(out: dict[str, Any], key: str, value: Any, is_list: bool) -> None:
    if is_list:
        out.setdefault(key, []).append(value)
    else:
        out[key] = value


def _decode_map_entry(chunk: bytes, *, strict: bool = False) -> tuple[str, str]:
    view = memoryview(chunk)
    pos = 0
    key = ""
    val = ""
    seen: set[int] = set()
    while pos < len(view):
        tag, pos = _decode_varint(view, pos)
        field_no, wire_type = tag >> 3, tag & 0x7
        if field_no in (1, 2) and wire_type == 2:
            if strict and field_no in seen:
                raise ValueError(f"duplicate map entry field {field_no}")
            seen.add(field_no)
            size, pos = _decode_varint(view, pos)
            if pos + size > len(view):
                raise ValueError("truncated map entry field")
            raw = bytes(view[pos : pos + size]).decode("utf-8")
            pos += size
            if field_no == 1:
                key = raw
            else:
                val = raw
        elif strict:
            raise ValueError(f"invalid map entry field {field_no} (wire {wire_type})")
        else:
            pos = _skip_field(view, pos, wire_type)
    return key, val


def to_protojson_compatible(obj: Any) -> Any:
    """Recursively convert decoded bytes values to base64 strings for protojson consumers (e.g. ProofGuard)."""
    if isinstance(obj, bytes):
        return base64.b64encode(obj).decode("ascii")
    if isinstance(obj, dict):
        return {k: to_protojson_compatible(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_protojson_compatible(v) for v in obj]
    return obj
