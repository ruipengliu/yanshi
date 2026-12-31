"""Zero-dependency proto3 binary wire encoder/decoder driven by wire_schema.py."""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import struct
from typing import Any

from .wire_schema import ENUMS, WIRE_FIELDS

_VARINT_KINDS = {"bool", "uint32", "uint64", "int64"}
_ENUM_REVERSE: dict[str, dict[int, str]] = {
    name: {num: sym for sym, num in mapping.items()} for name, mapping in ENUMS.items()
}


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
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        epoch = dt.timestamp()
        secs = int(epoch)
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


def _decode_timestamp(data: bytes) -> str:
    view = memoryview(data)
    pos = 0
    secs = 0
    nanos = 0
    while pos < len(view):
        tag, pos = _decode_varint(view, pos)
        field_no, wire_type = tag >> 3, tag & 0x7
        if wire_type == 0:
            val, pos = _decode_varint(view, pos)
            if field_no == 1:
                secs = val - (1 << 64) if val >= (1 << 63) else val
            elif field_no == 2:
                nanos = val
        else:
            pos = _skip_field(view, pos, wire_type)
    dt = datetime.fromtimestamp(secs, tz=timezone.utc)
    if nanos:
        frac = f"{nanos:09d}".rstrip("0")
        return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{frac}Z"
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _encode_single(field_no: int, kind: str, value: Any) -> bytes:
    if value is None:
        return b""
    if kind == "string":
        if not value:
            return b""
        raw = value.encode("utf-8")
        return _encode_tag(field_no, 2) + _encode_varint(len(raw)) + raw
    if kind == "bytes":
        if isinstance(value, str):
            raw = base64.b64decode(value)
        else:
            raw = bytes(value)
        if not raw:
            return b""
        return _encode_tag(field_no, 2) + _encode_varint(len(raw)) + raw
    if kind == "bool":
        if not value:
            return b""
        return _encode_tag(field_no, 0) + b"\x01"
    if kind in ("uint32", "uint64", "int64"):
        iv = int(value)
        if iv == 0:
            return b""
        return _encode_tag(field_no, 0) + _encode_varint(iv)
    if kind == "float":
        fv = float(value)
        if fv == 0.0:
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
        if iv == 0:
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
    for field_no, (json_name, kind, is_list) in fields.items():
        if json_name not in obj or obj[json_name] is None:
            continue
        val = obj[json_name]
        if is_list:
            for item in val:
                out += _encode_single(field_no, kind, item)
        elif kind == "bool" and val is False:
            # Preserve explicit false for proto3 optional bool fields when present in obj.
            continue
        else:
            out += _encode_single(field_no, kind, val)
    return bytes(out)


def _skip_field(view: memoryview, pos: int, wire_type: int) -> int:
    if wire_type == 0:
        _, pos = _decode_varint(view, pos)
        return pos
    if wire_type == 1:
        return pos + 8
    if wire_type == 2:
        size, pos = _decode_varint(view, pos)
        return pos + size
    if wire_type == 5:
        return pos + 4
    raise ValueError(f"unsupported wire type {wire_type}")


def decode_message_binary(message_name: str, data: bytes) -> dict[str, Any]:
    """Decode proto3 wire bytes into a dict keyed by proto3 JSON camelCase names."""
    fields = WIRE_FIELDS[message_name]
    view = memoryview(data)
    pos = 0
    end = len(view)
    out: dict[str, Any] = {}

    while pos < end:
        tag, pos = _decode_varint(view, pos)
        field_no, wire_type = tag >> 3, tag & 0x7
        spec = fields.get(field_no)
        if spec is None:
            pos = _skip_field(view, pos, wire_type)
            continue
        json_name, kind, is_list = spec

        if wire_type == 0:
            raw_val, pos = _decode_varint(view, pos)
            val = _convert_varint(kind, raw_val)
            _assign(out, json_name, val, is_list)
        elif wire_type == 5:
            if pos + 4 > end:
                raise ValueError("truncated fixed32")
            (val,) = struct.unpack("<f", view[pos : pos + 4])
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
                    _assign(out, json_name, _convert_varint(kind, rv), True)
            elif kind == "string":
                _assign(out, json_name, chunk.decode("utf-8"), is_list)
            elif kind == "bytes":
                _assign(out, json_name, chunk, is_list)
            elif kind == "Timestamp":
                _assign(out, json_name, _decode_timestamp(chunk), is_list)
            elif kind == "map":
                k, v = _decode_map_entry(chunk)
                out.setdefault(json_name, {})[k] = v
            elif kind in WIRE_FIELDS:
                _assign(out, json_name, decode_message_binary(kind, chunk), is_list)
            else:
                raise ValueError(f"unsupported wire kind {kind}")
        else:
            pos = _skip_field(view, pos, wire_type)
    return out


def _convert_varint(kind: str, val: int) -> Any:
    if kind == "bool":
        return val != 0
    if kind == "int64":
        return val - (1 << 64) if val >= (1 << 63) else val
    if kind in _ENUM_REVERSE:
        return _ENUM_REVERSE[kind].get(val, val)
    return val


def _assign(out: dict[str, Any], key: str, value: Any, is_list: bool) -> None:
    if is_list:
        out.setdefault(key, []).append(value)
    else:
        out[key] = value


def _decode_map_entry(chunk: bytes) -> tuple[str, str]:
    view = memoryview(chunk)
    pos = 0
    key = ""
    val = ""
    while pos < len(view):
        tag, pos = _decode_varint(view, pos)
        field_no, wire_type = tag >> 3, tag & 0x7
        if wire_type == 2:
            size, pos = _decode_varint(view, pos)
            raw = bytes(view[pos : pos + size]).decode("utf-8")
            pos += size
            if field_no == 1:
                key = raw
            elif field_no == 2:
                val = raw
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
