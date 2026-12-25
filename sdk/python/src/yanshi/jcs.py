"""Validate raw JSON and produce RFC 8785 (JCS) canonical UTF-8 bytes."""

import hashlib
import json
import math


def _decimal_parts(token: str) -> tuple[str, int]:
    mantissa, _, exponent = token.lower().partition("e")
    whole, _, fraction = mantissa.removeprefix("-").partition(".")
    digits = (whole + fraction).lstrip("0")
    if not digits:
        return "", 0
    trimmed = digits.rstrip("0")
    negative = exponent.startswith("-")
    magnitude = exponent.lstrip("+-").lstrip("0")
    power = int(magnitude or "0")
    if negative:
        power = -power
    sign = "-" if mantissa.startswith("-") else ""
    return sign + trimmed, power + len(digits) - len(trimmed) - len(fraction)


class _Number(str):
    pass


def _normalize_number(raw: str) -> _Number:
    value = float(raw)
    if not math.isfinite(value) or abs(value) > 9007199254740991:
        raise ValueError("number outside safe range")
    # repr 给出最短往返表示。把它改写为 ECMAScript 的小数点和指数格式。
    signed_digits, scale = _decimal_parts(repr(value))
    digits = signed_digits.removeprefix("-")
    if not digits:
        canonical = "0"
    else:
        sign = "-" if signed_digits.startswith("-") else ""
        point = len(digits) + scale
        if 0 < point <= 21:
            whole = digits[:point].ljust(point, "0")
            tail = digits[point:]
            canonical = sign + whole + ("." + tail if tail else "")
        elif -6 < point <= 0:
            canonical = sign + "0." + "0" * -point + digits
        else:
            tail = "." + digits[1:] if len(digits) > 1 else ""
            canonical = f"{sign}{digits[0]}{tail}e{point - 1:+d}"
    if _decimal_parts(raw) != _decimal_parts(canonical):
        raise ValueError("number loses decimal precision")
    return _Number(canonical)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate object key")
        obj[key] = value
    return obj


def _invalid_constant(_: str) -> None:
    raise ValueError("invalid JSON constant")


def _encode(value: object) -> str:
    if isinstance(value, _Number):
        return value
    if isinstance(value, dict):
        keys = sorted(value, key=lambda key: key.encode("utf-16-be"))
        return "{" + ",".join(_encode(key) + ":" + _encode(value[key]) for key in keys) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_encode(element) for element in value) + "]"
    return json.dumps(value, ensure_ascii=False)


def canonicalize_json(raw: str) -> bytes:
    """Return RFC 8785 canonical UTF-8 bytes, rejecting duplicate keys, invalid Unicode, or unsafe numbers."""
    value = json.loads(
        raw,
        object_pairs_hook=_unique_object,
        parse_int=_normalize_number,
        parse_float=_normalize_number,
        parse_constant=_invalid_constant,
    )
    return _encode(value).encode("utf-8")


def params_sha256(raw: str) -> str:
    """Return the lowercase SHA-256 hex digest of the canonicalized UTF-8 JSON bytes."""
    return hashlib.sha256(canonicalize_json(raw)).hexdigest()
