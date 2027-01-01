"""Tool schema inference, RFC 8785 JCS digests, and Yanshi v1 EffectIntent builders."""

from __future__ import annotations

import base64
import hashlib
import inspect
import json
from dataclasses import dataclass
from typing import Any, Callable, get_args, get_origin, get_type_hints

from .jcs import canonicalize_json

_SIMPLE_TYPES: dict[type[Any], str] = {
    str: "string",
    int: "integer",
    float: "number",
    bool: "boolean",
    dict: "object",
    list: "array",
}


def _json_schema_for_type(annotation: Any) -> dict[str, Any]:
    origin = get_origin(annotation)
    if origin is None:
        return {"type": _SIMPLE_TYPES.get(annotation, "string")}
    if origin in (list, tuple, set):
        args = get_args(annotation)
        item = _json_schema_for_type(args[0]) if args else {"type": "string"}
        return {"type": "array", "items": item}
    if origin is dict:
        return {"type": "object"}
    non_none = [a for a in get_args(annotation) if a is not type(None)]
    if len(non_none) == 1:
        return _json_schema_for_type(non_none[0])
    return {"type": "string"}


def jcs_sha256(payload: dict[str, Any] | bytes | str) -> tuple[bytes, str]:
    """Canonicalize a JSON object using RFC 8785 (JCS) and return ``(raw_bytes, sha256_hex)``."""
    if isinstance(payload, bytes):
        raw_text = payload.decode("utf-8")
        raw_bytes = payload
    elif isinstance(payload, str):
        raw_text = payload
        raw_bytes = payload.encode("utf-8")
    else:
        raw_text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        raw_bytes = raw_text.encode("utf-8")
    canonical = canonicalize_json(raw_text)
    if not canonical.startswith(b"{"):
        raise ValueError("Yanshi effect parameters must be a JSON object")
    return raw_bytes, hashlib.sha256(canonical).hexdigest()


@dataclass(frozen=True)
class ToolSpec:
    """Declarative metadata for a Python capability exposed to Yanshi v1."""

    name: str
    description: str
    input_schema: dict[str, Any]
    version: str = "v1"
    idempotent: bool = False
    func: Callable[..., Any] | None = None

    def to_intent(
        self,
        intent_id: str,
        arguments: dict[str, Any],
        *,
        recipient: str | None = None,
        resource: str | None = None,
        texts: list[str] | None = None,
    ) -> dict[str, Any]:
        """Build a bound ``EFFECT_KIND_CAPABILITY`` intent with JCS digest and SafetyProjection."""
        return capability_intent(
            intent_id=intent_id,
            capability_id=self.name,
            arguments=arguments,
            capability_version=self.version,
            recipient=recipient or self.name,
            resource=resource or f"cap://{self.name}",
            texts=texts,
        )


def tool(
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
    version: str = "v1",
    idempotent: bool = False,
) -> Any:
    """Decorate a Python function with inferred JSON Schema and Yanshi v1 ``ToolSpec`` metadata."""

    def wrap(target: Callable[..., Any]) -> Callable[..., Any]:
        sig = inspect.signature(target)
        hints = get_type_hints(target)
        properties: dict[str, Any] = {}
        required: list[str] = []
        for param_name, param in sig.parameters.items():
            if param_name in ("self", "cls"):
                continue
            ann = hints.get(param_name, str)
            properties[param_name] = _json_schema_for_type(ann)
            if param.default is inspect.Parameter.empty:
                required.append(param_name)
        schema: dict[str, Any] = {"type": "object", "properties": properties}
        if required:
            schema["required"] = required
        spec = ToolSpec(
            name=name or target.__name__,
            description=(description or inspect.getdoc(target) or "").strip(),
            input_schema=schema,
            version=version,
            idempotent=idempotent,
            func=target,
        )
        setattr(target, "yanshi_tool", spec)
        return target

    return wrap(fn) if fn is not None else wrap


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def output_intent(
    intent_id: str,
    text: str,
    *,
    recipient: str = "end_user",
    speech_text: str | None = None,
) -> dict[str, Any]:
    """Build an ``EFFECT_KIND_OUTPUT`` intent with valid JCS digest and SafetyProjection."""
    if not intent_id or not recipient or not text:
        raise ValueError("intent_id, recipient, and text are required")
    payload: dict[str, Any] = {"text": text}
    texts = [text]
    if speech_text:
        payload["speech_text"] = speech_text
        if speech_text != text:
            texts.append(speech_text)
    raw, digest = jcs_sha256(payload)
    return {
        "intentId": intent_id,
        "kind": "EFFECT_KIND_OUTPUT",
        "capabilityId": "output",
        "capabilityVersion": "v1",
        "recipient": recipient,
        "resource": f"output://{recipient}/{intent_id}",
        "paramsJson": _b64(raw),
        "safetyProjection": {
            "recipient": recipient,
            "payloadSha256": digest,
            "texts": texts,
        },
    }


def capability_intent(
    intent_id: str,
    capability_id: str,
    arguments: dict[str, Any],
    *,
    capability_version: str = "v1",
    recipient: str | None = None,
    resource: str | None = None,
    texts: list[str] | None = None,
) -> dict[str, Any]:
    """Build an ``EFFECT_KIND_CAPABILITY`` intent with RFC 8785 JCS binding."""
    dest = recipient or capability_id
    res = resource or f"cap://{capability_id}"
    raw, digest = jcs_sha256(arguments)
    proj_texts = list(texts) if texts is not None else [capability_id, dest, res]
    return {
        "intentId": intent_id,
        "kind": "EFFECT_KIND_CAPABILITY",
        "capabilityId": capability_id,
        "capabilityVersion": capability_version,
        "recipient": dest,
        "resource": res,
        "paramsJson": _b64(raw),
        "safetyProjection": {
            "recipient": dest,
            "payloadSha256": digest,
            "texts": proj_texts,
        },
    }


def interaction_intent(
    intent_id: str,
    payload: dict[str, Any],
    *,
    recipient: str = "end_user",
    texts: list[str] | None = None,
) -> dict[str, Any]:
    """Build an opaque ``EFFECT_KIND_INTERACTION`` intent."""
    raw, digest = jcs_sha256(payload)
    return {
        "intentId": intent_id,
        "kind": "EFFECT_KIND_INTERACTION",
        "capabilityId": "interaction",
        "capabilityVersion": "v1",
        "recipient": recipient,
        "resource": "interaction://user",
        "paramsJson": _b64(raw),
        "safetyProjection": {
            "recipient": recipient,
            "payloadSha256": digest,
            "texts": list(texts or []),
        },
    }


def child_execution_intent(
    intent_id: str,
    target_id: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Build an ``EFFECT_KIND_CHILD_EXECUTION`` intent delegating work to another target."""
    raw, digest = jcs_sha256(payload)
    return {
        "intentId": intent_id,
        "kind": "EFFECT_KIND_CHILD_EXECUTION",
        "capabilityId": "child_execution",
        "capabilityVersion": "v1",
        "recipient": target_id,
        "resource": target_id,
        "paramsJson": _b64(raw),
        "safetyProjection": {
            "recipient": target_id,
            "payloadSha256": digest,
        },
    }


def schedule_intent(
    intent_id: str,
    payload: dict[str, Any],
    *,
    recipient: str = "schedule",
    resource: str = "schedule://session",
    texts: list[str] | None = None,
) -> dict[str, Any]:
    """Build an ``EFFECT_KIND_SCHEDULE`` intent with RFC 8785 JCS binding."""
    if not intent_id or not recipient or not resource:
        raise ValueError("intent_id, recipient, and resource are required")
    raw, digest = jcs_sha256(payload)
    return {
        "intentId": intent_id,
        "kind": "EFFECT_KIND_SCHEDULE",
        "capabilityId": "schedule",
        "capabilityVersion": "v1",
        "recipient": recipient,
        "resource": resource,
        "paramsJson": _b64(raw),
        "safetyProjection": {
            "recipient": recipient,
            "payloadSha256": digest,
            "texts": list(texts or []),
        },
    }


def cancel_intent(
    intent_id: str,
    target_effect_id: str,
    *,
    recipient: str = "cancel",
    resource: str | None = None,
) -> dict[str, Any]:
    """Build an ``EFFECT_KIND_CANCEL`` intent targeting an existing effect."""
    if not intent_id or not target_effect_id:
        raise ValueError("intent_id and target_effect_id are required")
    res = resource or target_effect_id
    raw, digest = jcs_sha256({})
    return {
        "intentId": intent_id,
        "kind": "EFFECT_KIND_CANCEL",
        "recipient": recipient,
        "resource": res,
        "targetEffectId": target_effect_id,
        "paramsJson": _b64(raw),
        "safetyProjection": {
            "recipient": recipient,
            "payloadSha256": digest,
        },
    }
