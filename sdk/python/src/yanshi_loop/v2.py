"""v2 执行信封的严格解码与对两个参考框架的转译。"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
from datetime import datetime
from decimal import Decimal
from typing import Any

from .wire import Reply, Step, parse_request
from .wire_schema import ENUMS, MESSAGES

TIER = "TIER_L0_MEDIATED"
SEMANTICS = {"strict_proposal_json", "effect_intents", "durable_control"}
STATE_VERSION = "yanshi-loop-v2"
MAX_SNAPSHOT = 64 << 10


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate JSON field")
        out[key] = value
    return out


def _invalid_number(_: str) -> None:
    raise ValueError("invalid JSON number")


def _load(body: bytes) -> Any:
    return json.loads(body, object_pairs_hook=_object, parse_constant=_invalid_number)


def _message(value: Any, name: str) -> dict[str, Any]:
    fields = MESSAGES[name]
    if not isinstance(value, dict):
        raise ValueError("invalid contract message")
    out: dict[str, Any] = {}
    oneofs: set[str] = set()
    for key, item in value.items():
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


def _uint(value: Any, bits: int) -> int:
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        value = int(value)
    if type(value) is not int or not 0 <= value < 2**bits:
        raise ValueError("invalid unsigned integer")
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
    if kind in ("uint32", "uint64"):
        return _uint(value, int(kind[4:]))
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
        return _message(value, kind)
    raise ValueError("invalid contract field value")


def negotiate(raw: bytes) -> dict[str, Any]:
    req = _message(_load(raw), "NegotiateRequest")
    required = req.get("requiredSemantics", [])
    out: dict[str, Any] = {"protocolMajor": 2, "protocolMinor": 0, "guaranteeTier": TIER}
    if req.get("protocolMajor") != 2:
        out["rejectionCode"] = "unsupported_protocol"
    elif req.get("guaranteeTier") not in (None, "", TIER):
        out["rejectionCode"] = "unsupported_guarantee_tier"
    elif len(set(required)) != len(required) or not set(required) <= SEMANTICS:
        out["rejectionCode"] = "unsupported_required_semantics"
    elif req.get("supportedMandatoryKinds"):
        out["rejectionCode"] = "unsupported_mandatory_kinds"
    else:
        out["requiredSemantics"] = required
        out["supportedMandatoryKinds"] = []
    return out


def decode_step(raw: bytes) -> tuple[dict[str, Any], Step, list[dict[str, Any]]]:
    req = _message(_load(raw), "DecideRequest")
    session_id = req.get("sessionId")
    exec_id = req.get("execId")
    epoch = req.get("execEpoch", 0)
    rev = req.get("stateRev", 0)
    through = req.get("factsThrough", 0)
    seq = req.get("consumedSeq", 0)
    if not all((session_id, exec_id, req.get("bizVersion"), epoch, req.get("stepToken"), req.get("allowedModels"))) or seq > through:
        raise ValueError("invalid execution binding or missing managed model grant")
    if req.get("exactSnapshotArtifactRef"):
        raise ValueError("snapshot reader is unavailable")
    facts = req.get("newFacts", [])
    # 重答区间与可见事件必须无重叠地覆盖原始窗口，不展开大区间。
    hidden = iter(req.get("supersededFacts", []))
    span = next(hidden, None)
    index = 0
    while index < len(facts) or span is not None:
        if seq >= through:
            raise ValueError("facts exceed upper bound")
        if span is not None and span.get("fromSeq") == seq + 1:
            end = span.get("throughSeq", 0)
            if not seq < end <= through:
                raise ValueError("invalid superseded fact range")
            seq, span = end, next(hidden, None)
            continue
        if index == len(facts):
            raise ValueError("invalid fact range")
        fact = facts[index]
        if fact.get("seq") != seq + 1 or fact.get("sessionId") != session_id or fact.get("envelope", {}).get("mandatory"):
            raise ValueError("invalid fact binding or unsupported mandatory constraint")
        seq += 1
        index += 1
    if seq != through:
        raise ValueError("incomplete fact range")

    messages: list[dict[str, Any]] = []
    state, version = "", ""
    if encoded := req.get("exactSnapshot"):
        checkpoint = _decode_base64(encoded)
        if len(checkpoint) > MAX_SNAPSHOT or req.get("bizStateVersion") != STATE_VERSION:
            raise ValueError("invalid snapshot size or version")
        saved = _load(checkpoint)
        messages = saved["messages"]
        state, version = saved.get("state", ""), saved.get("stateVersion", "")
        _restore_results(messages, saved.get("proposalId", ""), facts, exec_id)
    for fact in facts:
        if user := fact.get("runRequested") or fact.get("steered"):
            messages.append({"role": "user", "content": user.get("input", [])})
        elif assistant := fact.get("assistantMessage"):
            messages.append({"role": "assistant", "content": assistant.get("content", []),
                             "toolCalls": assistant.get("toolCalls", [])})
        elif result := fact.get("toolResult"):
            messages.append({"role": "tool", "toolCallId": result.get("callId"), "content": result.get("content", [])})

    tools = []
    for cap in sorted(req.get("capabilities", []), key=lambda c: c.get("capabilityId", "")):
        name = cap.get("capabilityId")
        if not name or not cap.get("capabilityVersion") or any(t["name"] == name for t in tools):
            raise ValueError("invalid declared capability")
        tools.append({"name": name, "description": cap.get("description", ""),
                      "inputSchemaJson": _decode_base64(cap.get("paramsSchemaJson", "")).decode() or "{}"})
    step = parse_request(json.dumps({
        "sessionId": session_id, "runId": exec_id, "attempt": epoch, "turn": rev + 1,
        "system": req.get("optionalMeta", {}).get("system", ""), "models": req["allowedModels"],
        "stepToken": req["stepToken"], "state": state, "stateVersion": version, "tools": tools, "messages": messages,
    }).encode())
    return req, step, messages


def _restore_results(messages: list[dict[str, Any]], proposal_id: str, facts: list[dict[str, Any]], exec_id: str) -> None:
    calls = messages[-1].get("toolCalls", [])
    accepted = next((f["proposalAccepted"] for f in facts
                     if (p := f.get("proposalAccepted", {})).get("proposalId") == proposal_id
                     and p.get("execId") == exec_id), {})
    ids = accepted.get("waitEffectIds", [])
    if not calls or len(calls) != len(ids):
        raise ValueError("missing accepted effect mapping")
    outcomes: dict[str, dict[str, Any]] = {}
    dispatched = {f["effectDispatched"]["effectId"] for f in facts if f.get("effectDispatched")}
    for fact in facts:
        if e := fact.get("effectEvidenceRecorded"):
            if e.get("outcomeKnowledge") not in (None, "OUTCOME_KNOWLEDGE_UNSPECIFIED"):
                outcomes[e["effectId"]] = e
        elif (cancel := fact.get("effectCancelRequested")) and cancel["effectId"] not in dispatched:
            outcomes.setdefault(cancel["effectId"], {"outcomeKnowledge": "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED"})
    for call, effect_id in zip(calls, ids, strict=True):
        result = outcomes[effect_id]
        outcome = result.get("outcomeKnowledge", "")
        if outcome in ("", "OUTCOME_KNOWLEDGE_PENDING", "OUTCOME_KNOWLEDGE_UNSPECIFIED"):
            raise ValueError("effect is unresolved")
        text = " ".join(filter(None, (effect_id, outcome, result.get("evidenceRef", ""))))
        messages.append({"role": "tool", "toolCallId": call["callId"],
                         "content": [{"text": {"text": text}}]})


def _canonical(value: Any) -> str:
    if isinstance(value, dict):
        keys = sorted(value, key=lambda k: k.encode("utf-16-be"))
        return "{" + ",".join(_canonical(k) + ":" + _canonical(value[k]) for k in keys) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_canonical(item) for item in value) + "]"
    if isinstance(value, Decimal):
        number = float(value)
        if not math.isfinite(number) or abs(number) > 9007199254740991:
            raise ValueError("number outside safe range")
        shortest = Decimal(repr(number))
        if value != shortest:
            raise ValueError("number loses decimal precision")
        if number == 0:
            return "0"
        if abs(number) >= 1e-6:
            text = format(shortest, "f")
            return text.rstrip("0").rstrip(".") if "." in text else text
        mantissa, exponent = format(shortest, "e").split("e")
        return mantissa + "e" + str(int(exponent))
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _bind(intent: dict[str, Any], params: bytes, recipient: str, resource: str, text: str) -> dict[str, Any]:
    if not recipient or not resource:
        raise ValueError("missing effect destination")
    value = json.loads(params, object_pairs_hook=_object, parse_constant=_invalid_number,
                       parse_int=Decimal, parse_float=Decimal)
    if not isinstance(value, dict):
        raise ValueError("effect parameters must be an object")
    canonical = _canonical(value).encode()
    intent.update({
        "recipient": recipient, "resource": resource,
        "paramsJson": base64.b64encode(params).decode(),
        "safetyProjection": {"recipient": recipient, "texts": [text],
                             "payloadSha256": hashlib.sha256(canonical).hexdigest()},
    })
    return intent


def encode_proposal(req: dict[str, Any], reply: Reply, messages: list[dict[str, Any]]) -> dict[str, Any]:
    exec_id, rev = req["execId"], req.get("stateRev", 0)
    digest = hashlib.sha256(json.dumps([exec_id, rev], separators=(",", ":")).encode()).hexdigest()
    proposal_id = "python_" + digest
    proposal: dict[str, Any] = {
        "proposalId": proposal_id, "execId": exec_id, "execEpoch": str(req["execEpoch"]),
        "expectedStateRev": str(rev), "consumedSeq": str(req.get("factsThrough", 0)),
        "barrier": "COMMIT_BARRIER_NO_UNCONSUMED_FACTS", "bizStateVersion": STATE_VERSION,
        "control": {"kind": "WAIT_OR_DONE_KIND_DONE"}, "intents": [],
    }
    meta = req.get("optionalMeta", {})
    if reply.text:
        params = json.dumps({"text": reply.text}, ensure_ascii=False, separators=(",", ":")).encode()
        recipient = meta.get("end_user", "") or next((f["sessionCreated"]["endUser"] for f in req.get("newFacts", [])
                                                       if f.get("sessionCreated", {}).get("endUser")), "")
        proposal["intents"].append(_bind({
            "intentId": proposal_id + "_output", "kind": "EFFECT_KIND_OUTPUT",
        }, params, recipient, req["sessionId"], reply.text))
    allowed = {cap["capabilityId"]: cap["capabilityVersion"] for cap in req.get("capabilities", [])}
    calls, effect_ids = [], []
    for i, (name, args) in enumerate(reply.tool_calls):
        if name not in allowed:
            raise ValueError("invalid tool call")
        intent_id = f"{proposal_id}_call_{i}"
        proposal["intents"].append(_bind({
            "intentId": intent_id, "kind": "EFFECT_KIND_CAPABILITY", "capabilityId": name,
            "capabilityVersion": allowed[name],
        }, args.encode(), meta.get("recipient." + name, ""), meta.get("resource." + name, ""), args))
        effect_ids.append(intent_id)
        calls.append({"callId": intent_id, "capability": name, "argumentsJson": args})
    if calls:
        proposal["control"] = {"kind": "WAIT_OR_DONE_KIND_WAIT_EFFECTS", "effectIds": effect_ids}
        assistant = {"role": "assistant", "toolCalls": calls,
                     "content": [{"text": {"text": reply.text}}] if reply.text else []}
        checkpoint = json.dumps({
            "proposalId": proposal_id, "messages": [*messages, assistant],
            "state": base64.b64encode(reply.state).decode(), "stateVersion": reply.state_version,
        }, ensure_ascii=False, separators=(",", ":")).encode()
        if len(checkpoint) > MAX_SNAPSHOT:
            raise ValueError("snapshot exceeds inline limit")
        proposal["newExactSnapshot"] = base64.b64encode(checkpoint).decode()
    return proposal
