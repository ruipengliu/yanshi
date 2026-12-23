"""外部循环服务：接收一步、交给框架、回答一步。

无状态：每一步从请求重建框架的输入，不在进程里保存跨步的东西，所以换进程、同一步重复请求、attempt 递增都不需要
特殊处理；也不得按 (run_id, attempt, turn) 去重或缓存回答（ADR-0062 第 2、3 条）。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Awaitable, Callable

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from .v2 import decode_step, encode_proposal, negotiate
from .wire import Reply, Step, encode_response, parse_request

log = logging.getLogger("yanshi_loop")


@dataclass
class ModelConfig:
    """模型的连接方式。base_url 指向内核的模型端点（<yanshi>/v2/model，ADR-0063），或测试时 conformance 的假模型。"""

    base_url: str
    # 请求没有给出 models 时用的模型（外部服务自带模型，ADR-0062）。
    default_model: str
    # 请求没有步令牌时用的 API key（自带模型的服务自己的凭证）。
    default_api_key: str = "unused"

    def for_step(self, step: Step) -> tuple[str, str]:
        """这一步用的 (模型, API key)：有 models 时用第一个，有步令牌时用它作 API key。"""
        model = step.models[0] if step.models else self.default_model
        return model, step.step_token or self.default_api_key


Decide = Callable[[Step, ModelConfig], Awaitable[Reply]]


def app(decide: Decide, cfg: ModelConfig) -> Starlette:
    async def handle(request: Request) -> Response:
        try:
            step = parse_request(await request.body())
        except Exception:  # noqa: BLE001 — 结构错误，不带内容
            return JSONResponse({"error": "unparsable step request"}, status_code=400)
        try:
            reply = await decide(step, cfg)
        except Exception as e:  # noqa: BLE001
            # 模型或框架失败：返回非 200，平台按模型错误处理（ADR-0062 第 4 条）。日志只记 ID，不记内容。
            status, code = _error_shape(e)
            log.warning("step failed: session=%s run=%s turn=%s error=%s status=%s code=%s",
                        step.session_id, step.run_id, step.turn, type(e).__name__, status, code)
            return JSONResponse({"error": "step failed"}, status_code=502)
        return Response(encode_response(reply), media_type="application/json")

    async def negotiate_v2(request: Request) -> Response:
        try:
            result = negotiate(await _bounded_body(request, 64 << 10))
        except (ValueError, TypeError, OverflowError, UnicodeError, RecursionError):
            return JSONResponse({"error": "invalid negotiation request"}, status_code=400)
        return JSONResponse(result, status_code=422 if "rejectionCode" in result else 200)

    async def decide_v2(request: Request) -> Response:
        try:
            envelope, step, messages = decode_step(await _bounded_body(request, 8 << 20))
        except (ValueError, TypeError, KeyError, IndexError, OverflowError, UnicodeError, RecursionError):
            return JSONResponse({"error": "invalid decide request"}, status_code=400)
        try:
            reply = await decide(step, cfg)
            proposal = encode_proposal(envelope, reply, messages)
        except Exception as e:  # noqa: BLE001 — 只记录 ID 和错误类型
            log.warning("decision failed: session=%s execution=%s error=%s",
                        step.session_id, step.run_id, type(e).__name__)
            return JSONResponse({"error": "decision failed"}, status_code=502)
        return JSONResponse(proposal)

    return Starlette(routes=[
        Route("/", handle, methods=["POST"]),
        Route("/negotiate", negotiate_v2, methods=["POST"]),
        Route("/decide", decide_v2, methods=["POST"]),
    ])


async def _bounded_body(request: Request, limit: int) -> bytes:
    body = bytearray()
    async for chunk in request.stream():
        if len(chunk) > limit - len(body):
            raise ValueError("request body too large")
        body.extend(chunk)
    return bytes(body)


def _error_shape(e: BaseException) -> tuple[object, object]:
    """取错误的 HTTP 状态与错误码（内核端点的 error.code，如 quota_exceeded、model_not_allowed）。只取结构，
    不取消息原文：消息可能回显内容。框架常把客户端的错误包一层，沿 __cause__ 找。"""
    seen: BaseException | None = e
    while seen is not None:
        status = getattr(seen, "status_code", None)
        if status is not None:
            body = getattr(seen, "body", None)
            code = None
            if isinstance(body, dict):
                err = body.get("error", body)
                code = err.get("code") if isinstance(err, dict) else None
            return status, code if isinstance(code, str) and code.isascii() and len(code) <= 64 else None
        seen = seen.__cause__ or seen.__context__
    return None, None
