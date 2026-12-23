"""Runnable async streaming Python Decider using the ``yanshi`` SDK.

Run locally with:
    PYTHONPATH=../../sdk/python/src uvicorn agent:app --host 127.0.0.1 --port 9090

Optionally set ``YANSHI_GATEWAY_URL`` to route completions through the kernel's
managed ``/v2/model/chat/completions`` gateway with short-lived ``step_token`` auth.
"""

from __future__ import annotations

import os

from yanshi import DecideContext, DeciderApp, DraftStream, ModelGatewayClient, tool


@tool(version="v1", idempotent=True)
def search_docs(query: str, limit: int = 3) -> str:
    """Search domain knowledge snippets."""
    return f"results({query}, limit={limit})"


app = DeciderApp()
gateway_url = os.getenv("YANSHI_GATEWAY_URL", "")
model_gw = ModelGatewayClient(gateway_url) if gateway_url else None


@app.decide
async def decide(ctx: DecideContext, draft: DraftStream):
    prompt = ctx.last_user_text() or "Hello"
    if model_gw and ctx.step_token and ctx.allowed_models:
        resp = model_gw.chat_completions(
            step_token=ctx.step_token,
            model=ctx.allowed_models[0],
            messages=[{"role": "user", "content": prompt}],
            traceparent=ctx.traceparent,
        )
        reply = resp["choices"][0]["message"]["content"]
    else:
        reply = f"Streaming response from Python agent: {prompt}"

    for chunk in reply.split(" "):
        await draft.send_delta(text=chunk + " ")
    return ctx.proposal().reply(reply).done()
