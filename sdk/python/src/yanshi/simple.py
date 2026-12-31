"""Progressive-disclosure SimpleAgent helper built over Yanshi's DeciderApp."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
import inspect
from typing import Any

from .decider import DecideContext, DeciderApp, DraftStream, ProposalBuilder
from .tools import output_intent


def latest_user_text(ctx: DecideContext) -> str:
    """Extract the most recent user text message from ``ctx.new_facts``."""
    last = ""
    for fact in ctx.new_facts:
        accepted = fact.get("inputAccepted")
        if not isinstance(accepted, dict):
            continue
        parts: list[str] = []
        for block in accepted.get("input") or []:
            if isinstance(block, dict):
                text_obj = block.get("text")
                if isinstance(text_obj, dict) and isinstance(text_obj.get("text"), str):
                    parts.append(text_obj["text"])
        if joined := "".join(parts):
            last = joined
    return last


class SimpleAgent:
    """Ergonomic high-level wrapper around ``DeciderApp`` for text-first streaming agents.

    Example::

        agent = SimpleAgent()

        @agent.on_message
        async def reply(text: str, draft: DraftStream) -> str:
            await draft.send_delta("Thinking... ")
            return f"Echo: {text}"

        app = agent.asgi()
    """

    def __init__(self, *, guarantee_tier: str | None = None) -> None:
        self._handler: Callable[..., Any] | None = None
        kwargs: dict[str, Any] = {}
        if guarantee_tier is not None:
            kwargs["guarantee_tier"] = guarantee_tier
        self._decider = DeciderApp(self._decide, **kwargs)

    def on_message(
        self, fn: Callable[..., str | Awaitable[str]]
    ) -> Callable[..., str | Awaitable[str]]:
        """Register a sync or async message handler taking ``(text)``, ``(text, draft)``, or ``(text, draft, ctx)``."""
        self._handler = fn
        return fn

    def asgi(self) -> DeciderApp:
        """Return the underlying Starlette ASGI ``DeciderApp`` ready for Uvicorn or TestClient."""
        return self._decider

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        await self._decider(scope, receive, send)

    async def _decide(self, ctx: DecideContext, draft: DraftStream) -> Any:
        if self._handler is None:
            raise RuntimeError("SimpleAgent has no @agent.on_message handler registered")
        text = latest_user_text(ctx)
        sig = inspect.signature(self._handler)
        positional = [
            p
            for p in sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        n = len(positional)
        if n >= 3:
            out = self._handler(text, draft, ctx)
        elif n == 2:
            out = self._handler(text, draft)
        else:
            out = self._handler(text)
        if inspect.isawaitable(out):
            out = await out
        reply_text = str(out)
        return ProposalBuilder(ctx).add_intent(output_intent("out-1", reply_text)).done()
