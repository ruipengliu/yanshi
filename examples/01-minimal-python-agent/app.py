"""Minimal streaming Python Agent Decider built on Yanshi's SimpleAgent."""

from __future__ import annotations

from yanshi import DraftStream, SimpleAgent

agent = SimpleAgent()


@agent.on_message
async def handle(text: str, draft: DraftStream) -> str:
    await draft.send_delta("Processing request... ")
    return f"Yanshi agent received: {text}"


app = agent.asgi()
