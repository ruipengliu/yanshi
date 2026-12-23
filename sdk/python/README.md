# Yanshi Python SDK (`yanshi-sdk`)

Async pure-L0 Python SDK for building external Yanshi v2 Deciders, plus reference external-loop adapters (`yanshi_loop`).

## Quickstart

```python
from yanshi import DeciderApp, DecideContext, DraftStream, tool

@tool
def lookup_order(order_id: str, include_items: bool = False) -> str:
    """Fetch order details by ID."""
    return order_id

app = DeciderApp()

@app.decide
async def handle(ctx: DecideContext, draft: DraftStream):
    reply = f"Echo: {ctx.last_user_text()}"
    await draft.send_delta(text=reply)
    return ctx.proposal().reply(reply).done()
```

Run with `uvicorn`:

```bash
uvicorn app:app --host 127.0.0.1 --port 9090
```

Verify protocol conformance against the Yanshi kernel runner:

```bash
go run ./cmd/yanshi conformance -decider-url http://127.0.0.1:9090
```

## Tests

```bash
uv run pytest -v
```

Licensed under [Apache-2.0](../../LICENSE).
