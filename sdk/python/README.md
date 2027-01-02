# Yanshi Python SDK

Use Python 3.12+ and run `uv sync` in this directory. Run `uv run pytest -v tests` to verify the SDK.
In a separate virtual environment, install the local package with `uv pip install ./sdk/python` from the repository root.

## Session client

```python
from yanshi import KernelClient, is_status, new_input_id

client = KernelClient(base_url, token_source=token_source)
nodes = client.list_nodes(business_line="acme")
key = new_input_id()  # Persist before sending.
exec_id = client.submit_text(session_id, text, input_id=key)
```

After a timeout call `client.get_input_status(session_id, key)` or `await client.aget_input_status(session_id, key)`.
A miss only covers events through the decimal string `asOfSeq`. Retry unchanged text with the saved key. Omitting the key generates one per text call.
Use `submit_input` for typed blocks and the full acceptance receipt, or `redo(session_id, expected_exec_id=exec_id)` to re-run the latest turn with CAS fencing.
Use `upload_artifact`, `list_artifacts`, `get_artifact_meta`, and `download_artifact` (plus `a*` async variants) for Fail-Closed SHA-256 verified artifact transfers over the same `KernelClient` credentials and status handling.
Use `is_status(error, "conflict", "input_accepted_more_than_once")` for an exact match or omit the reason to match a code.

## Decider

Save as `app.py` and run `uv run uvicorn app:app --host 127.0.0.1 --port 9090`.

```python
from yanshi import DraftStream, SimpleAgent

agent = SimpleAgent()

@agent.on_message
async def reply(text: str, draft: DraftStream) -> str:
    await draft.send_delta("Working…")
    return "Received"

app = agent.asgi()
```

The ASGI app serves negotiation and decisions. The reply becomes one output proposal with DONE.
Use `Workflow` and `StepContext` for multi-step durable state, automatic `exact_snapshot` spillover, `effect_id` receipt binding, and explicit five-state `OutcomeKnowledge` handling via `ctx.effect_outcome(...)` (`pending`, `succeeded` / `CONFIRMED`, `failed_confirmed`, `unknown`, and `conflicted_review` / `OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW`); see the [durable workflow example](../../examples/05-durable-workflow-py/README.md).
Use `DeciderApp`, `ProposalBuilder`, `define_capability`, and `match_effect_outcome` for direct control over custom intents, typed projections, exhaustive outcome handling, and barriers.
See the [minimal streaming example](../../examples/01-minimal-python-agent/README.md).

Licensed under [Apache-2.0](../../LICENSE).
