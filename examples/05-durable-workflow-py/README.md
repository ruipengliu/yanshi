# Example 05: Durable Python Workflow (Approval & UNKNOWN Recovery)

A concise multi-step external Decider built on `yanshi.Workflow`, demonstrating:
- Automatic `exact_snapshot` checkpoint persistence across restarts
- Automatic `intent_id -> effect_id` binding from `ProposalAccepted` receipts
- First-class `ctx.effect_outcome(...)` branching across `SUCCEEDED`, `FAILED_CONFIRMED`, `UNKNOWN`, and `CONFLICTED_REVIEW`

## Run locally

```bash
cd sdk/python
uv run uvicorn app:app --app-dir ../../examples/05-durable-workflow-py --port 9090
```

## Verify (CI-guarded)

```bash
cd sdk/python
uv run pytest -v ../../examples/05-durable-workflow-py/test_example.py
```
