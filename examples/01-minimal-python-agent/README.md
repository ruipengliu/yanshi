# Example 01: Minimal Streaming Python Agent

A 20-line streaming external Decider built with `yanshi.SimpleAgent`.

## Run locally

```bash
cd sdk/python
uv run uvicorn app:app --app-dir ../../examples/01-minimal-python-agent --port 9001
```

## Verify (CI-guarded)

```bash
cd sdk/python
uv run pytest -v ../../examples/01-minimal-python-agent/test_example.py
```
