# Python Streaming Agent Example

A pure-L0 external Decider implemented with `yanshi.DeciderApp`, `@tool`, and `ModelGatewayClient`:

```bash
PYTHONPATH=../../sdk/python/src uvicorn agent:app --host 127.0.0.1 --port 9090
```

Validate protocol conformance against the Yanshi kernel runner:

```bash
go run ./cmd/yanshi conformance -decider-url http://127.0.0.1:9090
```
