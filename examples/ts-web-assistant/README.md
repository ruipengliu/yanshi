# TypeScript Web Assistant Example

Connects to a running Yanshi gateway over `/v2/connect` using `@yanshi/client`, streaming live `Draft` deltas and tracking approvals / opaque interactions via `PendingTracker`.

```bash
YANSHI_WS_URL=ws://127.0.0.1:8080/v2/connect YANSHI_TARGET_ID=dev npx tsx assistant.ts "Hello"
```
