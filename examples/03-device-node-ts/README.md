# Example 03: Device Node in TypeScript / Node.js

Exposes a local `system_info` capability over Yanshi's `/v1/connect` WebSocket protocol using `NodeClient` from `@yanshi/client`.

## Verify (CI-guarded)

```bash
cd sdk/web && pnpm build
node --test examples/03-device-node-ts/node.test.mjs
```
