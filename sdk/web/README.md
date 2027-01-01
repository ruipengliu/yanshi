# Yanshi TypeScript SDK

In this directory, run `pnpm install --frozen-lockfile` and `pnpm test` to build ESM and declarations and run the tests.
Use `pnpm pack --pack-destination /tmp` and install the resulting tarball with `pnpm add <tarball>` in a consumer project.

## Session client

```ts
import { Client, isStatus, newInputId } from "@yanshi/client";

const client = new Client({ url, deviceId, tokenSource });
client.start();
const inputId = newInputId(); // Persist before sending.
const receipt = await client.submitText(sessionId, text, { inputId });
```

Use a persistent device ID and a token source that returns a fresh end-user token.
Keyed WebSocket submissions reuse the same key on reconnect. Use an AbortSignal to stop waiting.
After a timeout or restart, call `await client.getInputStatus(sessionId, inputId)` even before `start()`.
The client derives the HTTP(S) endpoint from the WS(S) URL ending in `/v1/connect` and rejects redirects.
A miss only covers events through `asOfSeq` (a bigint). Retry unchanged content with the original ID.
Omitting `inputId` generates one per call. Call `client.stop()` when done.

Use `isStatus(error, "conflict", "input_accepted_more_than_once")` for an HTTP classification.
WebSocket errors provide only a code, e.g. `isStatus(error, "conflict")`.

## Decider

```ts
import { SimpleAgent } from "@yanshi/client";

const agent = new SimpleAgent((_text, draft) => {
  draft.sendDelta("Working…");
  return "Received";
});
export default { fetch: agent.fetch };
```

Host the Fetch handler to serve negotiation and decisions. The reply becomes one output proposal with DONE.
Use `Workflow` (also exported at `@yanshi/client/workflow`) and `StepContext` for multi-step durable state, automatic `exact_snapshot` spillover, `effectId` receipt binding, and explicit `ctx.effectOutcome(...)` handling (`succeeded` / `failedConfirmed` / `unknown`).
Use `DeciderApp`, `ProposalBuilder`, `defineCapability`, and `matchEffectOutcome` for direct control over custom intents, typed projections, exhaustive outcome handling, and barriers.
