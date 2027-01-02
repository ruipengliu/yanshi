# Yanshi TypeScript SDK

In this directory, run `pnpm install --frozen-lockfile` and `pnpm test` to build ESM and declarations and run the tests.
Use `pnpm pack --pack-destination /tmp` and install the resulting tarball with `pnpm add <tarball>` in a consumer project.

## Session client (HTTP/JSON + SSE)

```ts
import { Client, Draft, PendingTracker, isStatus, newInputId } from "@yanshi/client";

const client = new Client({ baseUrl: "https://api.example.com", tokenSource });
const sessionId = await client.createSession("assistant");

const draft = new Draft();
const tracker = new PendingTracker(sessionId);
const unsubscribe = client.subscribe(sessionId, 0n, {
  onEvent(e) {
    draft.onEvent(e);
    tracker.onEvent(e);
  },
  onDelta(d) {
    draft.onDelta(d);
  },
  onStreamCancelled(c) {
    draft.onStreamCancelled(c);
  },
});

const inputId = newInputId(); // Persist before sending.
const receipt = await client.submitText(sessionId, "Hello", { inputId });
```

Use a `tokenSource` that returns a fresh business-line-issued bearer token on every request and SSE stream attempt.
A failed or empty credential refresh fails closed and never falls back to static or anonymous access.
All requests reject redirects (`redirect: "error"`), omit browser ambient credentials, and enforce bounded response/frame sizes.

After an ambiguous timeout or restart, call `await client.getInputStatus(sessionId, inputId)` to inspect honest effect evidence (`effects` and `sinceAcceptance.effects`) through `asOfSeq` (a `bigint`) before retrying unchanged content with the original `inputId`.
Use `isStatus(error, "conflict", "input_accepted_more_than_once")`, `isStatus(error, "not_found")`, or `isStatus(error, "unauthenticated")` to classify gateway rejections.
Call `unsubscribe()` to close a subscription or `client.stop()` to abort all active requests and SSE streams.

## Device node (`/v1/connect`)

Use `NodeClient` (also exported as `NodeAgent`, and from `@yanshi/client/node`) to expose local capabilities to the gateway over the `/v1/connect` WebSocket reverse-dispatch protocol.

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
