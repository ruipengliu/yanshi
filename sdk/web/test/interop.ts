// End-to-end interoperability test run by internal/testkit/e2e TestWebSDK:
//
//   YANSHI_URL=ws://.../v1/connect YANSHI_TOKEN=... YANSHI_OTHER_TOKEN=... node dist/test/interop.js
//
// Uses e2e's scriptedV1Decider:
//   - "stream <n>" emits n NDJSON deltas then commits EFFECT_KIND_OUTPUT effectDispatched ("streamed")
//   - "ask <question>" opens a v1 EFFECT_KIND_INTERACTION
// Prints "ok" and exits 0 on success.

import assert from "node:assert/strict";
import { Client, RequestError, newInputId, text, type SessionHandler } from "../src/client.js";
import type { Event } from "../src/gen/yanshi/v1/event_pb.js";
import type { LiveDelta } from "../src/gen/yanshi/v1/node_pb.js";
import { Draft, PendingTracker, replyText, type PendingItem } from "../src/view.js";

const url = process.env.YANSHI_URL!;
const token = process.env.YANSHI_TOKEN!;
const otherToken = process.env.YANSHI_OTHER_TOKEN!;

class View implements SessionHandler {
  events: Event[] = [];
  draft = new Draft();
  tracker: PendingTracker;
  ended = "";
  longestDraft = "";
  firstDelta: LiveDelta | undefined;
  pending: PendingItem[] = [];

  constructor(sessionId: string) {
    this.tracker = new PendingTracker(undefined, sessionId, {
      onChange: (items) => {
        this.pending = items;
      },
    });
  }

  onEvent(e: Event): void {
    this.events.push(e);
    this.draft.onEvent(e);
    this.tracker.onEvent(e);
  }
  onDelta(d: LiveDelta): void {
    this.firstDelta ??= d;
    this.draft.onDelta(d);
    if (this.draft.text.length > this.longestDraft.length) this.longestDraft = this.draft.text;
  }
  onEnded(reason: string): void {
    this.ended = reason;
  }
  deliveredCount(): number {
    return this.events.filter((e) => replyText(e) !== undefined).length;
  }
  lastReplyText(): string {
    for (let i = this.events.length - 1; i >= 0; i--) {
      const t = replyText(this.events[i]!);
      if (t !== undefined) return t;
    }
    return "";
  }
}

async function until(what: string, cond: () => boolean, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for: ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

function connect(deviceId: string, tok: string): Promise<Client> {
  return new Promise((resolve) => {
    const c = new Client({ url, deviceId, token: tok, label: deviceId, kind: "browser", onConnected: () => resolve(c) });
    c.start();
  });
}

async function main(): Promise<void> {
  const a = await connect("web-a", token);
  const b = await connect("web-b", token);
  // Two devices for the same end user with the same idempotency key resolve to the same session.
  const creation = { idempotencyKey: newInputId() };
  const sid = await a.createSession("dev", "", creation);
  assert.ok(sid);
  assert.equal(await b.createSession("dev", "", creation), sid);

  const onA = new View(sid);
  a.subscribe(sid, 0n, onA);

  // Live streaming: B joins mid-stream, receives a snapshot, and converges to the exact same draft.
  const exec = await a.submitText(sid, "stream 30");
  assert.ok(exec.execId && !exec.steered);
  await until("A sees deltas", () => onA.draft.text.length > 20);
  const onB = new View(sid);
  b.subscribe(sid, 0n, onB);
  await until("both delivered", () => onA.deliveredCount() === 1 && onB.deliveredCount() === 1);
  const full = Array.from({ length: 30 }, (_, i) => `chunk${i} `).join("");
  assert.equal(onA.longestDraft, full);
  assert.equal(onB.firstDelta?.snapshot, true, "late joiner starts from a snapshot");
  assert.equal(onB.longestDraft, full);
  assert.equal(onA.draft.active || onB.draft.active, false, "drafts are cleared by the commit");
  // feed.Public filters internal events, so assert strictly increasing seqs and identical views.
  const seqA = onA.events.map((e) => e.seq);
  const seqB = onB.events.map((e) => e.seq);
  for (let i = 1; i < seqA.length; i++) assert.ok(seqA[i]! > seqA[i - 1]!);
  assert.deepEqual(seqB, seqA);

  // Opaque interaction: execution opens an interaction; B responds and both views clear it.
  await a.submitText(sid, "ask Choose contract?", { uiContext: { screen: "Contracts" } });
  await until("both see the interaction", () => onA.pending.length === 1 && onB.pending.length === 1);
  const item = onB.pending[0]!;
  assert.equal(item.kind, "interaction");
  assert.ok(item.interactionId);
  await b.respondInteraction(sid, item.interactionId, "resp-1", JSON.stringify({ choice: "b" }));
  await until("interaction clears everywhere", () => onA.pending.length === 0 && onB.pending.length === 0);
  await until("reply delivered", () => onA.deliveredCount() === 2);
  assert.match(onA.lastReplyText(), /done: (ok|answered resp-1)/);
  await assert.rejects(
    b.respondInteraction(sid, item.interactionId, "resp-2", JSON.stringify({ choice: "a" })),
    (e) => e instanceof RequestError && (e.code === "conflict" || e.code === "invalid"),
  );

  // Input deduplication: submitting the same inputId on B returns the original execId without creating a new input.
  const inputsBefore = onA.events.filter((e) => e.payload.case === "inputAccepted").length;
  const id = newInputId();
  assert.equal((await b.getInputStatus(sid, id)).found, false);
  const first = await a.submitText(sid, "stream 1", { inputId: id });
  const evidence = await b.getInputStatus(sid, id);
  assert.ok(
    evidence.found &&
      evidence.acceptedSeq !== undefined &&
      evidence.asOfSeq !== undefined &&
      evidence.acceptedSeq > 0n &&
      evidence.acceptedSeq <= evidence.asOfSeq,
  );
  assert.equal(evidence.execId, first.execId);
  const again = await b.submitInput(sid, [text("stream 1")], id);
  assert.equal(again.duplicate, true);
  assert.equal(again.execId, first.execId);
  await until("dedup delivery", () => onA.deliveredCount() === 3);
  assert.equal(onA.events.filter((e) => e.payload.case === "inputAccepted").length, inputsBefore + 1);

  // Foreign user isolation: session appears nonexistent.
  const other = await connect("web-other", otherToken);
  const onOther = new View(sid);
  other.subscribe(sid, 0n, onOther);
  await until("foreign subscription ends", () => onOther.ended !== "");
  assert.equal(onOther.ended, "not_found");
  await assert.rejects(other.getInputStatus(sid, id), (e) => e instanceof RequestError && e.code === "not_found");
  await assert.rejects(other.closeSession(sid), (e) => e instanceof RequestError && e.code === "not_found");

  for (const c of [a, b, other]) c.stop();
}

const timer = setTimeout(() => {
  console.error("interop: timed out");
  process.exit(1);
}, 60_000);
main().then(
  () => {
    clearTimeout(timer);
    console.log("ok");
  },
  (e: unknown) => {
    console.error(e);
    process.exit(1);
  },
);
