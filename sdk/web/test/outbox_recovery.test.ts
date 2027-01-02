import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { MemoryOutboxCheckpointStore, OutboxClient, OutboxConsumer, OutboxError } from "../src/index.js";

type Step = {
  name: string;
  owner?: string;
  session?: string;
  afterSession?: string;
  after?: string;
  snapshot?: string;
  response?: unknown;
  status?: number;
  index?: number;
  error?: unknown;
  cursor?: string;
};
const vectors = JSON.parse(readFileSync(new URL("../../../../testdata/outbox/recovery.json", import.meta.url), "utf8")) as {
  starts: Step[];
  invalid: Step[];
  pages: Step[];
  page: unknown;
  view: { partitions: { recoveryToken: string }[] };
};
const baseUrl = "https://example.invalid";
const testBearer = () => "outbox-test-token";

test("Fresh Outbox consumers require an explicit start policy", async () => {
  let calls = 0;
  const client = new OutboxClient({
    baseUrl,
    businessLine: "bl",
    bearer: testBearer,
    fetch: async () => Response.json(++calls === 1 ? vectors.view : vectors.page),
  });
  const store = new MemoryOutboxCheckpointStore();
  await assert.rejects(
    new OutboxConsumer(client, store).pollOnce(() => {}),
    OutboxError,
  );
  assert.equal(store.load("p"), "");
  assert.equal(calls, 1);
});

for (const tc of [...vectors.starts, ...vectors.invalid]) {
  test(`Outbox recovery ${tc.name}`, async () => {
    const store = new MemoryOutboxCheckpointStore();
    if (tc.cursor) store.save("p", tc.cursor);
    let through = "0";
    const applied: string[] = [];
    const gone: string[] = [];
    const calls: URLSearchParams[] = [];
    const reads: (string | null)[] = [];
    const delivered: string[] = [];
    const client = new OutboxClient({
      baseUrl,
      businessLine: "bl",
      bearer: testBearer,
      fetch: async (input) => {
        const url = new URL(String(input));
        const q = url.searchParams;
        if (url.pathname.endsWith("/partitions")) {
          const view = structuredClone(vectors.view);
          if (tc.cursor && reads.length === 0) view.partitions[0]!.recoveryToken = "obsolete";
          return Response.json(view);
        }
        if (url.pathname.endsWith("/events")) {
          reads.push(q.get("token"));
          return q.get("token") === "old" ? Response.json(tc.error, { status: tc.status }) : Response.json(vectors.page);
        }
        const pos = calls.push(q) - 1;
        const step = tc.index === pos ? tc : vectors.pages[pos]!;
        return Response.json(step.response, { status: step.status ?? 200 });
      },
    });
    const consumer = new OutboxConsumer(client, store, {
      limit: 2,
      recovery: {
        nextAccount: (after) => (after ? "" : "u"),
        nextKnownSession: async (after) => (after === "" ? "t" : after === "t" ? "z" : ""),
        throughSeq: (sid) => (sid === "s" ? through : "0"),
        applyFacts: async (sid, facts, next) => {
          assert.equal(sid, "s");
          through = next;
          applied.push(...facts.map((f) => String(f.seq)));
        },
        confirmDeletion: (sid) => {
          gone.push(sid);
        },
      },
    });
    const poll = () =>
      consumer.pollOnce((_, events) => {
        delivered.push(...events.map((e) => e.envelopeId!));
      });
    if (tc.index !== undefined) {
      await assert.rejects(poll, OutboxError);
      assert.equal(calls.length, tc.index + 1);
      assert.deepEqual(reads, []);
      assert.deepEqual(delivered, []);
      assert.deepEqual(gone, []);
      assert.equal(store.load("p"), "");
    } else {
      assert.equal(await poll(), 0);
      assert.equal(store.load("p"), "safe");
      assert.deepEqual(applied, ["2", "3"]);
      assert.equal(through, "4");
      assert.deepEqual(gone, ["z"]);
      assert.equal(await poll(), 1);
      assert.deepEqual(delivered, ["d"]);
      assert.deepEqual(reads, tc.cursor ? ["old", "safe"] : ["safe"]);
      assert.equal(store.load("p"), "next");
      assert.equal(calls.length, vectors.pages.length);
    }
    calls.forEach((q, i) => {
      const p = vectors.pages[i]!;
      assert.equal(q.get("token"), "safe");
      assert.equal(q.get("end_user"), p.owner ?? null);
      assert.equal(q.get("session_id"), p.session ?? null);
      assert.equal(q.get("after_seq"), p.after ?? null);
      assert.equal(q.get("snapshot_seq"), p.snapshot ?? null);
      assert.equal(q.get("after_session"), p.afterSession ?? null);
    });
  });
}

test("Outbox does not acknowledge a lazy handler", async () => {
  const client = new OutboxClient({
    baseUrl,
    businessLine: "bl",
    bearer: testBearer,
    fetch: async (input) => Response.json(String(input).includes("/events") ? vectors.page : vectors.view),
  });
  const store = new MemoryOutboxCheckpointStore();
  store.save("p", "safe");
  const lazy: () => void = function* () {
    yield 1;
  };
  await assert.rejects(new OutboxConsumer(client, store).pollOnce(lazy), OutboxError);
  assert.equal(store.load("p"), "safe");
});

for (const step of ["applyFacts", "confirmDeletion"]) {
  test(`Outbox recovery waits for ${step}`, async () => {
    let pages = 0;
    const client = new OutboxClient({
      baseUrl,
      businessLine: "bl",
      bearer: testBearer,
      fetch: async (input) => {
        if (new URL(String(input)).pathname.endsWith("/partitions")) return Response.json(vectors.view);
        const page = vectors.pages[pages++]!;
        return Response.json(page.response, { status: page.status ?? 200 });
      },
    });
    const store = new MemoryOutboxCheckpointStore();
    const deferred: () => void = function* () {
      yield 1;
    };
    const consumer = new OutboxConsumer(client, store, {
      limit: 2,
      recovery: {
        nextAccount: (after) => (after ? "" : "u"),
        nextKnownSession: (after) => (after === "" ? "t" : after === "t" ? "z" : ""),
        throughSeq: () => "0",
        applyFacts: step === "applyFacts" ? deferred : () => {},
        confirmDeletion: step === "confirmDeletion" ? deferred : () => {},
      },
    });
    await assert.rejects(
      consumer.pollOnce(() => {}),
      /writes must complete/,
    );
    assert.equal(pages, step === "applyFacts" ? 3 : vectors.pages.length);
    assert.equal(store.load("p"), "");
  });
}
