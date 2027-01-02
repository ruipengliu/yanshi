import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  MemoryOutboxCheckpointStore,
  OutboxClient,
  OutboxConsumer,
  OutboxError,
  OutboxDeletedError,
  OutboxEpochError,
  OutboxExpiredError,
  OutboxPartitionError,
} from "../src/index.js";

const errors = {
  deleted: OutboxDeletedError,
  epoch: OutboxEpochError,
  expired: OutboxExpiredError,
  partition: OutboxPartitionError,
  generic: OutboxError,
};
const baseUrl = "https://example.invalid";
const testBearer = () => "outbox-test-token";
test("Outbox recovery never rounds cursors", async () => {
  let requests = 0;
  const client = new OutboxClient({
    baseUrl,
    businessLine: "bl",
    bearer: testBearer,
    fetch: async (input) => {
      requests++;
      const q = new URL(String(input)).searchParams;
      assert.equal(q.get("after_seq"), "9007199254740993");
      assert.equal(q.get("snapshot_seq"), "18446744073709551615");
      return Response.json({ throughSeq: "9007199254740994", snapshotSeq: "18446744073709551615", more: true });
    },
  });
  await assert.rejects(client.facts("p", "h", "s", Number.MAX_SAFE_INTEGER + 1), OutboxError);
  await assert.rejects(client.facts("p", "h", "s", -1), OutboxError);
  await assert.rejects(client.facts("p", "h", "s", 0, "18446744073709551616"), OutboxError);
  assert.equal(requests, 0);
  const first = await client.facts("p", "h", "s", 9007199254740993n, "18446744073709551615");
  assert.equal(first.throughSeq, "9007199254740994");
  await client.facts("p", "h", "s", "9007199254740993", first.snapshotSeq);
  assert.equal(requests, 2);
});
const vectors = JSON.parse(readFileSync(new URL("../../../../testdata/outbox/contract.json", import.meta.url), "utf8")) as {
  defaultKinds: string[];
  poll: {
    name: string;
    kinds?: string[];
    discovery: unknown;
    page?: unknown;
    reads: number;
    delivered: number;
    cursor: string;
    invalid?: boolean;
    retry?: boolean;
  }[];
  errors: { name: string; op: string; status: number; raw: string; pad?: number; truncated?: boolean; want: keyof typeof errors }[];
};

for (const tc of vectors.poll) {
  test(`Outbox poll ${tc.name}`, async () => {
    const requests: string[] = [];
    const filters: string[][] = [];
    const store = new MemoryOutboxCheckpointStore();
    store.save("p", "old");
    const client = new OutboxClient({
      baseUrl,
      businessLine: "bl",
      bearer: testBearer,
      kinds: tc.kinds,
      fetch: async (input) => {
        const url = new URL(String(input));
        filters.push(url.searchParams.getAll("kinds"));
        if (url.pathname === "/v1/outbox/partitions") return Response.json(tc.discovery);
        requests.push(url.pathname + "?" + url.searchParams.get("token"));
        return Response.json(tc.page ?? {});
      },
    });
    const consumer = new OutboxConsumer(client, store, { limit: 2 });
    let calls = 0;
    const poll = () =>
      consumer.pollOnce(async (handle, events) => {
        calls++;
        if (tc.retry && calls === 1) throw new Error("handler aborted");
        assert.equal(handle, "p");
        if (events[0]?.kind === "session_closed") assert.equal(events[0]?.seq, "9007199254740993");
        // 业务方可逐条取走事件，交付数以原始批次为准。
        events.length = 0;
      });
    if (tc.retry) {
      await assert.rejects(poll, /handler aborted/);
      assert.equal(store.load("p"), "old");
    }
    if (tc.invalid) {
      await assert.rejects(poll, OutboxError);
      assert.equal(calls, 0);
    } else assert.equal(await poll(), tc.delivered);
    if (!tc.kinds?.length) {
      assert.ok(filters.length > 0);
      for (const kinds of filters) assert.deepEqual(kinds, vectors.defaultKinds);
    }
    assert.deepEqual(requests, Array(tc.reads).fill("/v1/outbox/partitions/p/events?old"));
    assert.equal(store.load("p"), tc.cursor);
    assert.equal(store.load("off"), "");
  });
}

for (const tc of vectors.errors) {
  test(`Outbox response ${tc.name}`, async () => {
    let redirect: RequestRedirect | undefined;
    const client = new OutboxClient({
      baseUrl,
      businessLine: "bl",
      bearer: testBearer,
      fetch: async (_input, init) => {
        redirect = init?.redirect;
        const data = tc.raw + " ".repeat(tc.pad ?? 0);
        if (!tc.truncated) return new Response(data, { status: tc.status });
        // 模拟浏览器已给出一段完整 JSON，随后因响应未收全而中断读取。
        const interrupted = new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode(data));
          },
          pull(controller) {
            controller.error(new Error("private-marker"));
          },
        });
        return new Response(interrupted, { status: tc.status });
      },
    });
    await assert.rejects(
      () =>
        tc.op === "facts"
          ? client.facts("p", "head", "s")
          : tc.op === "account"
            ? client.account("p", "head", "user")
            : client.read("p", "old"),
      (err: unknown) => err instanceof OutboxError && !err.message.includes("private-marker") && err.constructor === errors[tc.want],
    );
    if (tc.status === 307) assert.equal(redirect, "error");
  });
}

test("Outbox endpoint and error privacy", async () => {
  for (const url of ["https://private-marker@host", "https://host?private-marker", "https://host#private-marker"]) {
    assert.throws(() => new OutboxClient({ baseUrl: url, businessLine: "bl", bearer: testBearer }), OutboxError);
  }
  const fail = () => {
    throw new Error("private-marker");
  };
  for (const options of [{ bearer: fail }, { bearer: testBearer, fetch: fail }]) {
    const client = new OutboxClient({ baseUrl, businessLine: "bl", ...options });
    await assert.rejects(
      () => client.discover(),
      (err: unknown) => err instanceof OutboxError && !err.message.includes("private-marker"),
    );
  }
});

test("Outbox fails closed when bearer is missing or returns empty/whitespace without sending requests", async () => {
  assert.throws(
    () => new OutboxClient({ baseUrl, businessLine: "bl", bearer: undefined as never }),
    (err: unknown) => err instanceof OutboxError && err.message === "outbox bearer token unavailable",
  );
  for (const emptyToken of ["", "   ", "\t\n"]) {
    let called = 0;
    const client = new OutboxClient({
      baseUrl,
      businessLine: "bl",
      bearer: () => emptyToken,
      fetch: async () => {
        called++;
        return Response.json({});
      },
    });
    await assert.rejects(
      () => client.discover(),
      (err: unknown) => err instanceof OutboxError && err.message === "outbox bearer token unavailable",
    );
    assert.equal(called, 0);
  }
});

test("Outbox rejects imprecise numeric cursors before JSON conversion", async () => {
  for (const raw of ['{"throughSeq":9007199254740995}', '{"snapshotSeq":18446744073709551615}', '{"throughSeq":1.00000000000000000001}']) {
    const client = new OutboxClient({ baseUrl, businessLine: "bl", bearer: testBearer, fetch: async () => new Response(raw) });
    await assert.rejects(client.facts("p", "head", "s"), OutboxError);
  }
});
