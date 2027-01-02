import assert from "node:assert/strict";
import { test } from "node:test";
import { create, toJsonString } from "@bufbuild/protobuf";
import {
  ArtifactIntegrityError,
  Client,
  RequestError,
  StoppedError,
  StreamClosedError,
  StreamTokenExpiredError,
  VERSION,
  isStatus,
  structuredContext,
  text,
  type SessionHandler,
} from "../src/client.js";
import { StreamCancelledSchema, type LiveDelta, type StreamCancelled } from "../src/gen/yanshi/v1/control_pb.js";
import { EventSchema, ExecutionControlKind, type Event } from "../src/gen/yanshi/v1/event_pb.js";

const enc = new TextEncoder();

function sseStream(chunks: string[]): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const c of chunks) controller.enqueue(enc.encode(c));
      controller.close();
    },
  });
}

function sseResponse(chunks: string[], extraHeaders: Record<string, string> = {}): Response {
  return new Response(sseStream(chunks), {
    status: 200,
    headers: { "Content-Type": "text/event-stream; charset=utf-8", ...extraHeaders },
  });
}

function eventFrame(sid: string, seq: bigint, execId = "e1"): string {
  const ev = create(EventSchema, {
    id: `ev-${seq}`,
    sessionId: sid,
    seq,
    payload: { case: "proposalAccepted", value: { execId, controlKind: ExecutionControlKind.DONE } },
  });
  return `id: ${seq}\nevent: event\ndata: ${toJsonString(EventSchema, ev)}\n\n`;
}

async function until(cond: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for condition");
    await new Promise((r) => setTimeout(r, 5));
  }
}

test("VERSION is 0.2.0 and HTTP control-plane requests cover targets, nodes, sessions, lifecycle, inputs, and approvals", async () => {
  assert.equal(VERSION, "0.2.0");
  const seen: Array<{ method: string; url: string; body?: string; headers: Headers; init?: RequestInit }> = [];

  const fetchMock: typeof globalThis.fetch = async (input, init) => {
    const url = String(input);
    const method = init?.method ?? "GET";
    const body = typeof init?.body === "string" ? init.body : undefined;
    const headers = new Headers(init?.headers);
    seen.push({ method, url, body, headers, init });
    assert.equal(init?.redirect, "error");
    assert.equal(init?.credentials, "omit");
    assert.equal(init?.cache, "no-store");

    const parsed = new URL(url);
    const path = parsed.pathname;
    if (method === "GET" && path === "/api/v1/targets") {
      assert.equal(parsed.searchParams.get("business_line"), "bl1");
      return Response.json({ targets: [{ businessLine: "bl1", id: "bot", version: "v1", default: true, maxRevisions: "10" }] });
    }
    if (method === "GET" && path === "/api/v1/nodes") {
      assert.equal(parsed.searchParams.get("business_line"), "bl1");
      assert.equal(parsed.searchParams.get("end_user"), "u1");
      return Response.json({ nodes: [{ nodeId: "n1", label: "Mac", kind: "desktop", online: true, capabilities: ["echo"] }] });
    }
    if (method === "POST" && path === "/api/v1/sessions") {
      const req = JSON.parse(body!);
      assert.equal(req.targetId, "bot");
      assert.equal(req.targetVersion, "v1");
      assert.equal(req.hiddenFromList, true);
      assert.ok(typeof req.idempotencyKey === "string" && req.idempotencyKey.startsWith("in_"));
      return Response.json({ sessionId: "s1" }, { status: 201 });
    }
    if (method === "GET" && path === "/api/v1/sessions/s1") {
      return Response.json({ sessionId: "s1", seq: "5", businessLine: "bl1", endUser: "u1", closed: false });
    }
    if (method === "GET" && path === "/api/v1/sessions") {
      assert.equal(parsed.searchParams.get("cursor"), "c1");
      assert.equal(parsed.searchParams.get("limit"), "20");
      assert.equal(parsed.searchParams.get("order"), "recent");
      return Response.json({ sessions: [{ sessionId: "s1", endUser: "u1", targetId: "bot" }], nextCursor: "c2" });
    }
    if (method === "POST" && path === "/api/v1/sessions/s1/inputs") {
      const req = JSON.parse(body!);
      if (req.redo) {
        assert.equal(req.expectedExecId, "e1");
        assert.equal(req.inputId, "redo-1");
        return Response.json({ execId: "e2", steered: false, duplicate: false }, { status: 202 });
      }
      assert.equal(req.content.length, 2);
      return Response.json({ execId: "e1", steered: false, duplicate: false }, { status: 202 });
    }
    if (method === "POST" && path === "/api/v1/sessions/s1/executions/e1/interrupt") {
      return new Response(null, { status: 204 });
    }
    if (method === "POST" && path === "/api/v1/sessions/s1/approvals/eff-1") {
      const req = JSON.parse(body!);
      assert.equal(req.approve, false);
      assert.equal(req.by, "reviewer");
      return new Response(null, { status: 204 });
    }
    if (method === "POST" && path === "/api/v1/sessions/s1/interactions/int-1/responses") {
      const req = JSON.parse(body!);
      assert.equal(req.version, "7");
      assert.equal(req.responseId, "resp-1");
      assert.equal(Buffer.from(req.response, "base64").toString("utf8"), '{"choice":"b"}');
      assert.deepEqual(req.dataLabels, ["confidential"]);
      return Response.json({ interactionId: "int-1", responseId: "resp-1", responseSha256: "abc" }, { status: 200 });
    }
    if (method === "POST" && path === "/api/v1/sessions/s1/effects/eff-9/cancel") {
      return new Response(null, { status: 204 });
    }
    if (method === "GET" && path === "/api/v1/sessions/s1/events") {
      assert.equal(parsed.searchParams.get("after"), "2");
      assert.equal(parsed.searchParams.get("limit"), "10");
      assert.equal(parsed.searchParams.get("exclude_superseded"), "true");
      assert.equal(parsed.searchParams.get("event_view"), "audit.v1");
      assert.equal(parsed.searchParams.get("audit_through"), "5");
      return Response.json({ events: [], nextAfter: "5", auditThrough: "5", supersededExecs: ["e0"] });
    }
    if (method === "POST" && path === "/api/v1/sessions/s1/close") {
      assert.deepEqual(JSON.parse(body!), { reason: "done" });
      return new Response(null, { status: 204 });
    }
    if (method === "DELETE" && path === "/api/v1/sessions/s1") {
      assert.equal(parsed.search, "");
      return new Response(null, { status: 202 });
    }
    if (method === "GET" && path === "/api/v1/sessions/s1/deletion") {
      return Response.json({ reason: "end_user", requestedAt: "2026-01-01T00:00:00Z" });
    }
    if (method === "DELETE" && path === "/api/v1/end_users/u1") {
      return Response.json({ requestId: "del-1" }, { status: 202 });
    }
    if (method === "GET" && path === "/api/v1/deletions/del-1") {
      return Response.json({ requestId: "del-1", sessions: 2, completed: 2, done: true });
    }
    throw new Error(`unexpected request: ${method} ${url}`);
  };

  const c = new Client({
    baseUrl: "https://gw.example/api/",
    token: "tok-static",
    businessLine: "bl1",
    endUser: "u1",
    fetch: fetchMock,
  });

  const targets = await c.listTargets();
  assert.equal(targets.length, 1);
  assert.equal(targets[0]?.maxRevisions, 10n);

  const nodes = await c.listNodes();
  assert.equal(nodes[0]?.nodeId, "n1");

  const sid = await c.createSession("bot", "v1", { hiddenFromList: true });
  assert.equal(sid, "s1");

  const session = await c.getSession("s1");
  assert.equal(session.seq, 5n);

  const page = await c.listSessions({ cursor: "c1", limit: 20, order: "recent" });
  assert.equal(page.nextCursor, "c2");
  assert.equal(page.sessions.length, 1);

  const sub = await c.submit("s1", [text("hello"), structuredContext({ schemaUri: "https://example.com/s", data: { a: 1 } })]);
  assert.deepEqual(sub, { execId: "e1", steered: false, duplicate: false });

  const redoRes = await c.redo("s1", "e1", { inputId: "redo-1" });
  assert.equal(redoRes.execId, "e2");

  await c.interruptExecution("s1", "e1");
  await c.decideApproval("s1", "eff-1", false, { by: "reviewer" });

  const resp = await c.respondInteraction("s1", "int-1", "resp-1", '{"choice":"b"}', {
    version: 7n,
    dataLabels: ["confidential"],
  });
  assert.equal(resp.responseSha256, "abc");

  await c.cancelEffect("s1", "eff-9");

  const evPage = await c.listEvents("s1", { after: 2n, limit: 10, excludeSuperseded: true, eventView: "audit.v1", auditThrough: 5n });
  assert.equal(evPage.auditThrough, 5n);
  assert.deepEqual(evPage.supersededExecs, ["e0"]);

  await c.closeSession("s1", "done");
  await c.deleteSession("s1");
  const sdel = await c.getSessionDeletion("s1");
  assert.equal(sdel.reason, "end_user");
  const reqId = await c.deleteEndUser("u1");
  assert.equal(reqId, "del-1");
  const delStatus = await c.getDeletion("del-1");
  assert.equal(delStatus.done, true);

  assert.equal(seen[0]?.headers.get("Authorization"), "Bearer tok-static");
  assert.equal(seen[0]?.headers.get("X-Business-Line"), "bl1");
  assert.equal(seen[0]?.headers.get("X-End-User"), "u1");
});

test("HTTP error parsing validates code/reason, parses Retry-After, and enforces Zero-PII", async () => {
  const cases = [
    {
      status: 401,
      body: { error: "secret jwt detail", code: "unauthenticated" },
      wantCode: "unauthenticated",
      wantReason: "",
    },
    {
      status: 404,
      body: { error: "session secret-id missing", code: "not_found" },
      wantCode: "not_found",
      wantReason: "",
    },
    {
      status: 409,
      body: { error: "dup", code: "conflict", reason: "input_accepted_more_than_once" },
      wantCode: "conflict",
      wantReason: "input_accepted_more_than_once",
    },
    {
      status: 429,
      headers: { "Retry-After": "12" },
      body: { error: "slow down", code: "rate_limited" },
      wantCode: "rate_limited",
      wantReason: "",
      hasRetryAt: true,
    },
    {
      status: 500,
      body: { error: "stack trace", code: "INVALID CODE!", reason: "BAD REASON!" },
      wantCode: "",
      wantReason: "",
    },
  ];

  for (const tc of cases) {
    const c = new Client({
      baseUrl: "http://127.0.0.1:8080",
      fetch: async () => Response.json(tc.body, { status: tc.status, headers: tc.headers }),
    });
    const before = Date.now();
    await assert.rejects(c.getSession("s1"), (err: unknown) => {
      assert.ok(err instanceof RequestError);
      assert.equal(err.status, tc.status);
      assert.equal(err.code, tc.wantCode);
      assert.equal(err.reason, tc.wantReason);
      assert.ok(!String(err).includes(tc.body.error));
      if (tc.wantCode) {
        assert.ok(isStatus(err, tc.wantCode));
        if (tc.wantReason) assert.ok(isStatus(err, tc.wantCode, tc.wantReason));
      }
      if (tc.hasRetryAt) {
        assert.ok(err.retryAt instanceof Date);
        assert.ok(err.retryAt.getTime() >= before + 11_000);
      }
      return true;
    });
  }
});

test("Client rejects redirects, invalid baseUrl, oversized responses, and failed credential refresh", async () => {
  const cRedirect = new Client({
    baseUrl: "http://gw.example",
    fetch: async (_url, init) => {
      assert.equal(init?.redirect, "error");
      throw new TypeError("redirect disallowed");
    },
  });
  await assert.rejects(cRedirect.getSession("s1"), /kernel transport failed/);

  for (const badUrl of ["ws://gw.example/v1/connect", "https://user:pass@gw.example", "file:///etc/passwd"]) {
    const c = new Client({ baseUrl: badUrl, fetch: async () => Response.json({}) });
    await assert.rejects(c.getSession("s1"), /invalid gateway baseUrl/);
  }

  const cLarge = new Client({
    baseUrl: "http://gw.example",
    maxBodyBytes: 32,
    fetch: async () => new Response(JSON.stringify({ sessionId: "x".repeat(64) }), { status: 200 }),
  });
  await assert.rejects(cLarge.getSession("s1"), /HTTP response too large/);

  let fetchCalled = false;
  const cCred = new Client({
    baseUrl: "http://gw.example",
    token: "stale-fallback",
    tokenSource: () => "   ",
    fetch: async () => {
      fetchCalled = true;
      return Response.json({});
    },
  });
  await assert.rejects(cCred.getSession("s1"), /kernel credentials unavailable/);
  assert.equal(fetchCalled, false);

  // Non-empty whitespace-only static token must fail closed before calling fetch.
  let staticBlankFetchCalled = false;
  const cBlankToken = new Client({
    baseUrl: "http://gw.example",
    token: "   \t\n",
    fetch: async () => {
      staticBlankFetchCalled = true;
      return Response.json({});
    },
  });
  await assert.rejects(cBlankToken.getSession("s1"), /kernel credentials unavailable/);
  assert.equal(staticBlankFetchCalled, false);

  // Empty string or undefined static token remains allowed in no-token dev mode.
  for (const token of ["", undefined]) {
    let authHeader: string | null = "unset";
    const cDev = new Client({
      baseUrl: "http://gw.example",
      token,
      fetch: async (_url, init) => {
        authHeader = new Headers(init?.headers).get("Authorization");
        return Response.json({ sessionId: "s1" });
      },
    });
    const session = await cDev.getSession("s1");
    assert.equal(session.sessionId, "s1");
    assert.equal(authHeader, null);
  }
});

test("streamSession parses Event, snake_case LiveDelta with numbers, StreamCancelled, comments, and chunk boundaries", async () => {
  // Real gateway sseSink.Delta writes json.Marshal(live.Delta) with snake_case keys & JSON numbers.
  const rawDelta =
    '{"session_id":"s1","exec_id":"e1","exec_epoch":2,"after_seq":1,"stream_id":"st-1","generation":3,"chunk_seq":4,"text":"你好","reasoning":"想","snapshot":true,"end":false}';
  const cancel = create(StreamCancelledSchema, { streamId: "st-1", generation: 3n, cancelId: "st-1/3", reason: "interrupted" });
  const ev1 = eventFrame("s1", 1n);
  const fullPayload = `: ping\r\n\r\n${ev1}event: delta\r\ndata: ${rawDelta}\r\n\r\nevent: stream_cancelled\ndata: ${toJsonString(StreamCancelledSchema, cancel)}\n\nevent: session_deleted\ndata: {}\n\n`;
  // Split UTF-8 bytes arbitrarily across tiny chunks to verify multi-byte reassembly.
  const rawBytes = enc.encode(fullPayload);
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (let i = 0; i < rawBytes.byteLength; i += 7) {
        controller.enqueue(rawBytes.subarray(i, Math.min(i + 7, rawBytes.byteLength)));
      }
      controller.close();
    },
  });

  const events: Event[] = [];
  const deltas: LiveDelta[] = [];
  const cancels: StreamCancelled[] = [];
  let ready = false;
  let ended = "";

  const c = new Client({
    baseUrl: "http://gw.example",
    token: "tok",
    fetch: async (url, init) => {
      const u = new URL(String(url));
      assert.equal(u.pathname, "/v1/sessions/s1/stream");
      assert.equal(u.searchParams.get("event_view"), "interactions.v1");
      assert.equal(new Headers(init?.headers).get("Accept"), "text/event-stream");
      assert.equal(new Headers(init?.headers).get("Last-Event-ID"), null);
      return new Response(body, { status: 200, headers: { "Content-Type": "text/event-stream" } });
    },
  });

  const lastSeq = await c.streamSession(
    "s1",
    0n,
    {
      onReady: () => {
        ready = true;
      },
      onEvent: (e) => events.push(e),
      onDelta: (d) => deltas.push(d),
      onStreamCancelled: (x) => cancels.push(x),
      onEnded: (r) => {
        ended = r;
      },
    },
    { eventView: "interactions.v1" },
  );

  assert.equal(ready, true);
  assert.equal(lastSeq, 1n);
  assert.equal(ended, "deleted");
  assert.equal(events.length, 1);
  assert.equal(events[0]?.seq, 1n);
  assert.equal(deltas.length, 1);
  assert.equal(deltas[0]?.sessionId, "s1");
  assert.equal(deltas[0]?.execId, "e1");
  assert.equal(deltas[0]?.execEpoch, 2n);
  assert.equal(deltas[0]?.afterSeq, 1n);
  assert.equal(deltas[0]?.streamId, "st-1");
  assert.equal(deltas[0]?.generation, 3n);
  assert.equal(deltas[0]?.chunkSeq, 4n);
  assert.equal(deltas[0]?.text, "你好");
  assert.equal(deltas[0]?.reasoning, "想");
  assert.equal(deltas[0]?.snapshot, true);
  assert.equal(cancels.length, 1);
  assert.equal(cancels[0]?.cancelId, "st-1/3");
});

test("streamSession enforces SSE frame size limit and reports unannounced EOF & token_expired", async () => {
  const cSmall = new Client({
    baseUrl: "http://gw.example",
    maxBodyBytes: 32,
    fetch: async () => sseResponse(["data: " + "a".repeat(64)]),
  });
  await assert.rejects(cSmall.streamSession("s1", 0n, { onEvent() {} }), /SSE frame too large/);

  const cEof = new Client({
    baseUrl: "http://gw.example",
    fetch: async () => sseResponse([eventFrame("s1", 5n)]),
  });
  await assert.rejects(cEof.streamSession("s1", 0n, { onEvent() {} }), (err: unknown) => {
    assert.ok(err instanceof StreamClosedError);
    assert.equal(err.lastSeq, 5n);
    return true;
  });

  const cExpired = new Client({
    baseUrl: "http://gw.example",
    fetch: async () => sseResponse([eventFrame("s1", 9n), "event: token_expired\ndata: {}\n\n"]),
  });
  await assert.rejects(cExpired.streamSession("s1", 0n, { onEvent() {} }), (err: unknown) => {
    assert.ok(err instanceof StreamTokenExpiredError);
    assert.equal(err.lastSeq, 9n);
    return true;
  });

  // OpenAPI contract defines token_expired and session_deleted payloads as empty JSON objects (maxProperties: 0).
  for (const frame of [
    'event: token_expired\ndata: {"extra":1}\n\n',
    "event: token_expired\ndata: []\n\n",
    "event: token_expired\ndata: null\n\n",
    'event: session_deleted\ndata: {"extra":1}\n\n',
    "event: session_deleted\ndata: []\n\n",
    "event: session_deleted\ndata: null\n\n",
  ]) {
    const cInvalid = new Client({
      baseUrl: "http://gw.example",
      fetch: async () => sseResponse([frame]),
    });
    await assert.rejects(cInvalid.streamSession("s1", 0n, { onEvent() {} }), /^Error: invalid SSE frame$/);
  }
});

test("subscribe refreshes token on token_expired with Last-Event-ID and honors interactions.v1 default", async () => {
  let attempt = 0;
  let tokenCount = 0;
  const authHeaders: Array<string | null> = [];
  const lastEventIds: Array<string | null> = [];
  const eventViews: Array<string | null> = [];

  const c = new Client({
    baseUrl: "http://gw.example",
    tokenSource: async () => `tok-${++tokenCount}`,
    minBackoffMs: 1,
    maxBackoffMs: 5,
    fetch: async (url, init) => {
      attempt++;
      const headers = new Headers(init?.headers);
      authHeaders.push(headers.get("Authorization"));
      lastEventIds.push(headers.get("Last-Event-ID"));
      eventViews.push(new URL(String(url)).searchParams.get("event_view"));
      if (attempt === 1) {
        return sseResponse([eventFrame("s1", 1n), eventFrame("s1", 2n), "event: token_expired\ndata: {}\n\n"]);
      }
      return sseResponse([eventFrame("s1", 3n), "event: session_deleted\ndata: {}\n\n"]);
    },
  });

  const seqs: bigint[] = [];
  let ended = "";
  const off = c.subscribe("s1", 0n, {
    onEvent: (e) => seqs.push(e.seq),
    onEnded: (r) => {
      ended = r;
    },
  });

  await until(() => ended === "deleted");
  off();
  assert.deepEqual(seqs, [1n, 2n, 3n]);
  assert.deepEqual(authHeaders, ["Bearer tok-1", "Bearer tok-2"]);
  assert.deepEqual(lastEventIds, [null, "2"]);
  assert.deepEqual(eventViews, ["interactions.v1", "interactions.v1"]);
});

test("subscribe handles 404, 403, 401 single-refresh retry, handler errors, and stop/abort", async () => {
  // 404 -> not_found
  {
    const c = new Client({
      baseUrl: "http://gw.example",
      fetch: async () => Response.json({ error: "missing", code: "not_found" }, { status: 404 }),
    });
    let ended = "";
    c.subscribe("s1", 0n, { onEvent() {}, onEnded: (r) => (ended = r) }, { eventView: "" });
    await until(() => ended !== "");
    assert.equal(ended, "not_found");
  }

  // 403 -> forbidden
  {
    const c = new Client({
      baseUrl: "http://gw.example",
      fetch: async () => Response.json({ error: "denied", code: "forbidden" }, { status: 403 }),
    });
    let ended = "";
    c.subscribe("s1", 0n, { onEvent() {}, onEnded: (r) => (ended = r) });
    await until(() => ended !== "");
    assert.equal(ended, "forbidden");
  }

  // 401 with tokenSource retries once then terminates with unauthenticated
  {
    let attempts = 0;
    const c = new Client({
      baseUrl: "http://gw.example",
      tokenSource: () => `tok-${attempts + 1}`,
      fetch: async () => {
        attempts++;
        return Response.json({ error: "expired", code: "unauthenticated" }, { status: 401 });
      },
    });
    let ended = "";
    c.subscribe("s1", 0n, { onEvent() {}, onEnded: (r) => (ended = r) });
    await until(() => ended !== "");
    assert.equal(ended, "unauthenticated");
    assert.equal(attempts, 2);
  }

  // Handler error does not break the SSE stream; stop() aborts active streams & future calls.
  {
    const handlerErrors: unknown[] = [];
    let aborted = false;
    const c = new Client({
      baseUrl: "http://gw.example",
      onHandlerError: (e) => handlerErrors.push(e),
      fetch: async (_url, init) => {
        const body = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(enc.encode(eventFrame("s1", 1n)));
            init?.signal?.addEventListener("abort", () => {
              aborted = true;
              controller.error(new Error("aborted"));
            });
          },
        });
        return new Response(body, { status: 200, headers: { "Content-Type": "text/event-stream" } });
      },
    });
    const handler: SessionHandler = {
      onEvent() {
        throw new Error("boom");
      },
    };
    c.subscribe("s1", 0n, handler);
    await until(() => handlerErrors.length === 1);
    c.stop();
    await until(() => aborted);
    await assert.rejects(c.getSession("s1"), StoppedError);
  }

  // Pre-aborted signal never sends fetch.
  {
    let sent = false;
    const c = new Client({
      baseUrl: "http://gw.example",
      fetch: async () => {
        sent = true;
        return Response.json({});
      },
    });
    const ac = new AbortController();
    ac.abort(new Error("already aborted"));
    await assert.rejects(c.decideApproval("s1", "eff-1", true, { signal: ac.signal }), /already aborted/);
    assert.equal(sent, false);
  }
});

test("createSession encodes deleteAt from Date or RFC 3339 string and rejects invalid values", async () => {
  const seenDeleteAt: Array<string | undefined> = [];
  const client = new Client({
    baseUrl: "https://gw.example",
    token: "tok",
    fetch: async (_input, init) => {
      const parsed = JSON.parse(String(init?.body)) as { deleteAt?: string };
      seenDeleteAt.push(parsed.deleteAt);
      return Response.json({ sessionId: "s-del" }, { status: 201 });
    },
  });

  const d = new Date("2028-06-01T12:30:00.500Z");
  assert.equal(await client.createSession("bot", "v1", { deleteAt: d }), "s-del");
  assert.equal(await client.createSession("bot", "v1", { deleteAt: "2028-06-02T00:00:00Z" }), "s-del");
  assert.deepEqual(seenDeleteAt, ["2028-06-01T12:30:00.500Z", "2028-06-02T00:00:00Z"]);

  await assert.rejects(client.createSession("bot", "v1", { deleteAt: "" }), /invalid deleteAt/);
  await assert.rejects(client.createSession("bot", "v1", { deleteAt: "not-a-timestamp" }), /invalid deleteAt/);
  await assert.rejects(client.createSession("bot", "v1", { deleteAt: new Date("invalid") }), /invalid deleteAt/);
});

test("Client artifact endpoints enforce Fail-Closed SHA-256, session, URI, and size invariants", async () => {
  const payload = enc.encode("hello artifact bytes");
  const digestBuf = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", payload));
  const payloadSha = Array.from(digestBuf, (b) => b.toString(16).padStart(2, "0")).join("");
  const badSha = "0".repeat(64);

  const happyMeta = {
    id: "art_1",
    uri: "artifact://art_1",
    sessionId: "sess_1",
    name: "hello world.txt",
    mimeType: "text/plain",
    size: String(payload.byteLength),
    sha256: payloadSha,
  };

  // Happy path across all 4 endpoints (including bare ID and artifact:// URI).
  {
    const reqLog: Array<{ method: string; url: string; headers: Headers }> = [];
    const c = new Client({
      baseUrl: "https://gw.example",
      token: "tok",
      fetch: async (input, init) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        const headers = new Headers(init?.headers);
        reqLog.push({ method, url, headers });
        const parsed = new URL(url);
        if (method === "POST" && parsed.pathname === "/v1/sessions/sess_1/artifacts") {
          assert.equal(parsed.searchParams.get("name"), "hello world.txt");
          assert.equal(headers.get("Content-Type"), "text/plain");
          return Response.json(happyMeta, { status: 201 });
        }
        if (method === "GET" && parsed.pathname === "/v1/sessions/sess_1/artifacts") {
          return Response.json({ artifacts: [happyMeta] });
        }
        if (method === "GET" && parsed.pathname === "/v1/artifacts/art_1/meta") {
          return Response.json(happyMeta);
        }
        if (method === "GET" && parsed.pathname === "/v1/artifacts/art_1") {
          assert.equal(headers.get("Accept-Encoding"), "identity");
          assert.equal(headers.get("X-Yanshi-Session"), "sess_1");
          return new Response(payload, {
            status: 200,
            headers: {
              "Content-Type": "text/plain",
              "Content-Length": String(payload.byteLength),
              "X-Yanshi-Session": "sess_1",
              "X-Yanshi-Artifact-SHA256": payloadSha,
              "X-Yanshi-Artifact-Name": "hello+world.txt",
            },
          });
        }
        return new Response("unexpected", { status: 500 });
      },
    });

    const uploaded = await c.uploadArtifact("sess_1", "hello world.txt", payload, { mimeType: "text/plain" });
    assert.equal(uploaded.id, "art_1");
    assert.equal(uploaded.size, BigInt(payload.byteLength));
    assert.equal(uploaded.sha256, payloadSha);

    const listed = await c.listArtifacts("sess_1");
    assert.equal(listed.length, 1);
    assert.equal(listed[0]?.uri, "artifact://art_1");

    const metaFromUri = await c.getArtifactMeta("artifact://art_1");
    assert.equal(metaFromUri.id, "art_1");
    const metaFromBare = await c.getArtifactMeta("art_1");
    assert.equal(metaFromBare.sha256, payloadSha);

    const dl = await c.downloadArtifact("artifact://art_1", { sessionId: "sess_1", expectedSha256: payloadSha });
    assert.equal(dl.id, "art_1");
    assert.equal(dl.sessionId, "sess_1");
    assert.equal(dl.name, "hello world.txt");
    assert.equal(dl.mimeType, "text/plain");
    assert.equal(dl.sha256, payloadSha);
    assert.deepEqual(dl.data, payload);
  }

  // Upload Fail-Closed cases: wrong SHA-256, wrong size, wrong sessionId, wrong URI.
  for (const badMeta of [
    { ...happyMeta, sha256: badSha },
    { ...happyMeta, sha256: "" },
    { ...happyMeta, size: "999" },
    { ...happyMeta, sessionId: "sess_other" },
    { ...happyMeta, uri: "artifact://wrong" },
  ]) {
    const c = new Client({
      baseUrl: "https://gw.example",
      fetch: async () => Response.json(badMeta, { status: 201 }),
    });
    await assert.rejects(c.uploadArtifact("sess_1", "a.txt", payload), ArtifactIntegrityError);
  }

  // List Fail-Closed cases: wrong sessionId, invalid SHA-256, bad URI.
  for (const badItem of [
    { ...happyMeta, sessionId: "sess_other" },
    { ...happyMeta, sha256: "not-hex" },
    { ...happyMeta, uri: "https://evil.example/art_1" },
  ]) {
    const c = new Client({
      baseUrl: "https://gw.example",
      fetch: async () => Response.json({ artifacts: [badItem] }),
    });
    await assert.rejects(c.listArtifacts("sess_1"), ArtifactIntegrityError);
  }

  // GetArtifactMeta Fail-Closed cases: empty SHA-256, mismatched ID/URI.
  for (const badMeta of [
    { ...happyMeta, sha256: "" },
    { ...happyMeta, id: "art_other", uri: "artifact://art_other" },
    { ...happyMeta, uri: "artifact://wrong" },
  ]) {
    const c = new Client({
      baseUrl: "https://gw.example",
      fetch: async () => Response.json(badMeta),
    });
    await assert.rejects(c.getArtifactMeta("art_1"), ArtifactIntegrityError);
  }

  // Download Fail-Closed cases: missing SHA-256, tampered content, wrong sessionId, Content-Length mismatch,
  // expectedSha256 mismatch, and exceeding maxBytes.
  const dlFailCases: Array<{
    name: string;
    body: Uint8Array;
    headers: Record<string, string>;
    opts?: { sessionId?: string; expectedSha256?: string; maxBytes?: number };
  }> = [
    {
      name: "missing sha256 header",
      body: payload,
      headers: { "Content-Length": String(payload.byteLength), "X-Yanshi-Session": "sess_1" },
    },
    {
      name: "uppercase sha256 header rejected",
      body: payload,
      headers: { "X-Yanshi-Artifact-SHA256": payloadSha.toUpperCase(), "X-Yanshi-Session": "sess_1" },
    },
    {
      name: "tampered payload bytes",
      body: enc.encode("tampered payload!!!!"),
      headers: { "X-Yanshi-Artifact-SHA256": payloadSha, "X-Yanshi-Session": "sess_1" },
    },
    {
      name: "wrong X-Yanshi-Session",
      body: payload,
      headers: { "X-Yanshi-Artifact-SHA256": payloadSha, "X-Yanshi-Session": "sess_other" },
      opts: { sessionId: "sess_1" },
    },
    {
      name: "Content-Length mismatch",
      body: payload,
      headers: { "Content-Length": String(payload.byteLength + 1), "X-Yanshi-Artifact-SHA256": payloadSha },
    },
    {
      name: "expectedSha256 mismatch",
      body: payload,
      headers: { "X-Yanshi-Artifact-SHA256": payloadSha },
      opts: { expectedSha256: badSha },
    },
    {
      name: "exceeds maxBytes",
      body: payload,
      headers: { "X-Yanshi-Artifact-SHA256": payloadSha },
      opts: { maxBytes: 4 },
    },
  ];
  for (const tc of dlFailCases) {
    const c = new Client({
      baseUrl: "https://gw.example",
      fetch: async () => new Response(new Uint8Array(tc.body), { status: 200, headers: tc.headers }),
    });
    await assert.rejects(c.downloadArtifact("art_1", tc.opts), ArtifactIntegrityError, tc.name);
  }
});
