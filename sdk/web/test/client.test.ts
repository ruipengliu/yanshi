import assert from "node:assert/strict";
import { test } from "node:test";
import { create } from "@bufbuild/protobuf";
import { Client, DisconnectedError, RequestError, StoppedError, type SessionHandler } from "../src/client.js";
import { EventSchema, ExecutionControlKind, type Event } from "../src/gen/yanshi/v2/event_pb.js";
import type { LiveDelta, Presence } from "../src/gen/yanshi/v2/node_pb.js";
import { FakeNetwork, type FakeSocket } from "./fake.js";

function client(net: FakeNetwork, extra: Partial<ConstructorParameters<typeof Client>[0]> = {}): Client {
  const c = new Client({
    url: "ws://gw/v2/connect",
    deviceId: "web-1",
    tokenSource: () => "tok",
    label: "Chrome",
    kind: "browser",
    webSocket: net.factory,
    minBackoffMs: 1,
    maxBackoffMs: 2,
    ...extra,
  });
  c.start();
  return c;
}

class Recorder implements SessionHandler {
  events: Event[] = [];
  deltas: LiveDelta[] = [];
  presence: Presence[] = [];
  ended = "";
  onEvent(e: Event): void {
    this.events.push(e);
  }
  onDelta(d: LiveDelta): void {
    this.deltas.push(d);
  }
  onPresence(p: Presence): void {
    this.presence.push(p);
  }
  onEnded(reason: string): void {
    this.ended = reason;
  }
}

function event(sid: string, seq: bigint): Event {
  return create(EventSchema, {
    sessionId: sid,
    seq,
    payload: { case: "proposalAccepted", value: { execId: "e1", controlKind: ExecutionControlKind.DONE } },
  });
}

function pushEvent(s: FakeSocket, sid: string, seq: bigint): void {
  s.push({ msg: { case: "event", value: event(sid, seq) } });
}

async function respond(s: FakeSocket, from: number, fill: (requestId: string) => Parameters<FakeSocket["push"]>[0]): Promise<void> {
  const req = await s.next("request", from);
  s.push(fill(req.requestId));
}

test("hello declares a client-only connection; requests wait for the welcome", async () => {
  const net = new FakeNetwork();
  const c = client(net, { pushPlatform: "webpush", pushToken: () => "pt" });
  const pending = c.createSession("assistant");
  const s = await net.socket(1);
  assert.equal(s.binaryType, "arraybuffer");
  s.open();
  const hello = await s.next("hello");
  assert.equal(hello.nodeId, "web-1");
  assert.equal(hello.token, "tok");
  assert.equal(hello.clientOnly, true);
  assert.equal(hello.pushPlatform, "webpush");
  assert.equal(hello.pushToken, "pt");
  assert.match(hello.sdkVersion, /^web\//);
  assert.equal(s.sent.length, 1, "nothing but hello before the welcome");
  s.welcome();
  const req = await s.next("request");
  assert.equal(req.op.case, "createSession");
  assert.ok(req.op.case === "createSession");
  assert.equal(req.op.value.targetId, "assistant");
  s.push({ msg: { case: "response", value: { requestId: req.requestId, sessionId: "s1" } } });
  assert.equal(await pending, "s1");
  c.stop();
});

test("errors carry the code and the quota reset time", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const p = c.submitText("s1", "hi");
  await respond(s, 0, (id) => ({
    msg: {
      case: "response",
      value: { requestId: id, error: { code: "quota_exceeded", message: "daily", retryAt: { seconds: 1_800_000_000n } } },
    },
  }));
  await assert.rejects(p, (e: unknown) => {
    assert.ok(e instanceof RequestError);
    assert.equal(e.code, "quota_exceeded");
    assert.equal(e.retryAt?.getTime(), 1_800_000_000_000);
    return true;
  });
  c.stop();
});

test("reconnect resubscribes from the last seq and drops replayed events", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const rec = new Recorder();
  c.subscribe("s1", 0n, rec);
  let s = await net.connect(1);
  assert.equal((await s.next("subscribe")).afterSeq, 0n);
  c.setActivity("s1", true, true);
  pushEvent(s, "s1", 1n);
  pushEvent(s, "s1", 2n);
  pushEvent(s, "s1", 2n);
  s.drop();

  s = await net.connect(2);
  const sub = await s.next("subscribe");
  assert.equal(sub.afterSeq, 2n);
  const act = await s.next("activity");
  assert.deepEqual([act.focused, act.typing], [true, false], "focus is restored, typing is not");
  pushEvent(s, "s1", 2n);
  pushEvent(s, "s1", 3n);
  assert.deepEqual(
    rec.events.map((e) => e.seq),
    [1n, 2n, 3n],
  );
  c.stop();
});

test("a submit whose response was lost is retried with the same input ID", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  let s = await net.connect(1);
  const p = c.submitText("s1", "hi", { uiContext: { screen: "Order Details", ref: "order://A1" } });
  const first = await s.next("request");
  assert.equal(first.op.case, "submit");
  assert.ok(first.op.case === "submit");
  const in1 = first.op.value;
  assert.ok(in1.inputId.startsWith("in_"));
  assert.deepEqual(
    in1.input.map((b) => b.kind.case),
    ["text", "uiContext"],
  );
  s.drop();

  s = await net.connect(2);
  const second = await s.next("request");
  const in2 = second.op.case === "submit" ? second.op.value : undefined;
  assert.equal(in2?.inputId, in1.inputId);
  s.push({ msg: { case: "response", value: { requestId: second.requestId, execId: "e1", duplicate: true } } });
  assert.deepEqual(await p, { execId: "e1", steered: false, duplicate: true });
  c.stop();
});

test("a session creation whose response was lost is retried with the same key", async (t) => {
  const net = new FakeNetwork();
  const c = client(net);
  t.after(() => c.stop());
  let s = await net.connect(1);
  const p = c.createSession("assistant", "v1");
  const first = await s.next("request");
  assert.ok(first.op.case === "createSession");
  assert.equal(first.op.value.targetId, "assistant");
  assert.equal(first.op.value.targetVersion, "v1");
  assert.ok(first.op.value.idempotencyKey);
  s.drop();

  s = await net.connect(2);
  const second = await s.next("request");
  assert.deepEqual(second.op, first.op);
  s.push({ msg: { case: "response", value: { requestId: second.requestId, sessionId: "s1" } } });
  assert.equal(await p, "s1");
});

test("other requests report an unknown outcome when the connection drops", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const p = c.decide("s1", "eff-1", true);
  await s.next("request");
  s.drop();
  await assert.rejects(p, DisconnectedError);
  c.stop();
});

test("respondInteraction encodes payload JSON bytes and surfaces conflict", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const p = c.respondInteraction("s1", "int-1", "resp-1", '{"choice":"b"}');
  const req = await s.next("request");
  assert.equal(req.op.case, "respondInteraction");
  assert.ok(req.op.case === "respondInteraction");
  assert.equal(req.op.value.sessionId, "s1");
  assert.equal(req.op.value.interactionId, "int-1");
  assert.equal(req.op.value.responseId, "resp-1");
  assert.equal(new TextDecoder().decode(req.op.value.payloadJson), '{"choice":"b"}');
  s.push({ msg: { case: "response", value: { requestId: req.requestId, error: { code: "conflict", message: "answered" } } } });
  await assert.rejects(p, (e: unknown) => e instanceof RequestError && e.code === "conflict");
  c.stop();
});

test("cancelEffect sends the request; a settled effect is a conflict", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const p = c.cancelEffect("s1", "eff-9");
  const req = await s.next("request");
  assert.equal(req.op.case, "cancelEffect");
  assert.deepEqual(req.op.case === "cancelEffect" ? [req.op.value.sessionId, req.op.value.effectId] : [], ["s1", "eff-9"]);
  s.push({ msg: { case: "response", value: { requestId: req.requestId, error: { code: "conflict", message: "settled" } } } });
  await assert.rejects(p, (e: unknown) => e instanceof RequestError && e.code === "conflict");
  c.stop();
});

test("stop fails pending requests and does not reconnect", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const p = c.interrupt("s1", "e1");
  await s.next("request");
  c.stop();
  await assert.rejects(p, StoppedError);
  await assert.rejects(c.closeSession("s1"), StoppedError);
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(net.sockets.length, 1);
});

test("abort signal cancels a request", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  await net.connect(1);
  const ac = new AbortController();
  const p = c.createSession("assistant", "", { signal: ac.signal });
  ac.abort(new Error("gone"));
  await assert.rejects(p, /gone/);
  c.stop();
});

test("an already aborted request or call is never sent", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const before = s.sent.length;
  const ac = new AbortController();
  ac.abort(new Error("gone"));
  await assert.rejects(c.decide("s1", "eff_1", true, { signal: ac.signal }), /gone/);
  await assert.rejects(c.startCall("s1", { onAudio() {} }, { signal: ac.signal }), /gone/);
  assert.deepEqual(
    s.sent.slice(before).map((m) => m.msg.case),
    [],
    "an aborted approval must not reach the gateway",
  );
  c.stop();
});

test("subscription end, unsubscribe, presence and a throwing handler", async () => {
  const net = new FakeNetwork();
  const uncaught: unknown[] = [];
  const c = client(net, { onHandlerError: (e) => uncaught.push(e) });
  const s = await net.connect(1);
  const rec = new Recorder();
  const thrower: SessionHandler = {
    onEvent() {
      throw new Error("handler bug");
    },
  };
  c.subscribe("s1", 0n, rec);
  const cancel = c.subscribe("s2", 0n, thrower);
  s.push({ msg: { case: "presence", value: { sessionId: "s1", viewers: [{ deviceId: "web-1", focused: true }] } } });
  pushEvent(s, "s2", 1n);
  pushEvent(s, "s1", 1n);
  s.push({ msg: { case: "subscriptionEnded", value: { sessionId: "s1", reason: "deleted" } } });
  pushEvent(s, "s1", 2n);
  cancel();
  assert.equal((await s.next("unsubscribe")).sessionId, "s2");
  assert.equal(rec.presence[0]?.viewers[0]?.deviceId, "web-1");
  assert.deepEqual(
    rec.events.map((e) => e.seq),
    [1n],
  );
  assert.equal(rec.ended, "deleted");
  assert.equal(uncaught.length, 1, "the handler's exception surfaces without breaking the connection");
  c.stop();
});

test("the token is fetched again on every connection", async () => {
  const net = new FakeNetwork();
  let n = 0;
  const c = client(net, { tokenSource: async () => `tok-${++n}` });
  let s = await net.connect(1);
  s.drop();
  s = await net.connect(2);
  assert.equal(s.sent[0]?.msg.case === "hello" && s.sent[0].msg.value.token, "tok-2");
  c.stop();
});

test("a call starts, relays audio both ways and ends", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const heard: number[] = [];
  const ended: string[] = [];
  const texts: string[] = [];
  const pending = c.startCall("s1", {
    onAudio: (pcm) => heard.push(...pcm),
    onText: (t) => texts.push(`${t.role}:${t.text}`),
    onEnded: (r) => ended.push(r),
  });
  const start = await s.next("callStart");
  assert.equal(start.sessionId, "s1");
  s.push({
    msg: {
      case: "callEvent",
      value: { callId: start.callId, kind: { case: "ready", value: { model: "volc/x", outputSampleRate: 24000 } } },
    },
  });
  const call = await pending;
  assert.equal(call.model, "volc/x");

  call.sendAudio(new Int16Array([1, -1, 256]));
  const audio = await s.next("callAudio");
  assert.deepEqual([...audio.pcm], [1, 0, 255, 255, 0, 1], "little-endian PCM16");
  // Downlink audio byte slices may not be 2-byte aligned.
  const odd = new Uint8Array([9, 2, 0, 3, 0]).subarray(1);
  s.push({ msg: { case: "callEvent", value: { callId: call.id, kind: { case: "audio", value: { pcm: odd, responseId: "r1" } } } } });
  assert.deepEqual(heard, [2, 3]);
  s.push({
    msg: { case: "callEvent", value: { callId: call.id, kind: { case: "text", value: { role: "user", text: "hello", final: true } } } },
  });
  assert.deepEqual(texts, ["user:hello"]);

  call.mute(true);
  call.hangup();
  const controls = s.sent.filter((m) => m.msg.case === "callControl").map((m) => (m.msg.case === "callControl" ? m.msg.value.action : 0));
  assert.deepEqual(controls, [1, 4]);
  s.push({ msg: { case: "callEvent", value: { callId: call.id, kind: { case: "ended", value: { reason: "hangup" } } } } });
  assert.deepEqual(ended, ["hangup"]);
  assert.equal(call.ended, true);
  c.stop();
});

test("a call that cannot start is rejected; a dropped connection ends the call", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  let s = await net.connect(1);
  const refused = c.startCall("s1", { onAudio() {} });
  const start = await s.next("callStart");
  s.push({
    msg: { case: "callEvent", value: { callId: start.callId, kind: { case: "error", value: { code: "invalid", message: "no calls" } } } },
  });
  await assert.rejects(refused, (e) => e instanceof RequestError && e.code === "invalid");

  const ended: string[] = [];
  const pending = c.startCall("s1", { onAudio() {}, onEnded: (r) => ended.push(r) });
  const second = await s.next("callStart", s.sent.indexOf(s.sent.find((m) => m.msg.case === "callStart")!) + 1);
  s.push({ msg: { case: "callEvent", value: { callId: second.callId, kind: { case: "ready", value: {} } } } });
  const call = await pending;
  s.drop();
  s = await net.connect(2);
  assert.deepEqual(ended, ["disconnected"]);
  call.sendAudio(new Int16Array(4));
  assert.equal(s.sent.filter((m) => m.msg.case === "callAudio").length, 0, "an ended call sends nothing");
  c.stop();
});

test("a helper's subscription coexists with the app's own subscription to the same Session", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const app = new Recorder();
  const helper = new Recorder();
  const offApp = c.subscribe("s1", 2n, app);
  assert.equal((await s.next("subscribe")).afterSeq, 2n);
  c.setActivity("s1", true);
  pushEvent(s, "s1", 3n);
  const from = s.sent.length;
  const offHelper = c._observe("s1", 0n, helper);
  assert.equal((await s.next("subscribe", from)).afterSeq, 0n);
  for (const seq of [1n, 2n, 3n, 4n]) pushEvent(s, "s1", seq);
  assert.deepEqual(
    app.events.map((e) => e.seq),
    [3n, 4n],
  );
  assert.deepEqual(
    helper.events.map((e) => e.seq),
    [1n, 2n, 3n, 4n],
  );
  const before = s.sent.length;
  offApp();
  assert.equal((await s.next("activity", before)).focused, false);
  c.setActivity("s1", true);
  pushEvent(s, "s1", 5n);
  assert.equal(app.events.length, 2);
  assert.equal(helper.events.at(-1)?.seq, 5n);
  assert.deepEqual(
    s.sent.slice(before).map((m) => m.msg.case),
    ["activity"],
  );
  offHelper();
  assert.equal((await s.next("unsubscribe", before)).sessionId, "s1");
  c.subscribe("s2", 0n, app);
  c._observe("s2", 0n, helper);
  s.push({ msg: { case: "subscriptionEnded", value: { sessionId: "s2", reason: "deleted" } } });
  assert.deepEqual([app.ended, helper.ended], ["deleted", "deleted"]);
  c.stop();
});

test("reconnect resubscribes each Session from its subscribers' earliest seq", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  let s = await net.connect(1);
  const app = new Recorder();
  const helper = new Recorder();
  c.subscribe("s1", 0n, app);
  for (const seq of [1n, 2n, 3n]) pushEvent(s, "s1", seq);
  c._observe("s1", 1n, helper);
  pushEvent(s, "s1", 2n);
  s.drop();
  s = await net.connect(2);
  assert.equal((await s.next("subscribe")).afterSeq, 2n);
  pushEvent(s, "s1", 3n);
  pushEvent(s, "s1", 4n);
  assert.deepEqual(
    app.events.map((e) => e.seq),
    [1n, 2n, 3n, 4n],
  );
  assert.deepEqual(
    helper.events.map((e) => e.seq),
    [2n, 3n, 4n],
  );
  c.stop();
});

test("handshakeTimeoutMs aborts a half-open socket and triggers reconnect", async () => {
  const net = new FakeNetwork();
  const disconnects: unknown[] = [];
  const c = client(net, {
    handshakeTimeoutMs: 25,
    onDisconnected: (reason) => disconnects.push(reason),
  });
  const first = await net.socket(1);
  first.open();
  // Never send welcome; client must abort and reconnect.
  const second = await net.socket(2);
  assert.equal(disconnects.length, 1);
  assert.match(String(disconnects[0]), /handshake timeout/);
  second.open();
  second.welcome();
  assert.equal(c.connected, true);
  c.stop();
});

test("handshake failures use a browser-valid close code and reconnect", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  try {
    const s = await net.socket(1);
    const close = s.close.bind(s);
    s.close = (code = 1000) => {
      if (code !== 1000 && (code < 3000 || code > 4999)) {
        throw new DOMException("invalid browser close code", "InvalidAccessError");
      }
      close(code);
    };
    s.open();
    await s.next("hello");
    s.onmessage?.({ data: "not a gateway message" });
    assert.equal(s.closed, true);
    await net.connect(2);
    assert.equal(c.connected, true);
  } finally {
    c.stop();
  }
});

test("stop immediately fences sends and callbacks even if the close event is delayed", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  const s = await net.connect(1);
  const rec = new Recorder();
  c.subscribe("s", 0n, rec);
  const sent = s.sent.length;
  const close = s.close.bind(s);
  s.close = () => {
    /* simulate a delayed close */
  };
  try {
    c.stop();
    pushEvent(s, "s", 1n);
    assert.equal(c.connected, false);
    assert.equal(rec.events.length, 0);
    await assert.rejects(c.decide("s", "effect", true), StoppedError);
    await assert.rejects(c.startCall("s", { onAudio() {} }), StoppedError);
    assert.equal(s.sent.length, sent);
  } finally {
    close();
  }
});

test("empty or failed credential refreshes never downgrade the connection", async () => {
  const net = new FakeNetwork();
  const failures: unknown[] = [];
  let n = 0;
  const c = client(net, {
    token: "stale",
    tokenSource() {
      if (++n === 1) throw new Error("secret-marker");
      return n === 2 ? "   " : "fresh";
    },
    onDisconnected: (e) => failures.push(e),
  });
  try {
    const s = await net.connect(1);
    assert.equal((await s.next("hello")).token, "fresh");
    assert.equal(failures.length, 2);
    assert.ok(failures.every((e) => !String(e).includes("secret-marker")));
  } finally {
    c.stop();
  }
});

test("aborted offline requests and calls are released before reconnect", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  try {
    await net.socket(1);
    const ac = new AbortController();
    const pending = [c.decide("s", "effect", true, { signal: ac.signal }), c.startCall("s", { onAudio() {} }, { signal: ac.signal })];
    ac.abort(new Error("cancelled offline"));
    await Promise.all(pending.map((p) => assert.rejects(p, /cancelled offline/)));
    await assert.rejects(c.decide("s", "effect", false, { signal: ac.signal }), /cancelled offline/);
    const s = await net.connect(1);
    assert.deepEqual(
      s.sent.map((m) => m.msg.case),
      ["hello"],
    );
  } finally {
    c.stop();
  }
});

test("a rejected hello closes the abandoned socket before reconnect", async () => {
  const net = new FakeNetwork();
  const c = client(net);
  try {
    const s = await net.socket(1);
    s.send = () => {
      throw new Error("transport unavailable");
    };
    s.open();
    await net.connect(2);
    assert.equal(s.closed, true);
  } finally {
    c.stop();
  }
});
