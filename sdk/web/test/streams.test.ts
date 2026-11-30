import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fromBinary } from "@bufbuild/protobuf";
import { CallAction, Client, Draft, GatewayMessageSchema, NodeMessageSchema, type NodeMessage } from "../src/index.js";
import { FakeNetwork, type FakeSocket } from "./fake.js";

function vector(name: string): Uint8Array {
  return readFileSync(new URL(`../../../../testdata/stream-sdk/${name}.bin`, import.meta.url));
}

function node(name: string): NodeMessage["msg"]["value"] {
  return fromBinary(NodeMessageSchema, vector(`node-${name}`)).msg.value;
}

function gateway(ws: FakeSocket, name: string, callId?: string): void {
  const bytes = vector(`gateway-${name}`);
  if (!callId) {
    ws.onmessage?.({ data: Uint8Array.from(bytes).buffer });
    return;
  }
  const m = fromBinary(GatewayMessageSchema, bytes);
  assert.equal(m.msg.case, "callEvent");
  if (m.msg.case === "callEvent") m.msg.value.callId = callId;
  ws.push(m);
}

const ackCount = (ws: FakeSocket) => ws.sent.filter((m) => m.msg.case === "playbackAck").length;

test("同一旧网关向量保留旧草稿、Call 回调及打断", { timeout: 3000 }, async (t) => {
  const n = new FakeNetwork();
  const c = new Client({ url: "ws://fake", deviceId: "d", webSocket: n.factory });
  t.after(() => c.stop());
  const draft = new Draft();
  let cancelled = 0;
  c.subscribe("s", 0n, {
    onEvent: () => {},
    onDelta: (d) => draft.onDelta(d),
    onStreamCancelled: () => cancelled++,
  });
  c.start();
  const ws = await n.socket(1);
  ws.open();
  const hello = await ws.next("hello");
  assert.deepEqual({ ...hello, sdkVersion: "" }, node("hello-receive"));
  gateway(ws, "welcome-legacy");
  gateway(ws, "draft-legacy");
  assert.equal(draft.text, "old protocol");
  gateway(ws, "cancel-draft");
  assert.equal(cancelled, 0);
  gateway(ws, "draft-end-legacy");
  assert.equal(draft.text, "");

  const played: Array<[string, number, number]> = [];
  const speech: string[] = [];
  const pending = c.startCall("s", {
    onAudio(pcm, id) {
      played.push([id, pcm.length, arguments.length]);
    },
    onSpeech: () => speech.push("speech"),
    onResponseDone(id) {
      speech.push(`${id}/${arguments.length}`);
    },
  });
  const start = await ws.next("callStart");
  assert.equal(start.playerFeatures, undefined);
  gateway(ws, "ready-legacy", start.callId);
  const call = await pending;
  gateway(ws, "audio-legacy", start.callId);
  gateway(ws, "speech-legacy", start.callId);
  gateway(ws, "done-legacy", start.callId);
  assert.deepEqual(played, [["answer", 4, 2]]);
  assert.deepEqual(speech, ["speech", "answer/1"]);
  assert.equal(call.reportConsumed(1n, 0n), false);
  call.interrupt();
  const control = await ws.next("callControl");
  assert.deepEqual({ ...control, callId: "fixture-call" }, node("interrupt-legacy"));
  assert.equal(ackCount(ws), 0);
});

test("新网关向量过滤旧代，宿主确认停播后才发送含完整缺片的最终 ACK", { timeout: 4000 }, async (t) => {
  const n = new FakeNetwork();
  const c = new Client({ url: "ws://fake", deviceId: "d", webSocket: n.factory, renderedSampleAck: true });
  t.after(() => c.stop());
  const draft = new Draft();
  c.subscribe("s", 0n, {
    onEvent: (e) => draft.onEvent(e),
    onDelta: (d) => draft.onDelta(d),
    onStreamCancelled: (cancel) => draft.onStreamCancelled(cancel),
  });
  c.start();
  const ws = await n.socket(1);
  ws.open();
  assert.deepEqual({ ...(await ws.next("hello")), sdkVersion: "" }, node("hello-modern"));
  gateway(ws, "welcome-modern");
  gateway(ws, "draft-first");
  const firstKey = draft.key;
  for (const name of ["draft-second", "draft-old-end", "draft-old-delta"]) gateway(ws, name);
  assert.equal(draft.text, "second");
  assert.notEqual(draft.key, firstKey);
  assert.equal(draft.key, "run/4294967298");
  gateway(ws, "cancel-draft");
  assert.equal(draft.active, false);
  gateway(ws, "draft-cancelled");
  assert.equal(draft.active, false);

  let clock = 10;
  const audio: bigint[] = [];
  const texts: string[] = [];
  const done: bigint[] = [];
  const stops: string[] = [];
  const pending = c.startCall("s", {
    playbackClock: () => clock,
    onAudio: (_pcm, _id, chunk) => audio.push(chunk!.chunkSeq),
    onText: (text) => texts.push(text.text),
    onResponseDone: (_id, message) => done.push(message!.generation),
    onCancelled: (cancel) => stops.push(cancel.cancelId),
  });
  const start = await ws.next("callStart");
  assert.equal(start.playerFeatures?.renderedSampleAck, true);
  gateway(ws, "ready-modern", start.callId);
  const call = await pending;
  const frame = (name: string) => gateway(ws, name, call.id);
  for (const name of ["text-current", "text-duplicate", "audio-old", "text-old", "done-old", "audio-first", "audio-third"]) frame(name);
  assert.deepEqual(audio, [1n]);
  assert.deepEqual(texts, ["current"]);
  assert.deepEqual(done, []);

  let from = 0;
  const expectAck = async (name: string) => {
    assert.deepEqual(await ws.next("playbackAck", from), node(name));
    from = ws.sent.length;
  };

  await expectAck("ack-received");
  assert.equal(call.playbackDrained(2n), false);
  frame("done-current");
  assert.deepEqual(audio, [1n, 3n]);
  assert.deepEqual(done, [2n]);
  await expectAck("ack-done");
  assert.equal(call.reportConsumed(2n, 9n), false);

  gateway(ws, "cancel-voice");
  frame("text-late");
  assert.deepEqual(stops, ["cancel-voice"]);
  assert.deepEqual(texts, ["current"]);
  assert.equal(call.reportConsumed(2n, 0n), true);
  await expectAck("ack-zero");
  clock = 12.5;
  assert.equal(call.reportConsumed(2n, 3n), true);
  assert.equal(call.playbackStopped(2n), true);
  assert.equal(ackCount(ws), 4);
  await expectAck("ack-final");
  assert.equal(call.reportConsumed(2n, 4n), false);

  // 在同一连接上补齐乱序片；本地打断在缺少总片数时只能发送非最终停播回报。
  frame("audio-next-third");
  frame("audio-next-first");
  frame("audio-next-first");
  frame("audio-next-second");
  assert.deepEqual(audio, [1n, 3n, 1n, 2n, 3n]);
  call.interrupt();
  const control = await ws.next("callControl");
  assert.ok(control.cancelId);
  assert.deepEqual({ ...control, callId: "fixture-call", cancelId: "cancel-local" }, node("interrupt-modern"));
  assert.equal(stops.at(-1), control.cancelId);
  ws.push({ msg: { case: "streamCancelled", value: { streamId: "voice", generation: 3n, cancelId: control.cancelId } } });
  assert.equal(stops.length, 2);
  assert.equal(call.playbackStopped(3n), true);
  const partial = await ws.next("playbackAck", from);
  assert.equal(partial.generation, 3n);
  assert.equal(partial.ackSeq, 1n);
  assert.equal(partial.receivedThrough, 12n);
  assert.equal(partial.playedThrough, undefined);
  assert.equal(partial.final, false);
  assert.equal(partial.cancelId, control.cancelId);
});

test("Welcome 与 CallStart 都可以收紧播放回报能力", { timeout: 3000 }, async (t) => {
  for (const welcome of ["welcome-modern", "welcome-receive"]) {
    await t.test(welcome, async (t) => {
      const n = new FakeNetwork();
      const c = new Client({ url: "ws://fake", deviceId: "d", webSocket: n.factory, renderedSampleAck: true });
      t.after(() => c.stop());
      c.start();
      const ws = await n.socket(1);
      ws.open();
      gateway(ws, welcome);
      const player = welcome === "welcome-receive" ? { playbackClock: () => 0, onCancelled() {} } : {};
      const pending = c.startCall("s", { onAudio() {}, ...player });
      const start = await ws.next("callStart");
      assert.equal(start.playerFeatures?.renderedSampleAck, false);
      gateway(ws, welcome === "welcome-receive" ? "ready-modern" : "ready-receive", start.callId);
      const call = await pending;
      gateway(ws, "audio-first", call.id);
      assert.equal(call.reportConsumed(2n, 0n), false);
      const ack = await ws.next("playbackAck");
      assert.equal(ack.receivedThrough, 4n);
      assert.equal(ack.playedThrough, undefined);
    });
  }
});

async function startRenderedCall(c: Client, ws: FakeSocket) {
  gateway(ws, "welcome-modern");
  const after = ws.sent.length;
  const pending = c.startCall("s", { onAudio() {}, playbackClock: () => 0, onCancelled() {} });
  const start = await ws.next("callStart", after);
  gateway(ws, "ready-modern", start.callId);
  return pending;
}

test("排空立即发送终态 ACK，挂断先冲刷早一代的消费 ACK", { timeout: 3000 }, async (t) => {
  const n = new FakeNetwork();
  const c = new Client({ url: "ws://fake", deviceId: "d", webSocket: n.factory, renderedSampleAck: true });
  t.after(() => c.stop());
  c.start();
  const ws = await n.socket(1);
  ws.open();
  const call = await startRenderedCall(c, ws);
  const after = ws.sent.length;
  gateway(ws, "audio-first", call.id);
  gateway(ws, "audio-next-first", call.id);
  gateway(ws, "done-next-first", call.id);
  assert.equal(call.reportConsumed(2n, 1n), true);
  assert.equal(call.reportConsumed(3n, 4n), true);
  assert.equal(call.playbackDrained(3n), true);
  assert.equal(ws.sent.length, after + 1);
  call.hangup();
  const [drained, pending, control] = ws.sent.slice(after).map((m) => m.msg);
  assert.equal(drained?.case, "playbackAck");
  assert.equal(drained.value.generation, 3n);
  assert.equal(drained.value.playedThrough, 4n);
  assert.equal(drained.value.final, true);
  assert.deepEqual(drained.value.missingChunks, []);
  assert.equal(pending?.case, "playbackAck");
  assert.equal(pending.value.generation, 2n);
  assert.equal(pending.value.playedThrough, 1n);
  assert.equal(pending.value.final, false);
  assert.equal(control?.case, "callControl");
  assert.equal(control.value.action, CallAction.HANGUP);
});

test("断线后旧播放状态不会带到新连接", { timeout: 4000 }, async (t) => {
  const n = new FakeNetwork();
  const c = new Client({ url: "ws://fake", deviceId: "d", webSocket: n.factory, renderedSampleAck: true, minBackoffMs: 1 });
  t.after(() => c.stop());
  c.start();
  const first = await n.socket(1);
  first.open();
  const old = await startRenderedCall(c, first);
  gateway(first, "audio-next-first", old.id);
  assert.equal(old.reportConsumed(3n, 1n), true);
  assert.equal((await first.next("playbackAck")).playedThrough, 1n);
  assert.equal(old.reportConsumed(3n, 2n), true);
  first.drop();

  const second = await n.socket(2);
  second.open();
  const call = await startRenderedCall(c, second);
  assert.equal(old.reportConsumed(3n, 3n), false);
  gateway(second, "audio-next-first", call.id);
  const ack = await second.next("playbackAck");
  assert.equal(ack.generation, 3n);
  assert.equal(ack.ackSeq, 1n);
  assert.equal(ack.playedThrough, undefined);
  assert.equal(ackCount(first), 1);
  assert.equal(ackCount(second), 1);
});
