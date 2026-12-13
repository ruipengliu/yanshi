import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test, type TestContext } from "node:test";
import { fromBinary, toJson } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, nodeToJSON } from "../src/index.js";

const consoleFile = (file: string): string => new URL(`../../../../internal/webui/static/console/${file}`, import.meta.url).href;
const vector = (name: string): Uint8Array => readFileSync(new URL(`../../../../testdata/stream-sdk/${name}.bin`, import.meta.url));

function mockGlobal(t: TestContext, name: string, value: unknown): void {
  const previous = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, value });
  t.after(() => {
    if (previous) Object.defineProperty(globalThis, name, previous);
    else Reflect.deleteProperty(globalThis, name);
  });
}

test("控制台截断目标及更早代次，后到的 onended 不增加水位", async (t) => {
  const { Player } = await import(consoleFile("audio.js"));
  class Source {
    at = 0;
    onended?: () => void;
    stopped = false;
    disconnected = false;
    failStop = false;
    connect() {}
    disconnect() {
      this.disconnected = true;
    }
    start(at: number) {
      this.at = at;
    }
    stop() {
      if (this.failStop) throw new Error("source stop failed");
      this.stopped = true;
    }
  }
  class AudioClock {
    static instance: AudioClock;
    currentTime = 1;
    destination = {};
    sources: Source[] = [];
    constructor() {
      AudioClock.instance = this;
    }
    createBuffer(_channels: number, length: number, rate: number) {
      return { duration: length / rate, getChannelData: () => new Float32Array(length) };
    }
    createBufferSource() {
      const source = new Source();
      this.sources.push(source);
      return source;
    }
    close() {}
  }
  mockGlobal(t, "AudioContext", AudioClock);
  const player = new Player();
  t.after(() => player.close());
  const reports: Array<[string, bigint, bigint?]> = [];
  const call = {
    reportConsumed: (generation: bigint, through: bigint) => reports.push(["consumed", generation, through]),
    playbackDrained: (generation: bigint) => reports.push(["drained", generation]),
    playbackStopped: (generation: bigint) => reports.push(["stopped", generation]),
  };
  const rate = 24000;
  const play = (generation: bigint, startSample: bigint) =>
    player.play(new Int16Array(480), "answer", rate, { generation, startSample, endSample: startSample + 480n }, call);
  play(1n, 0n);
  play(1n, 480n);
  play(2n, 0n);
  play(3n, 0n);
  play(3n, 480n);
  for (const generation of [1n, 2n, 3n]) player.done(generation, call);
  const ctx = AudioClock.instance;
  const [first, queued, target, newer, newerTail] = ctx.sources as [Source, Source, Source, Source, Source];
  assert.deepEqual(reports, []);
  first.failStop = true;
  ctx.currentTime = first.at + 200.25 / rate;
  player.stop(2n, call);
  assert.ok(first.disconnected && queued.stopped && target.stopped);
  assert.ok(!newer.stopped && !newerTail.stopped);
  assert.deepEqual([...player.generations.keys()], [3n]);
  assert.deepEqual(reports, [
    ["consumed", 1n, 200n],
    ["consumed", 1n, 200n],
    ["consumed", 2n, 0n],
    ["stopped", 2n],
  ]);

  // 自然结束确认了整片，即使时间换算仍差不到一个采样。
  ctx.currentTime = newer.at + 479.75 / rate;
  first.onended?.();
  queued.onended?.();
  target.onended?.();
  assert.equal(reports.length, 4);
  newer.onended?.();
  assert.deepEqual(reports.at(-1), ["consumed", 3n, 480n]);
  ctx.currentTime = newerTail.at + 479.75 / rate;
  newerTail.onended?.();
  assert.deepEqual(reports.slice(-3), [
    ["consumed", 3n, 960n],
    ["consumed", 3n, 960n],
    ["drained", 3n],
  ]);

  play(4n, 0n);
  const last = ctx.sources[5]!;
  ctx.currentTime = last.at + 40.25 / rate;
  player.close();
  assert.deepEqual(reports.slice(-2), [
    ["consumed", 4n, 40n],
    ["consumed", 4n, 40n],
  ]);
});

class TextSocket {
  static sockets: TextSocket[] = [];
  onopen?: () => void;
  onclose?: (e: { code: number }) => void;
  onmessage?: (e: { data: string }) => void;
  frames: Array<Record<string, Record<string, unknown>>> = [];
  constructor() {
    TextSocket.sockets.push(this);
  }
  send(data: string) {
    this.frames.push(JSON.parse(data));
  }
  close() {}
  push(message: unknown) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
  gateway(name: string, callId?: string) {
    const message = fromBinary(GatewayMessageSchema, vector(`gateway-${name}`));
    if (callId && message.msg.case === "callEvent") message.msg.value.callId = callId;
    this.push(toJson(GatewayMessageSchema, message, { useProtoFieldName: true }));
  }
}

test("1008 回退后，旧网关 protojson 的 Call 与草稿保持原形状", async (t) => {
  const { SimDevice, SessionView } = await import(consoleFile("device.js"));
  TextSocket.sockets = [];
  mockGlobal(t, "WebSocket", TextSocket);
  mockGlobal(t, "AudioContext", undefined);
  const device = new SimDevice({ url: "ws://fake", deviceId: "d", clientOnly: true, autoReconnect: false });
  t.after(() => device.disconnect());
  device.connect();
  const first = TextSocket.sockets[0]!;
  first.onopen?.();
  assert.deepEqual(first.frames[0]?.hello?.stream_features, { version: 1, received_ack: true, rendered_sample_ack: false });
  first.onclose?.({ code: 1008 });
  assert.equal(TextSocket.sockets.length, 2);
  const second = TextSocket.sockets[1]!;
  second.onopen?.();
  const legacy = nodeToJSON(fromBinary(NodeMessageSchema, vector("node-hello-legacy")));
  const hello = second.frames[0]?.hello;
  assert.deepEqual({ hello: { node_id: hello?.node_id, client_only: hello?.client_only } }, legacy);
  assert.equal(hello?.stream_features, undefined);
  second.gateway("welcome-legacy");
  assert.equal(device.online, true);

  const view = new SessionView(device, "s");
  t.after(() => view.dispose());
  device.subscribe("s");
  second.gateway("draft-legacy");
  assert.equal(view.draft.text, "old protocol");
  second.gateway("cancel-draft");
  assert.equal(view.draft.text, "old protocol");
  second.gateway("draft-end-legacy");
  assert.equal(view.draft.text, "");

  const seen: unknown[] = [];
  const call = device.startCall("s", {
    onAudio: (pcm: Int16Array, id: string) => seen.push([pcm.length, id]),
    onSpeech: () => seen.push("speech"),
    onResponseDone: (id: string) => seen.push(id),
  });
  assert.equal(second.frames.at(-1)?.call_start?.player_features, undefined);
  for (const name of ["ready-legacy", "audio-legacy", "speech-legacy", "done-legacy"]) second.gateway(name, call.id);
  await call._ready;
  assert.deepEqual(seen, [[4, "answer"], "speech", "answer"]);
  call.interrupt();
  const control = nodeToJSON(fromBinary(NodeMessageSchema, vector("node-interrupt-legacy")));
  assert.deepEqual({ call_control: { ...second.frames.at(-1)?.call_control, call_id: "fixture-call" } }, control);
  call.hangup();
  assert.equal(
    second.frames.some((f) => f.playback_ack),
    false,
  );
  second.onclose?.({ code: 1008 });
  assert.equal(TextSocket.sockets.length, 2);
});

test("控制台将 Welcome 的能力限制在已发送的 Hello 之内", async (t) => {
  const { SimDevice } = await import(consoleFile("device.js"));
  TextSocket.sockets = [];
  mockGlobal(t, "WebSocket", TextSocket);
  mockGlobal(t, "AudioContext", undefined);
  const device = new SimDevice({ url: "ws://fake", deviceId: "d", clientOnly: true });
  t.after(() => device.disconnect());
  device.connect();
  const ws = TextSocket.sockets[0]!;
  ws.onopen?.();
  ws.push({ welcome: { label: "new", stream_features: { version: 2, received_ack: true, rendered_sample_ack: true } } });
  assert.equal(device.features.version, 1);
  assert.equal(device.features.receivedAck, true);
  assert.equal(device.features.renderedSampleAck, false);
});

test("控制台按公开事件恢复已交付回复，挂起和阻断清除草稿", async () => {
  const { SessionView } = await import(consoleFile("device.js"));
  const view = new SessionView({ on: () => () => {} }, "s");
  const send = (seq: number, kind: string, fields: object) =>
    view.onNotice({ type: "event", sessionId: "s", event: { session_id: "s", seq: String(seq), [kind]: { run_id: "r", ...fields } } });
  send(1, "assistant_message", { content: [{ text: { text: "旧答" } }] });
  assert.equal(view.reply("r"), "旧答");
  for (const [i, kind] of ["run_suspended", "output_blocked", "output_delivered"].entries()) {
    view.onDelta({ run_id: "r", after_seq: String(i + 1), text: "草稿" });
    assert.equal(view.draft.active, true);
    send(i + 2, kind, kind === "output_delivered" ? { params_json: Buffer.from('{"text":"新答"}').toString("base64") } : {});
    assert.equal(view.draft.active, false);
    assert.equal(view.reply("r"), i === 2 ? "新答" : "旧答");
  }
  send(5, "run_completed", {});
  assert.equal(view.reply("r"), "新答");
});

test("控制台的双端交付回放覆盖旧消息、统一交付、挂起和阻断", async () => {
  const { SCENARIOS, runScenario } = await import(consoleFile("scenarios.js"));
  const scenario = SCENARIOS.find((s: { id: string }) => s.id === "delivery-replay");
  assert.ok(scenario);
  const result = await runScenario(scenario, {}, () => {});
  assert.equal(result.skipped, undefined);
  assert.equal(result.ok, true, result.error);
});
