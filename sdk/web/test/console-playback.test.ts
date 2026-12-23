import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test, type TestContext } from "node:test";
import { fromBinary, toJson } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, nodeToJSON } from "../src/index.js";

const consoleFile = (file: string): string =>
  new URL(`../../../../internal/extensions/console/static/console/${file}`, import.meta.url).href;
const vector = (name: string): Uint8Array => readFileSync(new URL(`../../../../testdata/stream-sdk/${name}.bin`, import.meta.url));

function mockGlobal(t: TestContext, name: string, value: unknown): void {
  const previous = Object.getOwnPropertyDescriptor(globalThis, name);
  Object.defineProperty(globalThis, name, { configurable: true, value });
  t.after(() => {
    if (previous) Object.defineProperty(globalThis, name, previous);
    else Reflect.deleteProperty(globalThis, name);
  });
}

test("console player truncates cancelled and earlier generations without advancing watermark on late onended", async (t) => {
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
  gateway(name: string) {
    const message = fromBinary(GatewayMessageSchema, vector(`gateway-${name}`));
    this.push(toJson(GatewayMessageSchema, message, { useProtoFieldName: true }));
  }
}

test("console device negotiates stream_features and falls back cleanly on 1008", async (t) => {
  const { SimDevice } = await import(consoleFile("device.js"));
  TextSocket.sockets = [];
  mockGlobal(t, "WebSocket", TextSocket);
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
});

test("console SessionView projects v2 executions and 3-state Effect Ledger", async () => {
  const { SessionView } = await import(consoleFile("device.js"));
  const view = new SessionView({ on: () => () => {} }, "s");
  const send = (seq: number, kind: string, fields: object) =>
    view.onNotice({ type: "event", sessionId: "s", event: { session_id: "s", seq: String(seq), [kind]: fields } });
  send(1, "execution_started", { exec_id: "e1", exec_epoch: 1, state_rev: 0 });
  send(2, "effect_dispatched", { effect_id: "eff1", adapter_id: "stripe", recipient: "acct_1", delivery_no: 1, dispatch_epoch: 1 });
  send(3, "effect_evidence_recorded", { effect_id: "eff1", outcome_knowledge: "OUTCOME_KNOWLEDGE_UNKNOWN" });
  assert.equal(view.executions.get("e1")?.status, "RUNNING");
  assert.equal(view.effects.get("eff1")?.outcome, "UNKNOWN");
  assert.equal(view.effects.get("eff1")?.adapterId, "stripe");
});

test("console delivery-replay scenario passes for pure-v2 events", async () => {
  const { SCENARIOS, runScenario } = await import(consoleFile("scenarios.js"));
  const scenario = SCENARIOS.find((s: { id: string }) => s.id === "delivery-replay");
  assert.ok(scenario);
  const result = await runScenario(scenario, {}, () => {});
  assert.equal(result.skipped, undefined);
  assert.equal(result.ok, true, result.error);
});
