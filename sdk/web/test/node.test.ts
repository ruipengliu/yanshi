import assert from "node:assert/strict";
import test from "node:test";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  CancelSchema,
  DispatchInvokeSchema,
  ForgetSessionSchema,
  GatewayMessageSchema,
  NodeMessageSchema,
  WelcomeSchema,
  type GatewayMessage,
  type NodeMessage,
} from "../src/gen/yanshi/v1/node_pb.js";
import { MemoryNodeLedger, NODE_SDK_VERSION, NodeClient, Risk, gatewayFromJSON } from "../src/index.js";

class FakeWebSocket extends EventTarget {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  CONNECTING = 0;
  OPEN = 1;
  CLOSING = 2;
  CLOSED = 3;
  readyState = 0;
  binaryType = "arraybuffer";
  sent: NodeMessage[] = [];
  onSend?: (m: NodeMessage) => void;

  constructor(public readonly url: string) {
    super();
    queueMicrotask(() => {
      this.readyState = this.OPEN;
      this.dispatchEvent(new Event("open"));
    });
  }

  send(data: Uint8Array): void {
    const msg = fromBinary(NodeMessageSchema, data);
    this.sent.push(msg);
    this.onSend?.(msg);
  }

  deliver(gm: GatewayMessage): void {
    const bytes = toBinary(GatewayMessageSchema, gm);
    const buf = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
    this.dispatchEvent(new MessageEvent("message", { data: buf }));
  }

  close(): void {
    if (this.readyState === this.CLOSED) return;
    this.readyState = this.CLOSED;
    this.dispatchEvent(new Event("close"));
  }
}

test("MemoryNodeLedger dedupes, forgets by session, and prunes old entries", () => {
  assert.equal(NODE_SDK_VERSION, "0.2.0");

  const ledger = new MemoryNodeLedger();
  const c1 = ledger.claimStarted("call-1", { state: "started", sessionId: "s1", updatedAtMs: 100, firstStartedAtMs: 100 });
  assert.equal(c1.claimed, true);
  ledger.completeStarted("call-1", { state: "done", sessionId: "s1", updatedAtMs: 120 });
  const c2 = ledger.claimStarted("call-1", { state: "started", sessionId: "s1", updatedAtMs: 130 });
  assert.equal(c2.claimed, false);
  assert.equal(c2.existing?.state, "done");

  ledger.put("call-2", { state: "done", sessionId: "s2", updatedAtMs: 500 });
  ledger.forget("s1");
  assert.equal(ledger.get("call-1"), undefined);
  assert.ok(ledger.get("call-2"));

  ledger.prune(600);
  assert.equal(ledger.get("call-2"), undefined);
});

test("NodeClient executes capabilities with call_id dedup, cancel, and forget_session", async () => {
  let activeWs!: FakeWebSocket;
  class WiredWS extends FakeWebSocket {
    constructor(url: string) {
      super(url);
      activeWs = this;
    }
  }

  let execCount = 0;
  let cancelObserved = false;
  let releaseSlow!: () => void;
  const slowStarted = new Promise<void>((r) => {
    releaseSlow = r;
  });

  assert.equal(NODE_SDK_VERSION, "0.2.0");

  const ledger = new MemoryNodeLedger();
  const agent = new NodeClient({
    url: "ws://example.invalid/v1/connect",
    nodeId: "ts-node-1",
    businessLine: "demo",
    endUser: "alice",
    ledger,
    webSocket: WiredWS as unknown as typeof WebSocket,
  });

  agent.register({
    name: "echo",
    description: "Echo input",
    idempotent: true,
    risk: Risk.LOW,
    handler: (paramsJson) => {
      execCount++;
      return `echo:${paramsJson}`;
    },
  });

  agent.register({
    name: "slow",
    handler: async (_paramsJson, ctx) => {
      releaseSlow();
      await new Promise<void>((resolve) => {
        ctx.signal.addEventListener(
          "abort",
          () => {
            cancelObserved = true;
            resolve();
          },
          { once: true },
        );
      });
      return "done";
    },
  });

  const gotMsg = (pred: (m: NodeMessage) => boolean): Promise<NodeMessage> =>
    new Promise((resolve) => {
      const prev = activeWs.onSend;
      activeWs.onSend = (m) => {
        prev?.(m);
        if (pred(m)) resolve(m);
      };
    });

  agent.start();
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(activeWs.sent[0]?.msg.case, "hello");
  assert.equal(activeWs.sent[0]?.msg.value.capabilities.length, 2);

  activeWs.deliver(
    create(GatewayMessageSchema, { msg: { case: "welcome", value: create(WelcomeSchema, { nodeId: "ts-node-1", label: "mac" }) } }),
  );
  await agent.waitConnected();

  // First invoke + duplicate redelivery -> handler executes once, both return InvokeResult.
  const firstResult = gotMsg((m) => m.msg.case === "result" && m.msg.value.callId === "c1");
  const invokeMsg = create(GatewayMessageSchema, {
    msg: {
      case: "invoke",
      value: create(DispatchInvokeSchema, {
        callId: "c1",
        sessionId: "sess-1",
        execId: "exec-1",
        capability: "echo",
        paramsJson: new TextEncoder().encode(`{"msg":"hi"}`),
      }),
    },
  });
  activeWs.deliver(invokeMsg);
  const res1 = await firstResult;
  assert.equal(res1.msg.case, "result");
  assert.equal(execCount, 1);

  const replayResult = gotMsg((m) => m.msg.case === "result" && m.msg.value.callId === "c1");
  activeWs.deliver(invokeMsg);
  await replayResult;
  assert.equal(execCount, 1);

  // Cancel aborts in-flight handler.
  activeWs.deliver(
    create(GatewayMessageSchema, {
      msg: {
        case: "invoke",
        value: create(DispatchInvokeSchema, { callId: "c-slow", sessionId: "sess-1", execId: "exec-1", capability: "slow" }),
      },
    }),
  );
  await slowStarted;
  activeWs.deliver(create(GatewayMessageSchema, { msg: { case: "cancel", value: create(CancelSchema, { callId: "c-slow" }) } }));
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(cancelObserved, true);

  // ForgetSession purges ledger and replies with ForgetSessionAck.
  assert.ok(ledger.get("c1"));
  const forgetAck = gotMsg((m) => m.msg.case === "forgetAck");
  activeWs.deliver(
    create(GatewayMessageSchema, {
      msg: { case: "forgetSession", value: create(ForgetSessionSchema, { callId: "f1", sessionId: "sess-1" }) },
    }),
  );
  const ack = await forgetAck;
  assert.equal(ack.msg.case, "forgetAck");
  assert.equal(ack.msg.value.callId, "f1");
  assert.equal(ledger.get("c1"), undefined);

  agent.close();
});

test("MemoryNodeLedger enforces atomic monotonic (dispatchEpoch, deliveryNo) fencing", () => {
  assert.equal(NODE_SDK_VERSION, "0.2.0");

  const ledger = new MemoryNodeLedger();
  const c1 = ledger.claimStarted("call-fence", {
    state: "started",
    sessionId: "s1",
    updatedAtMs: 100,
    firstStartedAtMs: 100,
    dispatchEpoch: 2n,
    deliveryNo: 2n,
    commandBindingSha256: "h1",
  });
  assert.equal(c1.claimed, true);

  // Stale (dispatchEpoch, deliveryNo) cannot reclaim or overwrite completion.
  const stale = ledger.claimStarted("call-fence", {
    state: "started",
    sessionId: "s1",
    updatedAtMs: 110,
    dispatchEpoch: 2n,
    deliveryNo: 1n,
    commandBindingSha256: "h1",
  });
  assert.equal(stale.claimed, false);
  assert.equal(stale.existing?.deliveryNo, 2n);

  // Stale completeStarted is fenced off fail-closed.
  assert.throws(
    () =>
      ledger.completeStarted("call-fence", {
        state: "done",
        sessionId: "s1",
        updatedAtMs: 115,
        dispatchEpoch: 1n,
        deliveryNo: 9n,
        commandBindingSha256: "h1",
      }),
    /node ledger claim lost/,
  );
  assert.equal(ledger.get("call-fence")?.state, "started");

  // Matching delivery completes cleanly.
  ledger.completeStarted("call-fence", {
    state: "done",
    sessionId: "s1",
    updatedAtMs: 120,
    dispatchEpoch: 2n,
    deliveryNo: 2n,
    commandBindingSha256: "h1",
  });
  assert.equal(ledger.get("call-fence")?.state, "done");
});

test("gatewayFromJSON decodes valid frames and rejects unknown fields, alias collisions, and multiple oneofs", () => {
  const ok = gatewayFromJSON({ welcome: { nodeId: "n1", label: "mac" } });
  assert.equal(ok.msg.case, "welcome");
  assert.equal(ok.msg.value.nodeId, "n1");
  assert.equal(ok.msg.value.label, "mac");

  // Unknown nested and top-level fields must fail closed.
  assert.throws(() => gatewayFromJSON({ welcome: { nodeId: "n1", unknownField: true } }));
  assert.throws(() => gatewayFromJSON({ unknownTop: {} }));
  assert.throws(() => gatewayFromJSON({ connected: { nodeId: "n1", unknownField: true } }));

  // camelCase / snake_case alias collisions must fail closed.
  assert.throws(() => gatewayFromJSON({ welcome: { nodeId: "n1", node_id: "n2" } }), /duplicate field alias/);
  assert.throws(() => gatewayFromJSON({ resultAck: { callId: "c1" }, result_ack: { callId: "c2" } }), /duplicate field alias/);

  // Multiple oneof members must fail closed.
  assert.throws(() => gatewayFromJSON({ welcome: { nodeId: "n1" }, cancel: { callId: "c1" } }), /multiple oneof fields/);
});
