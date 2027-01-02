import assert from "node:assert/strict";
import test from "node:test";
import { create, fromBinary, toBinary } from "../../sdk/web/node_modules/@bufbuild/protobuf/dist/esm/index.js";
import {
  DispatchInvokeSchema,
  GatewayMessageSchema,
  NodeMessageSchema,
  WelcomeSchema,
} from "../../sdk/web/dist/src/gen/yanshi/v1/node_pb.js";
import { createDeviceNode } from "./node.mjs";

class LoopbackWS extends EventTarget {
  readyState = 0;
  OPEN = 1;
  CONNECTING = 0;
  CLOSED = 3;
  binaryType = "arraybuffer";
  sent = [];
  onSend;

  constructor() {
    super();
    queueMicrotask(() => {
      this.readyState = 1;
      this.dispatchEvent(new Event("open"));
    });
  }

  send(data) {
    const msg = fromBinary(NodeMessageSchema, data);
    this.sent.push(msg);
    this.onSend?.(msg);
  }

  deliver(gm) {
    const bytes = toBinary(GatewayMessageSchema, gm);
    this.dispatchEvent(
      new MessageEvent("message", { data: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) }),
    );
  }

  close() {
    this.readyState = 3;
    this.dispatchEvent(new Event("close"));
  }
}

test("Example 03 device node registers system_info and executes invocations", async () => {
  let ws;
  class CapturedWS extends LoopbackWS {
    constructor() {
      super();
      ws = this;
    }
  }

  const agent = createDeviceNode({
    url: "ws://127.0.0.1:8080/v1/connect",
    nodeId: "example-node",
    webSocket: CapturedWS,
  });

  agent.start();
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(ws.sent[0]?.msg.case, "hello");
  assert.equal(ws.sent[0]?.msg.value.capabilities[0]?.name, "system_info");

  ws.deliver(
    create(GatewayMessageSchema, {
      msg: { case: "welcome", value: create(WelcomeSchema, { nodeId: "example-node", label: "demo" }) },
    }),
  );
  await agent.waitConnected();

  const resultPromise = new Promise((resolve) => {
    ws.onSend = (m) => {
      if (m.msg.case === "result") resolve(m.msg.value);
    };
  });

  ws.deliver(
    create(GatewayMessageSchema, {
      msg: {
        case: "invoke",
        value: create(DispatchInvokeSchema, {
          callId: "ex-call-1",
          sessionId: "ex-sess",
          execId: "ex-exec",
          capability: "system_info",
        }),
      },
    }),
  );

  const res = await resultPromise;
  assert.equal(res.callId, "ex-call-1");
  assert.equal(res.isError, false);
  const parsed = JSON.parse(res.content[0].kind.value.text);
  assert.ok(typeof parsed.platform === "string" && parsed.platform.length > 0);

  agent.close();
});
