import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";
import { ModelGatewayClient, ModelGatewayError } from "../src/modelgw.js";

test("ModelGatewayClient unary, stream, snapshot, speech, and cancel", async () => {
  const srv = createServer(async (req, res) => {
    const auth = req.headers.authorization;
    if (auth !== "Bearer step-tok") {
      res.writeHead(401, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          error: { code: "invalid_api_key", message: "bad token" },
        }),
      );
      return;
    }
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    const body = Buffer.concat(chunks);

    if (req.url === "/v2/model/chat/completions" && req.method === "POST") {
      const parsed = JSON.parse(body.toString("utf8")) as { stream?: boolean };
      if (!parsed.stream) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "c1",
            object: "chat.completion",
            created: 1,
            model: "m1",
            choices: [
              {
                index: 0,
                message: { role: "assistant", content: "ok" },
                finish_reason: "stop",
              },
            ],
          }),
        );
        return;
      }
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      res.write(
        'data: {"id":"c2","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{"content":"he"},"finish_reason":null}]}\n',
      );
      res.write(
        'data: {"id":"c2","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{"content":"llo"},"finish_reason":"stop"}]}\n',
      );
      res.end("data: [DONE]\n");
      return;
    }
    if (req.url === "/v2/model/snapshots" && req.method === "POST") {
      res.writeHead(201, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ uri: "artifact://snap-1" }));
      return;
    }
    if (req.url === "/v2/model/snapshots/snap-1" && req.method === "GET") {
      res.writeHead(200, { "Content-Type": "application/octet-stream" });
      res.end(Buffer.from("snap-bytes"));
      return;
    }
    if (req.url === "/v2/model/speech/transcribe" && req.method === "POST") {
      assert.equal(body.toString("utf8"), "audio-bytes");
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ text: "spoken" }));
      return;
    }
    if (req.url === "/v2/model/speech/synthesize" && req.method === "POST") {
      assert.deepEqual(JSON.parse(body.toString("utf8")), { text: "say hi" });
      res.writeHead(200, { "Content-Type": "audio/wav" });
      res.end(Buffer.from("RIFFwav"));
      return;
    }
    if (req.url === "/v2/model/streams/k1/cancel" && req.method === "POST") {
      assert.equal(req.headers["x-yanshi-stream-generation"], "7");
      res.writeHead(204);
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", resolve));
  const addr = srv.address();
  assert(addr && typeof addr === "object");
  const client = new ModelGatewayClient(`http://127.0.0.1:${addr.port}`);
  try {
    const unary = await client.chatCompletions("step-tok", {
      model: "m1",
      messages: [{ role: "user", content: "hi" }],
    });
    assert.equal(unary.choices[0]?.message?.content, "ok");

    let text = "";
    for await (const chunk of client.streamChatCompletions("step-tok", {
      model: "m1",
      messages: [{ role: "user", content: "hi" }],
    })) {
      text += chunk.choices[0]?.delta?.content ?? "";
    }
    assert.equal(text, "hello");

    const ref = await client.putSnapshot("step-tok", new TextEncoder().encode("snap-bytes"));
    assert.equal(ref, "artifact://snap-1");
    const snap = await client.getSnapshot("step-tok", ref);
    assert.equal(new TextDecoder().decode(snap), "snap-bytes");

    const heard = await client.transcribe("step-tok", new TextEncoder().encode("audio-bytes"));
    assert.equal(heard, "spoken");
    const wav = await client.synthesize("step-tok", "say hi");
    assert.equal(new TextDecoder().decode(wav), "RIFFwav");
    await client.cancelStream("step-tok", "k1", 7);

    await assert.rejects(
      () => client.transcribe("bad", new Uint8Array([1])),
      (err: unknown) => err instanceof ModelGatewayError && err.status === 401 && err.code === "invalid_api_key",
    );
  } finally {
    srv.close();
  }
});
