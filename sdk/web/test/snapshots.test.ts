import assert from "node:assert/strict";
import { test } from "node:test";
import { SnapshotClient, SnapshotError } from "../src/snapshots.js";

test("SnapshotClient uploads and downloads opaque snapshot bytes via /v1/snapshots", async () => {
  const calls: Array<{ url: string; method: string; auth: string | null }> = [];
  const stored = new Map<string, Uint8Array>();

  const fakeFetch: typeof fetch = async (input, init) => {
    const url = String(input);
    const method = init?.method ?? "GET";
    const headers = new Headers(init?.headers);
    calls.push({ url, method, auth: headers.get("Authorization") });

    if (method === "POST" && url === "https://gw.example/v1/snapshots") {
      const body = init?.body as Uint8Array;
      stored.set("snap-1", new Uint8Array(body));
      return new Response(JSON.stringify({ uri: "artifact://snap-1" }), {
        status: 201,
        headers: { "Content-Type": "application/json" },
      });
    }
    if (method === "GET" && url === "https://gw.example/v1/snapshots/snap-1") {
      const data = stored.get("snap-1");
      if (!data) return new Response("not found", { status: 404 });
      return new Response(new Uint8Array(data), {
        status: 200,
        headers: { "Content-Type": "application/octet-stream" },
      });
    }
    return new Response(JSON.stringify({ error: { code: "not_found", message: "missing" } }), {
      status: 404,
      headers: { "Content-Type": "application/json" },
    });
  };

  const client = new SnapshotClient("https://gw.example/", fakeFetch);
  const payload = new Uint8Array([1, 2, 3, 4]);
  const uri = await client.putSnapshot("step-tok-1", payload);
  assert.equal(uri, "artifact://snap-1");

  const got = await client.getSnapshot("step-tok-1", uri);
  assert.deepEqual(got, payload);
  assert.equal(calls[0]?.auth, "Bearer step-tok-1");
  assert.equal(calls[1]?.auth, "Bearer step-tok-1");

  await assert.rejects(
    client.getSnapshot("step-tok-1", "artifact://missing"),
    (err: unknown) => err instanceof SnapshotError && err.status === 404 && err.code === "not_found",
  );
});
