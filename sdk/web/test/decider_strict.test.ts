import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { DeciderApp, DecideContext, MAX_EXACT_SNAPSHOT_BYTES, ProposalBuilder } from "../src/decider.js";
import { readBoundedBytes } from "../src/http.js";
import { parseJsonRejectingDuplicateKeys } from "../src/jcs.js";

describe("DeciderApp duplicate key rejection and ProposalBuilder.exactSnapshotSpill", () => {
  it("rejects duplicate JSON object keys on /negotiate and /decide with 400", async () => {
    const app = new DeciderApp({
      decide: async (ctx) => new ProposalBuilder(ctx).done(),
    });

    const negResp = await app.fetch(
      new Request("http://decider.local/negotiate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: '{"protocolMajor":1,"protocolMajor":1,"protocolMinor":0}',
      }),
    );
    assert.equal(negResp.status, 400);

    const decResp = await app.fetch(
      new Request("http://decider.local/decide", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: '{"sessionId":"s1","execId":"e1","execId":"e2","bizVersion":"v1","execEpoch":"1","factsThrough":"0","consumedSeq":"0"}',
      }),
    );
    assert.equal(decResp.status, 400);
  });

  it("rejects duplicate nested keys in parseJsonRejectingDuplicateKeys while allowing floats", () => {
    const ok = parseJsonRejectingDuplicateKeys('{"pi":3.14159,"nested":{"a":1,"b":2}}') as { pi: number };
    assert.equal(ok.pi, 3.14159);
    assert.throws(() => parseJsonRejectingDuplicateKeys('{"nested":{"a":1,"a":2}}'), /duplicate json object key/);
    assert.throws(() => parseJsonRejectingDuplicateKeys('{"a":1} trailing'), /trailing JSON data/);
  });

  it("keeps snapshots <= 64 KiB inline and spills larger snapshots via uploader", async () => {
    const ctx = DecideContext.fromPayload({
      sessionId: "s1",
      execId: "e1",
      bizVersion: "v1",
      execEpoch: "1",
      stateRev: "0",
      factsThrough: "0",
      consumedSeq: "0",
    });

    const small = new Uint8Array(MAX_EXACT_SNAPSHOT_BYTES).fill(0x41);
    const inlineProp = await (await new ProposalBuilder(ctx).done().exactSnapshotSpill(small, "v1")).build();
    assert.ok(inlineProp.newExactSnapshot);
    assert.equal(inlineProp.newExactSnapshotArtifactRef, undefined);

    const big = new Uint8Array(MAX_EXACT_SNAPSHOT_BYTES + 1).fill(0x42);
    let capturedProposalId = "";
    const spilledProp = await (
      await new ProposalBuilder(ctx).done().exactSnapshotSpill(big, "v1", {
        uploader: (sessionId, proposalId, data) => {
          assert.equal(sessionId, "s1");
          assert.equal(data.byteLength, MAX_EXACT_SNAPSHOT_BYTES + 1);
          capturedProposalId = proposalId;
          return "artifact://snap-big";
        },
      })
    ).build();
    assert.equal(spilledProp.proposalId, capturedProposalId);
    assert.equal(spilledProp.newExactSnapshot, undefined);
    assert.equal(spilledProp.newExactSnapshotArtifactRef, "artifact://snap-big");
  });

  it("enforces streaming byte limits in readBoundedBytes", async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array(8));
        controller.enqueue(new Uint8Array(8));
        controller.close();
      },
    });
    await assert.rejects(() => readBoundedBytes(stream, 10), /too large/);
  });
});
