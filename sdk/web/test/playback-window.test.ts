import assert from "node:assert/strict";
import { test } from "node:test";
import { create } from "@bufbuild/protobuf";
import { CallOutputAudioSchema, CallResponseDoneSchema } from "../src/gen/yanshi/v1/node_pb.js";
import { Playback } from "../src/playback.js";

function audio(seq: bigint, samples = 1) {
  return create(CallOutputAudioSchema, {
    generation: 1n,
    chunkSeq: seq,
    startSample: (seq - 1n) * BigInt(samples),
    endSample: seq * BigInt(samples),
    pcm: new Uint8Array(samples * 2),
  });
}

for (const [count, samples] of [
  [128, 1],
  [4, 131072],
] as const) {
  test(`缺片达到缓冲限制后按序交付并保守结算（${count} 片）`, () => {
    const p = new Playback(1n);
    p.accept(audio(1n, samples));
    for (let i = 0; i < count; i++) {
      const pieces = p.accept(audio(BigInt(i + 3), samples));
      assert.ok(pieces);
      assert.equal(pieces.length, i === count - 1 ? count : 0);
      pieces.forEach((piece, j) => assert.equal(piece.chunkSeq, BigInt(j + 3)));
    }
    assert.equal(p.accept(audio(2n, samples)), undefined);
    const last = BigInt(count + 3);
    assert.equal(p.accept(audio(last, samples))?.length, 1);
    p.finish(create(CallResponseDoneSchema, { totalChunks: last + 1n, totalSamples: (last + 1n) * BigInt(samples) }));
    p.settled = true;
    assert.equal(p.received, BigInt(samples));
    assert.equal(p.played, undefined);
    assert.equal(p.final, true);
    assert.deepEqual(p.missing(), [
      { fromSeq: 2n, throughSeq: 2n },
      { fromSeq: last + 1n, throughSeq: last + 1n },
    ]);
  });
}

test("缺片区间超出网关容量时不能声称终态完整", () => {
  const p = new Playback(1n);
  for (let i = 2n; i <= 600n; i += 2n) p.accept(audio(i));
  p.finish(create(CallResponseDoneSchema, { totalChunks: 600n, totalSamples: 600n }));
  p.settled = true;
  assert.equal(p.received, 0n);
  assert.equal(p.final, false);
  assert.equal(p.missing().length, 128);
  assert.equal(p.missing()[0]?.fromSeq, 1n);
});
