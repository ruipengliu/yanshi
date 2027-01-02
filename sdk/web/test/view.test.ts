import assert from "node:assert/strict";
import { test } from "node:test";
import { create } from "@bufbuild/protobuf";
import { EffectKind, EventSchema, ExecutionControlKind } from "../src/gen/yanshi/v1/event_pb.js";
import { LiveDeltaSchema } from "../src/gen/yanshi/v1/control_pb.js";
import { Draft, inputText, replyText } from "../src/view.js";

function delta(partial: Parameters<typeof create<typeof LiveDeltaSchema>>[1]) {
  return create(LiveDeltaSchema, partial);
}

test("Draft accumulates ordinary deltas, replaces on snapshot, and clears on end", () => {
  const d = new Draft();
  assert.equal(d.active, false);
  assert.equal(d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 1n, text: "hel", reasoning: "th" })), true);
  assert.equal(d.active, true);
  assert.equal(d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 1n, text: "lo", reasoning: "ink" })), true);
  assert.equal(d.text, "hello");
  assert.equal(d.reasoning, "think");
  assert.equal(d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 1n, text: "snapshot", snapshot: true })), true);
  assert.equal(d.text, "snapshot");
  assert.equal(d.reasoning, "");
  assert.equal(d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 1n, end: true })), true);
  assert.equal(d.active, false);
});

test("Draft clears on output effectDispatched, output effectCancelRequested, executionSuspended, and ignores ended executions", () => {
  const d = new Draft();
  d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 2n, text: "draft" }));
  assert.equal(
    d.onEvent(
      create(EventSchema, {
        sessionId: "s",
        seq: 3n,
        payload: {
          case: "effectDispatched",
          value: {
            effectId: "eff1",
            kind: EffectKind.OUTPUT,
            disclosure: { case: "output", value: { execId: "e1", paramsJson: new TextEncoder().encode('{"text":"ok"}') } },
          },
        },
      }),
    ),
    true,
  );
  assert.equal(d.active, false);
  // Late delta from before committed seq 3 is ignored.
  assert.equal(d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 2n, text: "stale" })), false);

  d.onDelta(delta({ sessionId: "s", execId: "e2", execEpoch: 1n, afterSeq: 3n, text: "wait" }));
  assert.equal(
    d.onEvent(
      create(EventSchema, {
        sessionId: "s",
        seq: 4n,
        payload: { case: "effectCancelRequested", value: { effectId: "eff2", kind: EffectKind.OUTPUT, execId: "e2" } },
      }),
    ),
    true,
  );
  assert.equal(d.active, false);

  d.onDelta(delta({ sessionId: "s", execId: "e3", execEpoch: 1n, afterSeq: 4n, text: "pause" }));
  assert.equal(
    d.onEvent(create(EventSchema, { sessionId: "s", seq: 5n, payload: { case: "executionSuspended", value: { execId: "e3" } } })),
    true,
  );
  assert.equal(d.active, false);

  // Terminal proposalAccepted(DONE) marks the execution ended.
  d.onDelta(delta({ sessionId: "s", execId: "e4", execEpoch: 1n, afterSeq: 5n, text: "done" }));
  assert.equal(
    d.onEvent(
      create(EventSchema, {
        sessionId: "s",
        seq: 6n,
        payload: { case: "proposalAccepted", value: { execId: "e4", controlKind: ExecutionControlKind.DONE } },
      }),
    ),
    true,
  );
  assert.equal(d.active, false);
  assert.equal(d.onDelta(delta({ sessionId: "s", execId: "e4", execEpoch: 1n, afterSeq: 6n, text: "late" })), false);
});

test("Draft honors stream cancellation for matching generation", () => {
  const d = new Draft();
  d.onDelta(delta({ sessionId: "s", execId: "e1", execEpoch: 1n, afterSeq: 1n, streamId: "st", generation: 2n, chunkSeq: 1n, text: "hi" }));
  assert.equal(d.key, "st/2");
  assert.equal(d.onStreamCancelled({ streamId: "st", generation: 1n } as never), false);
  assert.equal(d.active, true);
  assert.equal(d.onStreamCancelled({ streamId: "st", generation: 2n } as never), true);
  assert.equal(d.active, false);
});

test("replyText and inputText extract UTF-8 text from v2 events", () => {
  const out = create(EventSchema, {
    sessionId: "s",
    seq: 1n,
    payload: {
      case: "effectDispatched",
      value: {
        effectId: "eff1",
        kind: EffectKind.OUTPUT,
        disclosure: { case: "output", value: { paramsJson: new TextEncoder().encode('{"text":"hello"}') } },
      },
    },
  });
  assert.equal(replyText(out), "hello");

  const bad = create(EventSchema, {
    sessionId: "s",
    seq: 2n,
    payload: {
      case: "effectDispatched",
      value: {
        effectId: "eff2",
        kind: EffectKind.OUTPUT,
        disclosure: { case: "output", value: { paramsJson: new Uint8Array([0xff, 0xfe]) } },
      },
    },
  });
  assert.equal(replyText(bad), undefined);

  const inp = create(EventSchema, {
    sessionId: "s",
    seq: 3n,
    payload: { case: "inputAccepted", value: { input: [{ kind: { case: "text", value: { text: "world" } } }] } },
  });
  assert.equal(inputText(inp), "world");
});
