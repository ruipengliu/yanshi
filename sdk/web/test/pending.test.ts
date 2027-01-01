import assert from "node:assert/strict";
import { test } from "node:test";
import { create } from "@bufbuild/protobuf";
import { EventSchema, OutcomeKnowledge } from "../src/gen/yanshi/v1/event_pb.js";
import { PendingTracker, type PendingItem } from "../src/view.js";

test("PendingTracker tracks approvals, interactions, and 3-state effect ledger", () => {
  const snapshots: PendingItem[][] = [];
  const tracker = new PendingTracker(undefined, "s1", {
    onChange: (items) => snapshots.push(items),
  });

  // Ignore events from other sessions.
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "other",
        seq: 1n,
        payload: { case: "approvalRequested", value: { effectId: "eff-x", summary: "ignore" } },
      }),
    ),
    false,
  );

  // Approval requested and decided.
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 1n,
        payload: {
          case: "approvalRequested",
          value: { effectId: "eff-1", execId: "e1", execEpoch: 2n, summary: "Charge $50", deadline: { seconds: 100n, nanos: 0 } },
        },
      }),
    ),
    true,
  );
  assert.equal(tracker.items.length, 1);
  assert.equal(tracker.items[0]?.kind, "approval");

  // Interaction opened.
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 2n,
        payload: {
          case: "interactionOpened",
          value: {
            interactionId: "int-1",
            execId: "e1",
            kind: "question",
            version: 1n,
            responderScope: ["user"],
            payloadRef: "blob://1",
            deadline: { seconds: 200n, nanos: 0 },
          },
        },
      }),
    ),
    true,
  );
  assert.equal(tracker.items.length, 2);

  // Effect dispatched then recorded UNKNOWN.
  tracker.onEvent(
    create(EventSchema, {
      sessionId: "s1",
      seq: 3n,
      payload: {
        case: "effectDispatched",
        value: {
          effectId: "eff-1",
          adapterId: "stripe",
          capabilityVersion: "v1",
          recipient: "acct_1",
          deliveryNo: 1n,
          dispatchEpoch: 1n,
        },
      },
    }),
  );
  tracker.onEvent(
    create(EventSchema, {
      sessionId: "s1",
      seq: 4n,
      payload: {
        case: "effectEvidenceRecorded",
        value: { effectId: "eff-1", outcomeKnowledge: OutcomeKnowledge.UNKNOWN },
      },
    }),
  );
  assert.equal(tracker.effects.length, 1);
  assert.equal(tracker.effects[0]?.outcome, OutcomeKnowledge.UNKNOWN);
  assert.equal(tracker.effects[0]?.adapterId, "stripe");
  assert.equal(tracker.effects[0]?.dispatched, true);
  // Non-pending evidence clears any matching pending approval.
  assert.equal(tracker.items.length, 1);
  assert.equal(tracker.items[0]?.kind, "interaction");

  // Interaction responded clears remaining pending item.
  tracker.onEvent(
    create(EventSchema, {
      sessionId: "s1",
      seq: 5n,
      payload: { case: "interactionResponded", value: { interactionId: "int-1", version: 1n } },
    }),
  );
  assert.equal(tracker.items.length, 0);
  assert.ok(snapshots.length >= 4);

  // Effect cancellation marks effect cancelled.
  tracker.onEvent(
    create(EventSchema, {
      sessionId: "s1",
      seq: 6n,
      payload: { case: "effectCancelRequested", value: { effectId: "eff-2" } },
    }),
  );
  assert.equal(tracker.effects.find((e) => e.effectId === "eff-2")?.cancelled, true);

  // Closing the session clears any remaining pending approvals or interactions.
  tracker.onEvent(
    create(EventSchema, {
      sessionId: "s1",
      seq: 7n,
      payload: { case: "approvalRequested", value: { effectId: "eff-3", summary: "pending before close" } },
    }),
  );
  assert.equal(tracker.items.length, 1);
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 8n,
        payload: { case: "sessionClosed", value: { reason: "done" } },
      }),
    ),
    true,
  );
  assert.equal(tracker.items.length, 0);

  tracker.close();
  assert.deepEqual(tracker.items, []);
  assert.deepEqual(tracker.effects, []);
});
