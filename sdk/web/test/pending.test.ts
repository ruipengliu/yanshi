import assert from "node:assert/strict";
import { test } from "node:test";
import { create } from "@bufbuild/protobuf";
import { EffectKind, EventSchema, ExecutionControlKind, OutcomeKnowledge } from "../src/gen/yanshi/v1/event_pb.js";
import { PendingTracker, type PendingItem } from "../src/view.js";

test("PendingTracker tracks approvals, interactions, and 3-state effect ledger", () => {
  const snapshots: PendingItem[][] = [];
  const tracker = new PendingTracker("s1", {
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

  // Interaction opened via EffectDispatched.
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 2n,
        payload: {
          case: "effectDispatched",
          value: {
            effectId: "int-1",
            adapterId: "interaction",
            capabilityVersion: "v1",
            kind: EffectKind.INTERACTION,
            disclosure: {
              case: "interaction",
              value: {
                execId: "e1",
                kind: "question",
                version: 1n,
                responderScope: ["user"],
                payloadRef: "blob://1",
                deadline: { seconds: 200n, nanos: 0 },
              },
            },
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
  assert.equal(tracker.effects.length, 2);
  const eff1 = tracker.effects.find((e) => e.effectId === "eff-1");
  assert.equal(eff1?.outcome, OutcomeKnowledge.UNKNOWN);
  assert.equal(eff1?.adapterId, "stripe");
  assert.equal(eff1?.dispatched, true);
  // Non-pending evidence clears any matching pending approval.
  assert.equal(tracker.items.length, 1);
  assert.equal(tracker.items[0]?.kind, "interaction");

  // Interaction responded clears remaining pending item.
  tracker.onEvent(
    create(EventSchema, {
      sessionId: "s1",
      seq: 5n,
      payload: {
        case: "effectEvidenceRecorded",
        value: {
          effectId: "int-1",
          factId: "resp-1",
          kind: EffectKind.INTERACTION,
          interactionVersion: 1n,
          outcomeKnowledge: OutcomeKnowledge.SUCCEEDED,
        },
      },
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

test("PendingTracker clears matching exec pending approvals and interactions on interrupt, FAIL, and redo", () => {
  const tracker = new PendingTracker("s1");
  const addApproval = (seq: bigint, effectId: string, execId: string) =>
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq,
        payload: { case: "approvalRequested", value: { effectId, execId, summary: effectId } },
      }),
    );
  const addInteraction = (seq: bigint, effectId: string, execId: string) =>
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq,
        payload: {
          case: "effectDispatched",
          value: {
            effectId,
            kind: EffectKind.INTERACTION,
            disclosure: {
              case: "interaction",
              value: { execId, version: 1n, deadline: { seconds: 100n, nanos: 0 } },
            },
          },
        },
      }),
    );

  // 1. executionInterrupted clears matching execId and public (execId === "") items, keeping other execId intact.
  addApproval(1n, "app-e1", "e1");
  addInteraction(2n, "int-e1", "e1");
  addInteraction(3n, "int-public", "");
  addApproval(4n, "app-e2", "e2");
  assert.equal(tracker.items.length, 4);
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 5n,
        payload: { case: "executionInterrupted", value: { execId: "e1" } },
      }),
    ),
    true,
  );
  assert.deepEqual(
    tracker.items.map((x) => (x.kind === "approval" ? x.effectId : x.interactionId)),
    ["app-e2"],
  );

  // 2. proposalAccepted(FAIL) clears matching execId items; non-FAIL proposals do not clear them.
  addInteraction(6n, "int-e2", "e2");
  addApproval(7n, "app-e3", "e3");
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 8n,
        payload: { case: "proposalAccepted", value: { execId: "e2", controlKind: ExecutionControlKind.CONTINUE } },
      }),
    ),
    false,
  );
  assert.equal(tracker.items.length, 3);
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 9n,
        payload: { case: "proposalAccepted", value: { execId: "e2", controlKind: ExecutionControlKind.FAIL } },
      }),
    ),
    true,
  );
  assert.deepEqual(
    tracker.items.map((x) => (x.kind === "approval" ? x.effectId : x.interactionId)),
    ["app-e3"],
  );

  // 3. inputAccepted with redoOf clears superseded exec pending items; ordinary inputAccepted does not.
  addInteraction(10n, "int-e3", "e3");
  addApproval(11n, "app-e4", "e4");
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 12n,
        payload: { case: "inputAccepted", value: { execId: "e4", inputId: "in-1", redoOf: "" } },
      }),
    ),
    false,
  );
  assert.equal(tracker.items.length, 3);
  assert.equal(
    tracker.onEvent(
      create(EventSchema, {
        sessionId: "s1",
        seq: 13n,
        payload: { case: "inputAccepted", value: { execId: "e5", inputId: "in-2", redoOf: "e3" } },
      }),
    ),
    true,
  );
  assert.deepEqual(
    tracker.items.map((x) => (x.kind === "approval" ? x.effectId : x.interactionId)),
    ["app-e4"],
  );
});
