import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";

import {
  CONTENT_TYPE_JSON,
  CONTENT_TYPE_NDJSON,
  DeciderApp,
  DecideContext,
  PROTOCOL_MAJOR,
  ProposalBuilder,
  TIER_L0_MEDIATED,
  capabilityIntent,
  classifyEffectOutcome,
  defineCapability,
  matchEffectOutcome,
  outputIntent,
  type EffectOutcome,
} from "../src/index.js";

function sampleDecidePayload() {
  return {
    sessionId: "ses_ts_1",
    execId: "exec_1",
    bizVersion: "v1",
    execEpoch: "1",
    stateRev: "0",
    factsThrough: "2",
    consumedSeq: "0",
    newFacts: [
      {
        id: "e1",
        sessionId: "ses_ts_1",
        seq: "1",
        sessionCreated: { businessLine: "acme", endUser: "u1" },
      },
      {
        id: "e2",
        sessionId: "ses_ts_1",
        seq: "2",
        inputAccepted: {
          execId: "exec_1",
          inputId: "in_1",
          input: [{ text: { text: "hello yanshi" } }],
        },
      },
    ],
  };
}

test("DeciderApp negotiates v1 profile and rejects unknown mandatory kinds fail-closed", async () => {
  const app = new DeciderApp({
    decide: async (ctx) => new ProposalBuilder(ctx).done(),
  });

  const okResp = await app.fetch(
    new Request("http://decider.local/negotiate", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON },
      body: JSON.stringify({
        protocolMajor: PROTOCOL_MAJOR,
        guaranteeTier: TIER_L0_MEDIATED,
        requiredSemantics: ["strict_proposal_json", "effect_intents"],
      }),
    }),
  );
  assert.equal(okResp.status, 200);
  const okBody = (await okResp.json()) as Record<string, unknown>;
  assert.equal(okBody.protocolMajor, 1);
  assert.equal(okBody.rejectionCode, undefined);

  const rejectResp = await app.fetch(
    new Request("http://decider.local/negotiate", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON },
      body: JSON.stringify({
        protocolMajor: PROTOCOL_MAJOR,
        supportedMandatoryKinds: ["unknown.constraint"],
      }),
    }),
  );
  assert.equal(rejectResp.status, 422);
  const rejBody = (await rejectResp.json()) as Record<string, unknown>;
  assert.equal(rejBody.rejectionCode, "unsupported_mandatory_kinds");
});

test("DeciderApp handles unary JSON and streaming NDJSON decisions with JCS digests", async () => {
  const app = new DeciderApp({
    decide: async (ctx, draft) => {
      const msg = ctx.lastUserText();
      draft.sendDelta(`echo: ${msg}`, "thinking");
      const out = await outputIntent("out_1", "user:u1", `echo: ${msg}`);
      const cap = await capabilityIntent("cap_1", "lookup", "v1", "svc", "svc://lookup", { b: 2, a: 1 });
      return new ProposalBuilder(ctx)
        .snapshot(JSON.stringify({ seen: msg }))
        .addIntent(out)
        .addIntent(cap)
        .done();
    },
  });

  // Unary JSON
  const unaryResp = await app.fetch(
    new Request("http://decider.local/decide", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON, Accept: CONTENT_TYPE_JSON },
      body: JSON.stringify(sampleDecidePayload()),
    }),
  );
  assert.equal(unaryResp.status, 200);
  assert.equal(unaryResp.headers.get("content-type"), CONTENT_TYPE_JSON);
  const prop = (await unaryResp.json()) as Record<string, unknown>;
  assert.equal(prop.execId, "exec_1");
  assert.equal(prop.consumedSeq, "2");
  const intents = prop.intents as Record<string, unknown>[];
  assert.equal(intents.length, 2);
  assert.match((intents[0]!.safetyProjection as Record<string, string>).payloadSha256!, /^[0-9a-f]{64}$/);
  assert.match((intents[1]!.safetyProjection as Record<string, string>).payloadSha256!, /^[0-9a-f]{64}$/);

  // Streaming NDJSON
  const streamResp = await app.fetch(
    new Request("http://decider.local/decide", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON, Accept: CONTENT_TYPE_NDJSON },
      body: JSON.stringify(sampleDecidePayload()),
    }),
  );
  assert.equal(streamResp.status, 200);
  assert.equal(streamResp.headers.get("content-type"), CONTENT_TYPE_NDJSON);
  const lines = (await streamResp.text()).trim().split("\n");
  assert.equal(lines.length, 2);
  assert.deepEqual(JSON.parse(lines[0]!), { delta: { text: "echo: hello yanshi", reasoning: "thinking" } });
  const finalLine = JSON.parse(lines[1]!) as { proposal: Record<string, unknown> };
  assert.equal(finalLine.proposal.proposalId, prop.proposalId);
});

test("DeciderApp rejects non-contiguous fact windows and unknown mandatory constraints fail-closed", async () => {
  const app = new DeciderApp({
    decide: async (ctx) => new ProposalBuilder(ctx).done(),
  });

  // Gap in sequence numbers (seq 1 missing)
  const gapped = sampleDecidePayload();
  gapped.newFacts = [gapped.newFacts[1]!];
  const gapResp = await app.fetch(
    new Request("http://decider.local/decide", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON },
      body: JSON.stringify(gapped),
    }),
  );
  assert.equal(gapResp.status, 400);

  // Unknown mandatory constraint on incoming fact -> 422 fail-closed
  const constrained = sampleDecidePayload();
  (constrained.newFacts[1] as Record<string, unknown>).envelope = {
    mandatory: [{ kind: "vendor.secret_gate", version: 1, value: "" }],
  };
  const mandResp = await app.fetch(
    new Request("http://decider.local/decide", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON },
      body: JSON.stringify(constrained),
    }),
  );
  assert.equal(mandResp.status, 422);
});

const resultCases = JSON.parse(readFileSync(new URL("../../../../testdata/decider/results.json", import.meta.url), "utf8")) as {
  name: string;
  evidence: unknown[];
  results: unknown[];
  accepted: boolean;
}[];

for (const vector of resultCases) {
  test("successfulInlineResult: " + vector.name, () => {
    const newFacts = vector.evidence.map((effectEvidenceRecorded, i) => ({ sessionId: "s", seq: i + 1, effectEvidenceRecorded }));
    const ctx = DecideContext.fromPayload({
      sessionId: "s",
      execId: "x",
      bizVersion: "v1",
      execEpoch: 1,
      factsThrough: newFacts.length,
      newFacts,
      effectResults: vector.results,
    });
    assert.equal(ctx.successfulInlineResult("pay") !== undefined, vector.accepted);
  });
}

const negotiationCases = JSON.parse(readFileSync(new URL("../../../../testdata/decider/negotiation.json", import.meta.url), "utf8")) as {
  name: string;
  tier?: string;
  mandatory?: string[];
  request: Record<string, unknown>;
  bytes?: number;
  status: number;
  code?: string;
}[];

for (const tc of negotiationCases) {
  test("negotiation contract: " + tc.name, async () => {
    const app = new DeciderApp({
      decide: async (ctx) => new ProposalBuilder(ctx).done(),
      guaranteeTier: tc.tier ?? TIER_L0_MEDIATED,
      supportedMandatoryKinds: tc.mandatory,
      validateMandatory: tc.mandatory ? () => true : undefined,
    });
    let body = JSON.stringify(tc.request);
    if (tc.bytes && body.length < tc.bytes) {
      body = body + " ".repeat(tc.bytes - body.length);
    }
    const resp = await app.fetch(
      new Request("http://decider.local/negotiate", {
        method: "POST",
        headers: { "Content-Type": CONTENT_TYPE_JSON },
        body,
      }),
    );
    assert.equal(resp.status, tc.status);
    if (tc.code) {
      const doc = (await resp.json()) as Record<string, unknown>;
      assert.equal(doc.rejectionCode, tc.code);
    }
  });
}

const decideCases = JSON.parse(readFileSync(new URL("../../../../testdata/decider/decide.json", import.meta.url), "utf8")) as {
  name: string;
  request: Record<string, unknown>;
  status: number;
}[];

for (const tc of decideCases) {
  test("decide contract: " + tc.name, async () => {
    const app = new DeciderApp({
      decide: async (ctx) => new ProposalBuilder(ctx).done(),
    });
    const resp = await app.fetch(
      new Request("http://decider.local/decide", {
        method: "POST",
        headers: { "Content-Type": CONTENT_TYPE_JSON },
        body: JSON.stringify(tc.request),
      }),
    );
    assert.equal(resp.status, tc.status);
  });
}

const streamCases = JSON.parse(readFileSync(new URL("../../../../testdata/decider/stream.json", import.meta.url), "utf8")) as {
  name: string;
  accept: string;
  size?: number;
  stream: boolean;
  terminal: boolean;
  overflow?: boolean;
}[];

for (const tc of streamCases) {
  test("stream contract: " + tc.name, async () => {
    let overflow = false;
    const app = new DeciderApp({
      decide: async (ctx, draft) => {
        draft.sendDelta("ok");
        if (tc.size) {
          try {
            draft.sendDelta("x".repeat(tc.size));
          } catch (err) {
            if (err instanceof RangeError) overflow = true;
            else throw err;
          }
        }
        return new ProposalBuilder(ctx).done();
      },
    });
    const resp = await app.fetch(
      new Request("http://decider.local/decide", {
        method: "POST",
        headers: { "Content-Type": CONTENT_TYPE_JSON, Accept: tc.accept },
        body: JSON.stringify(sampleDecidePayload()),
      }),
    );
    assert.equal(resp.status, 200);
    const text = await resp.text();
    assert.ok(Buffer.byteLength(text, "utf8") <= 8 * 1024 * 1024);
    assert.equal(resp.headers.get("content-type") === CONTENT_TYPE_NDJSON, tc.stream);
    assert.equal(text.includes('"proposalId"'), tc.terminal);
    assert.equal(overflow, tc.overflow ?? false);
  });
}

test("DeciderApp enforces fail-closed mandatory validation across config, malformed facts, async validators, and outgoing proposals", async () => {
  let called = 0;

  // 1. Declared mandatory kinds without validator -> 503 on both /negotiate and /decide
  const noValidatorApp = new DeciderApp({
    decide: async (ctx) => {
      called++;
      return new ProposalBuilder(ctx).done();
    },
    supportedMandatoryKinds: ["known"],
  });
  assert.equal(
    (
      await noValidatorApp.fetch(
        new Request("http://decider.local/negotiate", {
          method: "POST",
          headers: { "Content-Type": CONTENT_TYPE_JSON },
          body: JSON.stringify({ protocolMajor: 1, supportedMandatoryKinds: ["known"] }),
        }),
      )
    ).status,
    503,
  );
  const knownFact = sampleDecidePayload();
  (knownFact.newFacts[1] as Record<string, unknown>).envelope = {
    mandatory: [{ kind: "known", version: 1, value: "" }],
  };
  assert.equal(
    (
      await noValidatorApp.fetch(
        new Request("http://decider.local/decide", {
          method: "POST",
          headers: { "Content-Type": CONTENT_TYPE_JSON },
          body: JSON.stringify(knownFact),
        }),
      )
    ).status,
    503,
  );
  assert.equal(called, 0);

  // 2. Malformed mandatory container (object instead of array) -> 400, never calls decideFn
  const strictApp = new DeciderApp({
    decide: async (ctx) => {
      called++;
      return new ProposalBuilder(ctx).done();
    },
    supportedMandatoryKinds: ["known"],
    validateMandatory: () => true,
  });
  const malformedFact = sampleDecidePayload();
  (malformedFact.newFacts[1] as Record<string, unknown>).envelope = {
    mandatory: { kind: "known", version: 1 },
  };
  assert.equal(
    (
      await strictApp.fetch(
        new Request("http://decider.local/decide", {
          method: "POST",
          headers: { "Content-Type": CONTENT_TYPE_JSON },
          body: JSON.stringify(malformedFact),
        }),
      )
    ).status,
    400,
  );
  assert.equal(called, 0);

  // 3. Async validator returning Promise<false> or rejecting Promise -> 422, never calls decideFn
  for (const mode of ["false", "reject"] as const) {
    const asyncApp = new DeciderApp({
      decide: async (ctx) => {
        called++;
        return new ProposalBuilder(ctx).done();
      },
      supportedMandatoryKinds: ["known"],
      validateMandatory: async () => {
        if (mode === "false") return false;
        throw new Error("denied");
      },
    });
    assert.equal(
      (
        await asyncApp.fetch(
          new Request("http://decider.local/decide", {
            method: "POST",
            headers: { "Content-Type": CONTENT_TYPE_JSON },
            body: JSON.stringify(knownFact),
          }),
        )
      ).status,
      422,
    );
    assert.equal(called, 0);
  }

  // 4. Outgoing invalid proposal (empty object, wrong binding, invalid intent mandatory) -> 500
  const emptyPropApp = new DeciderApp({
    decide: async () => ({}) as never,
  });
  assert.equal(
    (
      await emptyPropApp.fetch(
        new Request("http://decider.local/decide", {
          method: "POST",
          headers: { "Content-Type": CONTENT_TYPE_JSON },
          body: JSON.stringify(sampleDecidePayload()),
        }),
      )
    ).status,
    500,
  );

  const badIntentMandatoryApp = new DeciderApp({
    decide: async (ctx) => {
      const out = await outputIntent("out_1", "user:u1", "hi");
      out.mandatory = [{ kind: "undeclared.kind", version: 1 }];
      return new ProposalBuilder(ctx).addIntent(out).done();
    },
    supportedMandatoryKinds: ["known"],
    validateMandatory: () => true,
  });
  assert.equal(
    (
      await badIntentMandatoryApp.fetch(
        new Request("http://decider.local/decide", {
          method: "POST",
          headers: { "Content-Type": CONTENT_TYPE_JSON },
          body: JSON.stringify(sampleDecidePayload()),
        }),
      )
    ).status,
    500,
  );
});

test("DeciderApp streams NDJSON deltas incrementally before decide finishes", async () => {
  let releaseDecide!: () => void;
  const gate = new Promise<void>((r) => {
    releaseDecide = r;
  });

  const app = new DeciderApp({
    decide: async (ctx, draft) => {
      draft.sendDelta("chunk-1", "thinking-1");
      await gate;
      draft.sendDelta("chunk-2");
      return new ProposalBuilder(ctx).done();
    },
  });

  const resp = await app.fetch(
    new Request("http://decider.local/decide", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON, Accept: CONTENT_TYPE_NDJSON },
      body: JSON.stringify(sampleDecidePayload()),
    }),
  );
  assert.equal(resp.status, 200);
  assert.equal(resp.headers.get("content-type"), CONTENT_TYPE_NDJSON);
  assert.ok(resp.body);

  const reader = resp.body.getReader();
  const dec = new TextDecoder();
  // First delta must arrive BEFORE gate is resolved.
  const first = await reader.read();
  assert.equal(first.done, false);
  const firstLine = JSON.parse(dec.decode(first.value).trim()) as { delta?: { text?: string; reasoning?: string } };
  assert.equal(firstLine.delta?.text, "chunk-1");
  assert.equal(firstLine.delta?.reasoning, "thinking-1");

  // Unblock decide and read remaining stream to EOF.
  releaseDecide();
  let rest = "";
  while (true) {
    const chunk = await reader.read();
    if (chunk.done) break;
    rest += dec.decode(chunk.value, { stream: true });
  }
  const lines = rest
    .split("\n")
    .filter((l) => l.trim().length > 0)
    .map((l) => JSON.parse(l) as Record<string, unknown>);
  assert.equal(lines.length, 2);
  assert.equal((lines[0]!.delta as { text?: string }).text, "chunk-2");
  assert.ok(lines[1]!.proposal);
});

test("classifyEffectOutcome, matchEffectOutcome, and ProposalBuilder WaitOrDoneJSON are exhaustive sum types", async () => {
  const baseOutcome = (overrides: Partial<EffectOutcome>): EffectOutcome => ({
    effectId: "eff_1",
    outcomeKnowledge: "OUTCOME_KNOWLEDGE_PENDING",
    cancelDisposition: "CANCEL_DISPOSITION_NONE",
    receiverReceiptId: "",
    dispatchEpoch: 1n,
    evidenceRef: "",
    evidenceSha256: "",
    evidenceMediaType: "",
    inlineOmitted: false,
    pending: false,
    succeeded: false,
    failedConfirmed: false,
    unknown: false,
    conflictedReview: false,
    ...overrides,
  });

  const body = { ok: true };
  const cases: { outcome: EffectOutcome; state: string; label: string }[] = [
    { outcome: baseOutcome({ outcomeKnowledge: "OUTCOME_KNOWLEDGE_PENDING", pending: true }), state: "pending", label: "pending" },
    {
      outcome: baseOutcome({ outcomeKnowledge: "OUTCOME_KNOWLEDGE_SUCCEEDED", succeeded: true, completeInlineBody: body }),
      state: "succeeded",
      label: "succeeded:true",
    },
    {
      outcome: baseOutcome({ outcomeKnowledge: "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED", failedConfirmed: true }),
      state: "failed_confirmed",
      label: "failed_confirmed",
    },
    { outcome: baseOutcome({ outcomeKnowledge: "OUTCOME_KNOWLEDGE_UNKNOWN", unknown: true }), state: "unknown", label: "unknown" },
    {
      outcome: baseOutcome({ outcomeKnowledge: "OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW", conflictedReview: true }),
      state: "conflicted_review",
      label: "conflicted_review",
    },
  ];

  for (const tc of cases) {
    const classified = classifyEffectOutcome(tc.outcome);
    assert.equal(classified.state, tc.state);
    if (classified.state === "succeeded") {
      assert.deepEqual(classified.completeInlineBody, body);
    }
    const dispatched = matchEffectOutcome(tc.outcome, {
      pending: () => "pending",
      succeeded: (_, inline) => `succeeded:${Boolean(inline?.ok)}`,
      failedConfirmed: () => "failed_confirmed",
      unknown: () => "unknown",
      conflictedReview: () => "conflicted_review",
    });
    assert.equal(dispatched, tc.label);
  }

  assert.throws(
    () => classifyEffectOutcome(baseOutcome({ outcomeKnowledge: "OUTCOME_KNOWLEDGE_UNSPECIFIED" })),
    /unrecognized outcome knowledge/,
  );

  const ctx = DecideContext.fromPayload(sampleDecidePayload());
  const built = [
    (await new ProposalBuilder(ctx).done().build()).control,
    (await new ProposalBuilder(ctx).continueRun().build()).control,
    (await new ProposalBuilder(ctx).waitEffects(["eff_1"]).build()).control,
    (await new ProposalBuilder(ctx).waitTimer("2027-01-01T00:00:00.000Z").build()).control,
    (await new ProposalBuilder(ctx).fail("business_error").build()).control,
  ];
  assert.deepEqual(built, [
    { kind: "EXECUTION_CONTROL_KIND_DONE" },
    { kind: "EXECUTION_CONTROL_KIND_CONTINUE" },
    { kind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS", effectIds: ["eff_1"] },
    { kind: "EXECUTION_CONTROL_KIND_WAIT_TIMER", resumeAt: "2027-01-01T00:00:00.000Z" },
    { kind: "EXECUTION_CONTROL_KIND_FAIL", failureCode: "business_error" },
  ]);
});

test("defineCapability derives JCS SafetyProjection and enforces version rules", async () => {
  const transfer = defineCapability<{ amount: string; to: string }>("transfer", "", (p) => ({
    recipient: "bank",
    resource: p.to,
    texts: [`Transfer ${p.amount}`],
    artifactRefs: ["artifact://memo"],
    externalUrls: ["https://bank.example/tx"],
    dataLabels: ["financial"],
  }));
  const ctx = DecideContext.fromPayload({
    ...sampleDecidePayload(),
    capabilities: [{ capabilityId: "transfer", capabilityVersion: "v2" }],
  });
  const intent = await transfer.intent("i1", { amount: "500", to: "acct-1" }, { ctx });
  assert.equal(intent.capabilityVersion, "v2");
  assert.equal(intent.recipient, "bank");
  assert.equal(intent.resource, "acct-1");
  assert.equal(intent.safetyProjection?.recipient, "bank");
  assert.match(intent.safetyProjection?.payloadSha256 ?? "", /^[0-9a-f]{64}$/);
  assert.deepEqual(intent.artifactRefs, ["artifact://memo"]);
  assert.deepEqual(intent.dataLabels, ["financial"]);

  await assert.rejects(transfer.intent("i1", { amount: "1", to: "a" }), /resolved version/);
  const pinned = defineCapability<{ amount: string }>("transfer", "v1", () => ({
    recipient: "bank",
    resource: "acct-1",
  }));
  await assert.rejects(pinned.intent("i1", { amount: "1" }, { ctx }), /version mismatch/);
});
