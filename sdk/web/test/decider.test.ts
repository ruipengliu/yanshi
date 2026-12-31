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
  outputIntent,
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
  assert.equal(rejBody.rejectionCode, "unsupported_mandatory_kind");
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
