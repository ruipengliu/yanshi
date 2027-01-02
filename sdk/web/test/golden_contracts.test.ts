import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

import { DecideContext, Workflow, WorkflowRunner, matchEffectOutcome } from "../src/index.js";

const here = dirname(fileURLToPath(import.meta.url));
const repoRoot = resolve(here, "..", "..", "..", "..");

function loadTestdata<T>(...parts: string[]): T {
  return JSON.parse(readFileSync(resolve(repoRoot, "testdata", ...parts), "utf8")) as T;
}

describe("SSOT golden contracts", () => {
  it("verifies testdata/effects/outcomes.json states and inline completeness", () => {
    const doc = loadTestdata<{
      outcome_states: Array<{ name: string; proto: string }>;
      inline_completeness: Array<{
        name: string;
        effect_id: string;
        knowledge: string;
        evidence_ref: string;
        evidence_sha256: string;
        inline_omitted: boolean;
        has_body: boolean;
        is_error: boolean;
        truncated: boolean;
        want_complete: boolean;
      }>;
    }>("effects", "outcomes.json");

    for (const st of doc.outcome_states) {
      const ctx = DecideContext.fromPayload({
        sessionId: "ses_1",
        execId: "exec_1",
        bizVersion: "v1",
        execEpoch: "1",
        stateRev: "0",
        consumedSeq: "0",
        factsThrough: "1",
        newFacts: [
          {
            id: "ev1",
            sessionId: "ses_1",
            seq: "1",
            effectEvidenceRecorded: {
              effectId: "eff_state",
              outcomeKnowledge: st.proto,
            },
          },
        ],
      });
      const outcome = ctx.effectOutcome("eff_state");
      assert.ok(outcome, `missing outcome for ${st.proto}`);
      const matched = matchEffectOutcome(outcome, {
        pending: () => "pending",
        succeeded: () => "succeeded",
        failedConfirmed: () => "failed_confirmed",
        unknown: () => "unknown",
        conflictedReview: () => "conflicted_review",
      });
      assert.equal(matched, st.name);
    }

    for (const tc of doc.inline_completeness) {
      const inlineBody = tc.has_body ? { isError: tc.is_error, truncated: tc.truncated, content: [{ text: { text: "ok" } }] } : undefined;
      const ctx = DecideContext.fromPayload({
        sessionId: "ses_1",
        execId: "exec_1",
        bizVersion: "v1",
        execEpoch: "1",
        stateRev: "0",
        consumedSeq: "0",
        factsThrough: "1",
        newFacts: [
          {
            id: "ev1",
            sessionId: "ses_1",
            seq: "1",
            effectEvidenceRecorded: {
              effectId: tc.effect_id,
              outcomeKnowledge: tc.knowledge,
              evidenceRef: tc.evidence_ref,
              evidenceSha256: tc.evidence_sha256,
            },
          },
        ],
        effectResults: [
          {
            effectId: tc.effect_id,
            evidenceRef: tc.evidence_ref,
            evidenceSha256: tc.evidence_sha256,
            inlineOmitted: tc.inline_omitted,
            ...(inlineBody ? { inlineBody } : {}),
          },
        ],
      });
      assert.equal(ctx.successfulInlineResult(tc.effect_id) !== undefined, tc.want_complete, tc.name);
    }
  });

  it("verifies testdata/workflow/transitions.json deterministic IDs and fail-closed checkpoints", async () => {
    const doc = loadTestdata<{
      stable_ids: Array<{
        name: string;
        prefix: string;
        exec_id: string;
        state_rev: number;
        keys: string[];
        want_id: string;
      }>;
      invalid_checkpoints: Array<{ name: string; json: string }>;
    }>("workflow", "transitions.json");

    // Verify exact proposal_id derivation matches Go and Python byte-for-byte.
    const propCase = doc.stable_ids.find((s) => s.name === "proposal_step_initial")!;
    const wfProp = new Workflow({ bizVersion: "v1", bizStateVersion: "v1" }).step(propCase.keys[0]!, (s) => {
      s.done();
    });
    const prop = await new WorkflowRunner(wfProp).handleDecide(
      DecideContext.fromPayload({
        sessionId: "ses_1",
        execId: propCase.exec_id,
        bizVersion: "v1",
        execEpoch: "1",
        stateRev: String(propCase.state_rev),
        consumedSeq: "0",
        factsThrough: "0",
      }),
    );
    assert.equal(prop.proposalId, propCase.want_id);

    // Verify invalid checkpoints fail closed.
    const runner = new WorkflowRunner(new Workflow({ bizVersion: "v1", bizStateVersion: "v1" }).step("s1", (s) => s.done()));
    for (const tc of doc.invalid_checkpoints) {
      const ctx = DecideContext.fromPayload({
        sessionId: "ses_1",
        execId: "exec_1",
        bizVersion: "v1",
        bizStateVersion: "v1",
        execEpoch: "1",
        stateRev: "1",
        consumedSeq: "0",
        factsThrough: "0",
        exactSnapshot: Buffer.from(tc.json, "utf8").toString("base64"),
      });
      await assert.rejects(() => runner.handleDecide(ctx), tc.name);
    }
  });

  it("verifies testdata/errors/codes.json canonical schema", () => {
    const doc = loadTestdata<{
      codes: Array<{ key: string; http_status: number; http_code: string; retryable: boolean }>;
    }>("errors", "codes.json");
    assert.ok(doc.codes.length >= 10);
    const seen = new Set<string>();
    for (const row of doc.codes) {
      assert.ok(!seen.has(row.key), `duplicate error key ${row.key}`);
      seen.add(row.key);
      assert.ok(row.http_status >= 400 && row.http_status <= 599);
      assert.ok(row.http_code.length > 0);
      assert.equal("ws_code" in row, false);
    }
  });
});
