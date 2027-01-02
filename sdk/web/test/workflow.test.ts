import { describe, it } from "node:test";
import assert from "node:assert/strict";

import { DecideContext, Workflow, WorkflowRunner, bindIntent } from "../src/index.js";

function decidePayload(opts?: {
  stateRev?: string;
  consumedSeq?: string;
  factsThrough?: string;
  newFacts?: Record<string, unknown>[];
  effectResults?: Record<string, unknown>[];
  exactSnapshot?: string;
  exactSnapshotArtifactRef?: string;
  bizVersion?: string;
  bizStateVersion?: string;
  capabilities?: Record<string, unknown>[];
}): Record<string, unknown> {
  const payload: Record<string, unknown> = {
    sessionId: "ses_1",
    execId: "exec_1",
    bizVersion: opts?.bizVersion ?? "v1",
    execEpoch: "1",
    stateRev: opts?.stateRev ?? "0",
    consumedSeq: opts?.consumedSeq ?? "0",
    factsThrough: opts?.factsThrough ?? "1",
    stepToken: "tok_step",
    newFacts: opts?.newFacts ?? [
      {
        id: "ev1",
        sessionId: "ses_1",
        seq: "1",
        inputAccepted: { execId: "exec_1", input: [{ text: { text: "transfer 500" } }] },
      },
    ],
    effectResults: opts?.effectResults ?? [],
    capabilities: opts?.capabilities ?? [{ capabilityId: "transfer", capabilityVersion: "2" }],
  };
  if (opts?.exactSnapshot) payload.exactSnapshot = opts.exactSnapshot;
  if (opts?.exactSnapshotArtifactRef) payload.exactSnapshotArtifactRef = opts.exactSnapshotArtifactRef;
  if (opts?.bizStateVersion) payload.bizStateVersion = opts.bizStateVersion;
  return payload;
}

describe("L2 Workflow and EffectOutcome", () => {
  it("runs transfer approval workflow, binds effect IDs, and distinguishes SUCCEEDED vs UNKNOWN", async () => {
    const wf = new Workflow({ bizVersion: "v1", bizStateVersion: "s1" })
      .step("propose", async (ctx) => {
        ctx.sendDraft("Preparing transfer...");
        const version = ctx.capabilityVersion("transfer");
        const iid = await ctx.capability(
          "debit",
          "transfer",
          version,
          { recipient: "bank", resource: "acct-dst", texts: ["Transfer 500"] },
          { amount: "500" },
        );
        ctx.set("debit_intent", iid);
        ctx.set("prompt", ctx.lastUserText());
        ctx.waitEffects();
      })
      .step("settle", async (ctx) => {
        const iid = ctx.get<string>("debit_intent")!;
        const outcome = ctx.effectOutcome(iid);
        assert.ok(outcome);
        if (outcome.unknown) {
          await ctx.reply("Transfer outcome is UNKNOWN; verify bank ledger before retrying.");
          ctx.done();
          return;
        }
        const body = ctx.successfulInlineResult(iid);
        if (body) {
          await ctx.reply(`Settled for: ${ctx.get<string>("prompt")}`);
          ctx.done();
          return;
        }
        ctx.fail("transfer_failed_confirmed");
      });

    const runner = wf.runner();
    const p1 = await runner.handleDecide(DecideContext.fromPayload(decidePayload()));
    assert.equal(p1.control.kind, "EXECUTION_CONTROL_KIND_WAIT_EFFECTS");
    assert.equal(p1.barrier, "COMMIT_BARRIER_NO_UNCONSUMED_FACTS");
    assert.equal(p1.intents?.length, 1);
    assert.equal(p1.intents?.[0]?.capabilityVersion, "2");
    assert.ok(p1.newExactSnapshot);

    // SUCCEEDED path
    const p2Ok = await runner.handleDecide(
      DecideContext.fromPayload(
        decidePayload({
          stateRev: "1",
          consumedSeq: "1",
          factsThrough: "3",
          exactSnapshot: p1.newExactSnapshot,
          bizStateVersion: "s1",
          newFacts: [
            {
              id: "ev2",
              sessionId: "ses_1",
              seq: "2",
              proposalAccepted: {
                execId: "exec_1",
                proposalId: p1.proposalId,
                execEpoch: "1",
                stateRev: "1",
                consumedSeq: "1",
                effectIds: ["eff_bank_1"],
                controlKind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
              },
            },
            {
              id: "ev3",
              sessionId: "ses_1",
              seq: "3",
              effectEvidenceRecorded: {
                effectId: "eff_bank_1",
                outcomeKnowledge: "OUTCOME_KNOWLEDGE_SUCCEEDED",
                cancelDisposition: "CANCEL_DISPOSITION_NONE",
                evidenceRef: "artifact://res-1",
                evidenceSha256: "a".repeat(64),
              },
            },
          ],
          effectResults: [
            {
              effectId: "eff_bank_1",
              evidenceRef: "artifact://res-1",
              evidenceSha256: "a".repeat(64),
              inlineBody: { content: [{ text: { text: "settled" } }] },
            },
          ],
        }),
      ),
    );
    assert.equal(p2Ok.control.kind, "EXECUTION_CONTROL_KIND_DONE");
    const okParams = JSON.parse(Buffer.from(p2Ok.intents![0]!.paramsJson!, "base64").toString("utf8")) as { text: string };
    assert.equal(okParams.text, "Settled for: transfer 500");

    // UNKNOWN path
    const p2Unk = await runner.handleDecide(
      DecideContext.fromPayload(
        decidePayload({
          stateRev: "1",
          consumedSeq: "1",
          factsThrough: "3",
          exactSnapshot: p1.newExactSnapshot,
          bizStateVersion: "s1",
          newFacts: [
            {
              id: "ev2",
              sessionId: "ses_1",
              seq: "2",
              proposalAccepted: {
                execId: "exec_1",
                proposalId: p1.proposalId,
                execEpoch: "1",
                stateRev: "1",
                consumedSeq: "1",
                effectIds: ["eff_bank_1"],
                controlKind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
              },
            },
            {
              id: "ev3",
              sessionId: "ses_1",
              seq: "3",
              effectEvidenceRecorded: {
                effectId: "eff_bank_1",
                outcomeKnowledge: "OUTCOME_KNOWLEDGE_UNKNOWN",
                cancelDisposition: "CANCEL_DISPOSITION_NONE",
              },
            },
          ],
        }),
      ),
    );
    assert.equal(p2Unk.control.kind, "EXECUTION_CONTROL_KIND_DONE");
    const unkParams = JSON.parse(Buffer.from(p2Unk.intents![0]!.paramsJson!, "base64").toString("utf8")) as { text: string };
    assert.match(unkParams.text, /UNKNOWN/);
  });

  it("supports branch, deterministic parallel fan-out, spillover > 64 KiB, and strict checkpoint rejection", async () => {
    const blobs = new Map<string, Uint8Array>();
    const wf = new Workflow({ bizVersion: "v1", bizStateVersion: "s1" })
      .branch("route", () => "fanout")
      .parallel("fanout", {
        b: async (ctx) => {
          await ctx.capability("k", "cap_b", "1", { recipient: "r", resource: "res_b" }, { x: 2 });
        },
        a: async (ctx) => {
          ctx.set("big", "x".repeat(70_000));
          await ctx.capability("k", "cap_a", "1", { recipient: "r", resource: "res_a" }, { x: 1 });
        },
      })
      .step("finish", async (ctx) => {
        const big = ctx.get<string>("big")!;
        await ctx.reply(`len=${big.length}`);
      });

    const runner = new WorkflowRunner(wf, {
      uploader: (sid, pid, data) => {
        const ref = `artifact://${sid}-${pid}`;
        blobs.set(ref, data);
        return ref;
      },
      reader: (_sid, ref) => blobs.get(ref)!,
    });

    const p1 = await runner.handleDecide(DecideContext.fromPayload(decidePayload()));
    assert.equal(p1.control.kind, "EXECUTION_CONTROL_KIND_CONTINUE");

    const p2 = await runner.handleDecide(
      DecideContext.fromPayload(
        decidePayload({
          stateRev: "1",
          consumedSeq: "1",
          factsThrough: "2",
          exactSnapshot: p1.newExactSnapshot,
          bizStateVersion: "s1",
          newFacts: [
            {
              id: "ev2",
              sessionId: "ses_1",
              seq: "2",
              proposalAccepted: {
                execId: "exec_1",
                proposalId: p1.proposalId,
                execEpoch: "1",
                stateRev: "1",
                consumedSeq: "1",
                controlKind: "EXECUTION_CONTROL_KIND_CONTINUE",
              },
            },
          ],
        }),
      ),
    );
    assert.equal(p2.control.kind, "EXECUTION_CONTROL_KIND_WAIT_EFFECTS");
    assert.deepEqual(
      p2.intents?.map((i) => i.capabilityId),
      ["cap_a", "cap_b"],
    );
    assert.equal(p2.newExactSnapshot, undefined);
    assert.ok(p2.newExactSnapshotArtifactRef?.startsWith("artifact://"));

    const p3 = await runner.handleDecide(
      DecideContext.fromPayload(
        decidePayload({
          stateRev: "2",
          consumedSeq: "2",
          factsThrough: "3",
          exactSnapshotArtifactRef: p2.newExactSnapshotArtifactRef,
          bizStateVersion: "s1",
          newFacts: [
            {
              id: "ev3",
              sessionId: "ses_1",
              seq: "3",
              proposalAccepted: {
                execId: "exec_1",
                proposalId: p2.proposalId,
                execEpoch: "1",
                stateRev: "2",
                consumedSeq: "2",
                effectIds: ["eff_a", "eff_b"],
                controlKind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS",
              },
            },
          ],
        }),
      ),
    );
    assert.equal(p3.control.kind, "EXECUTION_CONTROL_KIND_DONE");
    const out = JSON.parse(Buffer.from(p3.intents![0]!.paramsJson!, "base64").toString("utf8")) as { text: string };
    assert.equal(out.text, "len=70000");

    // Duplicate keys in checkpoint must fail closed.
    const dupSnap = Buffer.from('{"cursor":1,"cursor":1,"completed":{"route":true},"values":{},"proposal_id":"p"}').toString("base64");
    await assert.rejects(
      runner.handleDecide(
        DecideContext.fromPayload(
          decidePayload({
            stateRev: "1",
            consumedSeq: "1",
            factsThrough: "2",
            exactSnapshot: dupSnap,
            bizStateVersion: "s1",
            newFacts: [
              {
                id: "ev2",
                sessionId: "ses_1",
                seq: "2",
                proposalAccepted: {
                  execId: "exec_1",
                  proposalId: "p",
                  execEpoch: "1",
                  stateRev: "1",
                  consumedSeq: "1",
                  controlKind: "EXECUTION_CONTROL_KIND_CONTINUE",
                },
              },
            ],
          }),
        ),
      ),
      /duplicate json object key/,
    );
  });

  it("mounts as a Fetch handler with incremental NDJSON draft streaming", async () => {
    const wf = new Workflow({ bizVersion: "v1", bizStateVersion: "s1" }).step("answer", async (ctx) => {
      ctx.sendDraft("Working...");
      await ctx.reply(`Echo: ${ctx.lastUserText()}`);
    });
    const fetchHandler = wf.fetch();
    const resp = await fetchHandler(
      new Request("http://decider.local/decide", {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/x-ndjson" },
        body: JSON.stringify(decidePayload()),
      }),
    );
    assert.equal(resp.status, 200);
    const lines = (await resp.text())
      .trim()
      .split("\n")
      .map((l) => JSON.parse(l) as Record<string, unknown>);
    assert.deepEqual(lines[0], { delta: { text: "Working..." } });
    assert.equal((lines[1]?.proposal as ProposalJSON)?.control?.kind, "EXECUTION_CONTROL_KIND_DONE");
  });

  it("bindIntent rejects top-level and nested duplicate JSON keys fail-closed", async () => {
    const target = { recipient: "bank", resource: "acct-dst" };
    for (const raw of ['{"a":1,"a":2}', '{"nested":{"x":1,"x":2}}']) {
      await assert.rejects(
        bindIntent(
          {
            intentId: "in_dup",
            kind: "EFFECT_KIND_CAPABILITY",
            paramsJson: Buffer.from(raw, "utf8").toString("base64"),
          },
          target,
        ),
        /duplicate json object key/,
      );
    }

    const bound = await bindIntent(
      {
        intentId: "in_ok",
        kind: "EFFECT_KIND_CAPABILITY",
        paramsJson: Buffer.from('{"nested":{"x":1,"y":2}}', "utf8").toString("base64"),
      },
      target,
    );
    assert.equal(bound.safetyProjection?.recipient, "bank");
    assert.match(bound.safetyProjection?.payloadSha256 ?? "", /^[0-9a-f]{64}$/);
  });
});

interface ProposalJSON {
  control?: { kind?: string };
}
