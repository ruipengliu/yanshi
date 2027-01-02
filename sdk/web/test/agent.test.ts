import assert from "node:assert/strict";
import test from "node:test";
import { SimpleAgent } from "../src/index.js";

test("SimpleAgent handles negotiate and streaming NDJSON decide", async () => {
  const agent = new SimpleAgent((text, draft) => {
    draft.sendDelta("draft:");
    return `echo:${text}`;
  });

  const negResp = await agent.fetch(
    new Request("http://localhost/negotiate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ protocolMajor: 1, guaranteeTier: "TIER_L0_MEDIATED" }),
    }),
  );
  assert.equal(negResp.status, 200);

  const decideResp = await agent.fetch(
    new Request("http://localhost/decide", {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/x-ndjson" },
      body: JSON.stringify({
        sessionId: "s1",
        execId: "e1",
        bizVersion: "v1",
        execEpoch: "1",
        stateRev: "0",
        factsThrough: "1",
        consumedSeq: "0",
        newFacts: [
          {
            sessionId: "s1",
            seq: "1",
            inputAccepted: { execId: "e1", input: [{ text: { text: "he" } }, { text: { text: "llo" } }] },
          },
        ],
      }),
    }),
  );
  assert.equal(decideResp.status, 200);
  const lines = (await decideResp.text())
    .trim()
    .split("\n")
    .map((l) => JSON.parse(l) as Record<string, unknown>);
  assert.deepEqual(lines[0], { delta: { text: "draft:" } });
  const proposal = lines[1]?.proposal as {
    intents?: Array<{ kind: string; recipient: string; safetyProjection: { texts: string[] } }>;
    control?: { kind: string };
  };
  assert.equal(proposal.intents?.[0]?.kind, "EFFECT_KIND_OUTPUT");
  assert.equal(proposal.intents?.[0]?.recipient, "end_user");
  assert.deepEqual(proposal.intents?.[0]?.safetyProjection.texts, ["echo:he\nllo"]);
  assert.equal(proposal.control?.kind, "EXECUTION_CONTROL_KIND_DONE");
});
