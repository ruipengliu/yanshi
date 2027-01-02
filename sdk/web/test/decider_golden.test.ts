import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { CONTENT_TYPE_JSON, DecideContext, DeciderApp, ProposalBuilder, cancelIntent } from "../src/index.js";

const golden = JSON.parse(readFileSync(new URL("../../../../testdata/decider/last_user_text.json", import.meta.url), "utf8")) as {
  version: number;
  last_user_text_cases: Array<{
    name: string;
    request: Record<string, unknown>;
    want: string;
  }>;
  cancel_intent_case: {
    intent_id: string;
    target_effect_id: string;
    want: Record<string, unknown>;
  };
};

test("DecideContext.lastUserText matches cross-language golden vectors", () => {
  assert.ok(golden.last_user_text_cases.length > 0);
  for (const tc of golden.last_user_text_cases) {
    const ctx = DecideContext.fromPayload(tc.request);
    assert.equal(ctx.lastUserText(), tc.want, tc.name);
  }
});

test("cancelIntent matches cross-language golden vector and supports custom recipient/resource", () => {
  const c = golden.cancel_intent_case;
  const got = cancelIntent(c.intent_id, c.target_effect_id);
  assert.deepEqual(got, c.want);

  const custom = cancelIntent("cancel-2", "eff_2", { recipient: "payments", resource: "pay://eff_2" });
  assert.equal(custom.recipient, "payments");
  assert.equal(custom.resource, "pay://eff_2");
  assert.equal(custom.safetyProjection?.recipient, "payments");
  assert.equal(custom.safetyProjection?.payloadSha256, "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a");
  assert.equal(custom.paramsJson, "e30=");
});

test("DecideContext sequence fields preserve exact bigint values above Number.MAX_SAFE_INTEGER", async () => {
  const epoch = 9007199254740993n;
  const rev = 9007199254740995n;
  const consumed = 9007199254740993n;
  const through = 9007199254740994n;

  const payload = {
    sessionId: "sess_bigint",
    execId: "exec_bigint",
    bizVersion: "v1",
    execEpoch: epoch.toString(),
    stateRev: rev.toString(),
    consumedSeq: consumed.toString(),
    factsThrough: through.toString(),
    newFacts: [
      {
        id: "evt_big",
        sessionId: "sess_bigint",
        seq: through.toString(),
        inputAccepted: {
          execId: "exec_bigint",
          inputId: "in_big",
          input: [{ text: { text: "big" } }],
        },
      },
    ],
  };

  const ctx = DecideContext.fromPayload(payload);
  assert.equal(ctx.execEpoch, epoch);
  assert.equal(ctx.stateRev, rev);
  assert.equal(ctx.consumedSeq, consumed);
  assert.equal(ctx.factsThrough, through);

  const built = await new ProposalBuilder(ctx).done().build();
  assert.equal(built.execEpoch, "9007199254740993");
  assert.equal(built.expectedStateRev, "9007199254740995");
  assert.equal(built.consumedSeq, "9007199254740994");

  const app = new DeciderApp({
    decide: async (dctx) => {
      assert.equal(dctx.execEpoch, epoch);
      assert.equal(dctx.stateRev, rev);
      assert.equal(dctx.consumedSeq, consumed);
      assert.equal(dctx.factsThrough, through);
      return new ProposalBuilder(dctx).done();
    },
  });
  const resp = await app.fetch(
    new Request("http://decider.local/decide", {
      method: "POST",
      headers: { "Content-Type": CONTENT_TYPE_JSON },
      body: JSON.stringify(payload),
    }),
  );
  assert.equal(resp.status, 200);
  const prop = (await resp.json()) as Record<string, unknown>;
  assert.equal(prop.execEpoch, "9007199254740993");
  assert.equal(prop.expectedStateRev, "9007199254740995");
  assert.equal(prop.consumedSeq, "9007199254740994");
});
