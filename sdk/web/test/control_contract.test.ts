import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fromJson, type JsonValue } from "@bufbuild/protobuf";
import {
  ErrorResponseSchema,
  Client,
  isStatus,
  RequestError,
  GetSessionResponseSchema,
  InputStatusResponseSchema,
  ListEventsResponseSchema,
  ListTargetsResponseSchema,
} from "../src/index.js";

const vectors = JSON.parse(readFileSync(new URL("../../../../testdata/control/contract.json", import.meta.url), "utf8")) as Record<
  "session" | "events" | "audit" | "targets" | "hit" | "miss" | "error",
  Record<string, JsonValue>
>;
const seq = 9007199254740993n;

test("control response projections preserve bigint values and pending approvals", () => {
  assert.equal(vectors.session.parent, undefined);
  const session = fromJson(GetSessionResponseSchema, vectors.session);
  assert.equal(session.parent, undefined);
  assert.equal(session.seq, seq);
  const execution = session.executions[0]!;
  assert.equal(execution.execEpoch, 2n ** 64n - 1n);
  assert.equal(execution.stateRev, seq - 1n);
  assert.deepEqual(
    execution.waitingAll.map((wait) => wait.effectId),
    ["a", "b"],
  );
  const page = fromJson(ListEventsResponseSchema, vectors.events);
  assert.equal(page.nextAfter, seq);
  assert.equal(page.events[0]?.seq, seq);
  assert.deepEqual(page.supersededExecs, ["e0", "e2"]);
  const audit = fromJson(ListEventsResponseSchema, vectors.audit);
  assert.equal(audit.nextAfter, 9007199254740991n);
  assert.equal(audit.auditThrough, 2n ** 64n - 1n);
  assert.equal(fromJson(ListTargetsResponseSchema, vectors.targets).targets[0]?.maxRevisions, 2n ** 64n - 1n);
});

test("input status and error classification use structured fields", () => {
  assert.deepEqual(vectors.miss, { found: false, asOfSeq: String(seq) });
  const miss = fromJson(InputStatusResponseSchema, vectors.miss);
  assert.equal(miss.found, false);
  assert.equal(miss.asOfSeq, seq);
  assert.equal(miss.effects, undefined);
  const hit = fromJson(InputStatusResponseSchema, vectors.hit);
  assert.equal(hit.found, true);
  assert.equal(hit.execEpoch, 2n ** 64n - 1n);
  assert.equal(hit.asOfSeq, seq);
  assert.equal(hit.acceptedSeq, seq - 1n);
  assert.equal(hit.effects?.dispatchedPending, 1);
  assert.equal(hit.effects?.succeeded, 0);
  assert.equal(hit.effects?.failedConfirmed, 0);
  assert.equal(hit.effects?.outcomeUnknown, 0);
  assert.equal(hit.effects?.conflictedReview, 0);
  assert.equal(hit.effects?.resumesWithPendingEffects, 0);
  for (const error of ["", "unrelated text", vectors.error.error!]) {
    const { code, reason } = fromJson(ErrorResponseSchema, { ...vectors.error, error });
    assert.equal(code, "conflict");
    assert.equal(reason, "input_accepted_more_than_once");
  }
});

test("HTTP input status uses fresh credentials and validates effect evidence", async () => {
  let calls = 0;
  let tokens = 0;
  const client = new Client({
    baseUrl: "https://gw/proxy?discard=1",
    tokenSource: () => `token-${++tokens}`,
    fetch: async (url, opts) => {
      const req = new URL(String(url));
      assert.equal(req.origin + req.pathname, "https://gw/proxy/v1/sessions/s%2F1/inputs");
      assert.equal(opts?.redirect, "error");
      assert.equal(opts?.credentials, "omit");
      assert.equal(opts?.cache, "no-store");
      assert.equal(new Headers(opts?.headers).get("Authorization"), `Bearer token-${++calls}`);
      const key = req.searchParams.get("input_id");
      assert.deepEqual([...req.searchParams.keys()], ["input_id"]);
      if (key === "i1") return Response.json(vectors.hit);
      if (key === "missing +&?") return Response.json(vectors.miss);
      return Response.json(vectors.error, { status: 409 });
    },
  });
  const hit = await client.getInputStatus("s/1", "i1");
  assert.equal(hit.execEpoch, 2n ** 64n - 1n);
  assert.equal(hit.acceptedSeq, seq - 1n);
  assert.equal(hit.effects?.dispatchedPending, 1);
  assert.equal(hit.effects?.succeeded, 0);
  assert.equal(hit.effects?.conflictedReview, 0);
  assert.equal(hit.sinceAcceptance?.attemptsWithoutPriorSuspend, 2);
  assert.equal(hit.sinceAcceptance?.effects?.dispatchedPending, 0);
  assert.equal(hit.sinceAcceptance?.effects?.conflictedReview, 0);
  assert.equal(hit.sinceAcceptance?.effects?.resumesWithPendingEffects, 0);
  const miss = await client.getInputStatus("s/1", "missing +&?");
  assert.equal(miss.asOfSeq, seq);
  assert.equal(miss.found, false);
  await assert.rejects(client.getInputStatus("s/1", "duplicate"), (err: unknown) => {
    assert.ok(err instanceof RequestError);
    assert.equal(err.status, 409);
    assert.ok(isStatus(err, "conflict", "input_accepted_more_than_once") && isStatus(err, "conflict"));
    assert.ok(!isStatus(err, "conflict", "wrong") && !isStatus(err, ""));
    assert.ok(!String(err).includes(String(vectors.error.error)));
    return true;
  });
  assert.equal(calls, 3);
});

test("input status fails closed on malformed responses, invalid baseUrl, and credential failure", async () => {
  const cfg = { baseUrl: "http://gw" };
  for (const doc of [
    { ...vectors.hit, inputId: "other" },
    { ...vectors.hit, effects: {} },
    { ...vectors.hit, effects: { dispatchedPending: 0, succeeded: 0, failedConfirmed: 0, outcomeUnknown: 0, conflictedReview: 0 } },
    {
      ...vectors.hit,
      effects: { dispatchedPending: 0, succeeded: 0, failedConfirmed: 0, outcomeUnknown: 0, resumesWithPendingEffects: 0 },
    },
    { ...vectors.hit, sinceAcceptance: {} },
    { ...vectors.hit, sinceAcceptance: { attemptsWithoutPriorSuspend: 0, effects: { dispatchedPending: 0 } } },
    {
      ...vectors.hit,
      sinceAcceptance: {
        attemptsWithoutPriorSuspend: 0,
        effects: { dispatchedPending: 0, succeeded: 0, failedConfirmed: 0, outcomeUnknown: 0, resumesWithPendingEffects: 0 },
      },
    },
    { ...vectors.hit, acceptedSeq: "0" },
    { ...vectors.hit, asOfSeq: "1" },
    { ...vectors.miss, effects: {} },
    { found: false },
    { ...vectors.miss, asOfSeq: 2 ** 54 },
    { ...vectors.miss, extra: 1 },
    { ...vectors.hit, extra: 1 },
    { ...vectors.hit, effects: { ...(vectors.hit.effects as Record<string, JsonValue>), extra: 1 } },
    { ...vectors.hit, sinceAcceptance: { ...(vectors.hit.sinceAcceptance as Record<string, JsonValue>), extra: 1 } },
    {
      ...vectors.hit,
      sinceAcceptance: {
        ...(vectors.hit.sinceAcceptance as Record<string, JsonValue>),
        effects: {
          ...((vectors.hit.sinceAcceptance as Record<string, Record<string, JsonValue>>).effects ?? {}),
          extra: 1,
        },
      },
    },
  ]) {
    const c = new Client({ ...cfg, fetch: async () => Response.json(doc) });
    await assert.rejects(c.getInputStatus("s", "i1"), /^Error: invalid input status response$/);
  }
  for (const raw of ['{"found":false,"found":false,"asOfSeq":"1"}', '{"found":false,"asOfSeq":"1","as_of_seq":"1"}', "[]", "null"]) {
    const c = new Client({
      ...cfg,
      fetch: async () => new Response(raw, { status: 200, headers: { "Content-Type": "application/json" } }),
    });
    await assert.rejects(c.getInputStatus("s", "i1"), /^Error: invalid input status response$/);
  }
  for (const badUrl of ["ws://gw/v1/connect", "http://user:pass@gw", "ftp://gw"]) {
    const c = new Client({ baseUrl: badUrl, fetch: async () => Response.json(vectors.miss) });
    await assert.rejects(c.getInputStatus("s", "i1"), /kernel transport failed/);
  }
  let sent = false;
  const c = new Client({
    ...cfg,
    token: "fallback",
    tokenSource: () => {
      throw new Error("secret");
    },
    fetch: async () => {
      sent = true;
      return Response.json({});
    },
  });
  await assert.rejects(c.getInputStatus("s", "i1"), /credentials unavailable/);
  assert.equal(sent, false);
});
