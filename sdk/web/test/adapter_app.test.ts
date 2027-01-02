import assert from "node:assert/strict";
import { test } from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  AdapterApp,
  AdapterCapabilitySpecSchema,
  CancelDisposition,
  CancelMode,
  IdempotencyMode,
  JwksVerifier,
  MemoryReceiptDeduper,
  OutcomeKnowledge,
  ProofGuard,
  ReconcileMode,
  canonicalizeJSON,
  computeDataLabelsSha256,
  type ControlledExpectation,
  type ExecutionChecker,
} from "../src/index.js";

const enc = new TextEncoder();

function b64u(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString("base64url");
}

async function sha256Hex(s: string | Uint8Array): Promise<string> {
  const input = typeof s === "string" ? enc.encode(s) : s;
  const buf = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", input as BufferSource));
  return Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");
}

async function signJwt(keyPair: CryptoKeyPair, header: Record<string, unknown>, claims: Record<string, unknown>): Promise<string> {
  const p0 = b64u(enc.encode(JSON.stringify(header)));
  const p1 = b64u(enc.encode(JSON.stringify(claims)));
  const sig = new Uint8Array(await globalThis.crypto.subtle.sign({ name: "Ed25519" }, keyPair.privateKey, enc.encode(`${p0}.${p1}`)));
  return `${p0}.${p1}.${b64u(sig)}`;
}

async function buildSignedFixture(opts?: {
  nowMs?: number;
  deadlineOffsetSec?: number;
  approvalExpOffsetSec?: number;
  execJti?: string;
  approvalJti?: string;
  tamperParams?: boolean;
  badExecSig?: boolean;
}) {
  const appPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const execPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const wrongPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const appPub = new Uint8Array(await globalThis.crypto.subtle.exportKey("raw", appPair.publicKey));
  const execPub = new Uint8Array(await globalThis.crypto.subtle.exportKey("raw", execPair.publicKey));

  const nowMs = opts?.nowMs ?? Date.parse("2026-06-01T00:00:00Z");
  const nowSec = Math.floor(nowMs / 1000);
  const dlSec = nowSec + (opts?.deadlineOffsetSec ?? 60);
  const appExpSec = nowSec + (opts?.approvalExpOffsetSec ?? 120);

  const verifier = await JwksVerifier.fromJwks(
    {
      keys: [
        {
          kty: "OKP",
          crv: "Ed25519",
          alg: "EdDSA",
          use: "sig",
          kid: "app-1",
          x: b64u(appPub),
          yanshi_purpose: "approval_proof",
          yanshi_domain: "acme",
        },
        {
          kty: "OKP",
          crv: "Ed25519",
          alg: "EdDSA",
          use: "sig",
          kid: "exec-1",
          x: b64u(execPub),
          yanshi_purpose: "execution_proof",
          yanshi_domain: "acme",
        },
      ],
    },
    () => nowMs,
  );

  const paramsRaw = '{"amount":42}';
  const paramsSha = await sha256Hex(canonicalizeJSON(paramsRaw));
  const projInner = await sha256Hex(canonicalizeJSON(JSON.stringify({ recipient: "bank", payload_sha256: paramsSha })));
  const projSha = await sha256Hex(`yanshi.approval-projection.v1\0${projInner}sess-1\0pay`);
  const labelsSha = await computeDataLabelsSha256(["financial"]);

  const approvalJti = opts?.approvalJti ?? "app-jti-1";
  const execJti = opts?.execJti ?? "exec-jti-1";

  const approvalProof = await signJwt(
    appPair,
    { alg: "EdDSA", typ: "JWT", kid: "app-1" },
    {
      jti: approvalJti,
      purpose: "approval_proof",
      domain: "acme",
      aud: "adapter",
      iat: nowSec - 10,
      exp: appExpSec,
      effect_id: "eff-1",
      capability_version: "v1",
      resource: "acct-99",
      params_sha256: paramsSha,
      projection_sha256: projSha,
      approver: "alice",
      revocation_epoch: 1,
    },
  );

  const execExpSec = Math.min(dlSec, appExpSec, nowSec + 30);
  const executionProof = await signJwt(
    opts?.badExecSig ? wrongPair : execPair,
    { alg: "EdDSA", typ: "JWT", kid: "exec-1" },
    {
      jti: execJti,
      purpose: "execution_proof",
      domain: "acme",
      aud: "adapter",
      protocol_version: 1,
      iat: nowSec - 1,
      exp: execExpSec > nowSec - 1 ? execExpSec : nowSec,
      business_line: "acme",
      end_user: "u1",
      session_id: "sess-1",
      exec_id: "exec-1",
      effect_id: "eff-1",
      adapter_id: "pay-adapter",
      receiver_id: "rcvr-1",
      recipient: "bank",
      resource: "acct-99",
      operation: "charge",
      capability_id: "pay",
      capability_version: "v1",
      canonicalizer_version: "jcs-v1",
      params_sha256: paramsSha,
      projection_sha256: projSha,
      policy_version: "pol-1",
      data_labels_sha256: labelsSha,
      dispatch_epoch: 1,
      delivery_no: 1,
      session_seq: 5,
      revocation_epoch: 1,
      deadline_seconds: dlSec,
      deadline_nanos: 0,
      approval_required: true,
      approval_jti: approvalJti,
    },
  );

  const envelope = {
    protocolVersion: 1,
    request: {
      effectId: "eff-1",
      deliveryNo: "1",
      dispatchEpoch: "1",
      capabilityId: "pay",
      capabilityVersion: "v1",
      paramsSha256: paramsSha,
      deadline: new Date(dlSec * 1000).toISOString(),
    },
    command: {
      sessionId: "sess-1",
      execId: "exec-1",
      businessLine: "acme",
      endUser: "u1",
      adapterId: "pay-adapter",
      receiverId: "rcvr-1",
      recipient: "bank",
      resource: "acct-99",
      operation: "charge",
      canonicalizerVersion: "jcs-v1",
      json: {
        paramsJson: Buffer.from(opts?.tamperParams ? '{"amount":9999}' : paramsRaw).toString("base64"),
        safetyProjection: { recipient: "bank", payloadSha256: paramsSha },
      },
      projectionSha256: projSha,
      sessionSeq: "5",
      dataLabels: ["financial"],
      policyVersion: "pol-1",
    },
    authorization: {
      executionProof,
      revocationEpoch: "1",
      approved: {
        approvalProof,
        approver: "alice",
      },
    },
  };

  const expectation: ControlledExpectation = {
    domain: "acme",
    audience: "adapter",
    adapterId: "pay-adapter",
    receiverId: "rcvr-1",
    spec: {
      capabilityId: "pay",
      capabilityVersion: "v1",
      canonicalizerVersion: "jcs-v1",
      idempotencyMode: IdempotencyMode.NONE,
    },
    policyVersion: "pol-1",
    expectedOperation: "charge",
    expectedRecipient: "bank",
    allowedBusinessLines: ["acme"],
    requireApproval: true,
  };

  return { nowMs, verifier, envelope, expectation };
}

test("AdapterApp serves /readyz, enforces token/415/413/400/405/404, verifies ProofGuard, and handles all 5 adapter endpoints", async () => {
  const fixture = await buildSignedFixture();
  let authorizedOnline = true;
  const checker: ExecutionChecker = {
    checkExecution: async (req) => ({
      requestId: req.requestId,
      authorized: authorizedOnline,
      revocationEpoch: 1,
      validUntil: new Date(fixture.nowMs + 5000).toISOString(),
      ...(authorizedOnline ? {} : { rejectionCode: "revoked" }),
    }),
  };

  const deduper = new MemoryReceiptDeduper({ nowMs: () => fixture.nowMs });
  const guard = new ProofGuard(fixture.verifier, checker, () => fixture.nowMs, 2000, deduper);

  let dispatchCalls = 0;
  const spec = create(AdapterCapabilitySpecSchema, {
    capabilityId: "pay",
    capabilityVersion: "v1",
    canonicalizerVersion: "jcs-v1",
    idempotencyMode: IdempotencyMode.NONE,
    reconcileMode: ReconcileMode.POLL_BY_EFFECT_ID,
    cancelMode: CancelMode.REQUEST,
  });

  const app = new AdapterApp({
    descriptors: [spec],
    guard,
    expectation: () => fixture.expectation,
    token: "secret-adapter-token",
    maxBodyBytes: 16 * 1024,
    onPrepare: (req) => ({
      immutableCommand: req.paramsJson,
      displayManifestJcs: enc.encode('{"summary":"pay"}'),
      resourceVersion: "rv-1",
      safetyProjection: {
        recipient: req.recipient,
        payloadSha256: "a".repeat(64),
      },
    }),
    onDispatch: (req, decision) => {
      dispatchCalls++;
      assert.equal(req.request?.effectId, "eff-1");
      assert.equal(decision.executionJti, "exec-jti-1");
      return {
        evidence: {
          receiverReceiptId: "rcpt-1",
          outcomeKnowledge: OutcomeKnowledge.SUCCEEDED,
          cancelDisposition: CancelDisposition.NONE,
        },
      };
    },
    onReconcile: (req) => ({
      evidence: {
        receiverReceiptId: `recon-${req.effectId}`,
        outcomeKnowledge: OutcomeKnowledge.SUCCEEDED,
        cancelDisposition: CancelDisposition.NONE,
      },
    }),
    onCancel: (req) => ({
      evidence: {
        receiverReceiptId: `cancel-${req.effectId}`,
        outcomeKnowledge: OutcomeKnowledge.FAILED_CONFIRMED,
        cancelDisposition: CancelDisposition.CANCELLATION_ACKNOWLEDGED,
      },
    }),
  });

  const authHeaders = { "x-yanshi-adapter-token": "secret-adapter-token", "Content-Type": "application/json" };

  // 1. GET /readyz -> 200 {"status":"ok"} with Cache-Control: no-store
  const readyz = await app.fetch(new Request("http://adapter.local/readyz", { method: "GET" }));
  assert.equal(readyz.status, 200);
  assert.equal(readyz.headers.get("cache-control"), "no-store");
  assert.deepEqual(await readyz.json(), { status: "ok" });

  // 2. Missing / wrong token -> 401
  const noTok = await app.fetch(
    new Request("http://adapter.local/v1/adapter/descriptors", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    }),
  );
  assert.equal(noTok.status, 401);
  const badTok = await app.fetch(
    new Request("http://adapter.local/v1/adapter/descriptors", {
      method: "POST",
      headers: { "x-yanshi-adapter-token": "wrong", "Content-Type": "application/json" },
      body: "{}",
    }),
  );
  assert.equal(badTok.status, 401);

  // 3. Method / route guards
  const notFound = await app.fetch(new Request("http://adapter.local/other", { method: "POST" }));
  assert.equal(notFound.status, 404);
  const methodNotAllowed = await app.fetch(new Request("http://adapter.local/v1/adapter/descriptors", { method: "GET" }));
  assert.equal(methodNotAllowed.status, 405);
  const legacyBlocked = await app.fetch(
    new Request("http://adapter.local/v1/adapter/dispatch", { method: "POST", headers: authHeaders, body: "{}" }),
  );
  assert.equal(legacyBlocked.status, 403);

  // 4. application/x-protobuf -> 415 Unsupported Media Type (enables kernel ProtoJSON fallback negotiation)
  const protoResp = await app.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: { "x-yanshi-adapter-token": "secret-adapter-token", "Content-Type": "application/x-protobuf" },
      body: new Uint8Array([1, 2, 3]),
    }),
  );
  assert.equal(protoResp.status, 415);

  // 5. Oversized body -> 413
  const tooLarge = await app.fetch(
    new Request("http://adapter.local/v1/adapter/reconcile", {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify({ effectId: "x".repeat(20 * 1024) }),
    }),
  );
  assert.equal(tooLarge.status, 413);

  // 6. Duplicate JSON keys -> 400
  const dupKey = await app.fetch(
    new Request("http://adapter.local/v1/adapter/reconcile", {
      method: "POST",
      headers: authHeaders,
      body: '{"effectId":"e1","effectId":"e2"}',
    }),
  );
  assert.equal(dupKey.status, 400);

  // 7. POST /v1/adapter/descriptors -> 200 AdapterCapabilitySpec[]
  const descResp = await app.fetch(
    new Request("http://adapter.local/v1/adapter/descriptors", { method: "POST", headers: authHeaders, body: "{}" }),
  );
  assert.equal(descResp.status, 200);
  assert.equal(descResp.headers.get("cache-control"), "no-store");
  const descList = (await descResp.json()) as Array<Record<string, unknown>>;
  assert.equal(descList.length, 1);
  assert.equal(descList[0]?.capabilityId, "pay");
  assert.equal(descList[0]?.reconcileMode, "RECONCILE_MODE_POLL_BY_EFFECT_ID");

  // 8. POST /v1/adapter/prepare -> 200
  const prepResp = await app.fetch(
    new Request("http://adapter.local/v1/adapter/prepare", {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify({
        effectId: "eff-1",
        capabilityId: "pay",
        capabilityVersion: "v1",
        paramsJson: Buffer.from('{"amount":42}').toString("base64"),
        recipient: "bank",
        resource: "acct-99",
      }),
    }),
  );
  assert.equal(prepResp.status, 200);
  const prepBody = (await prepResp.json()) as Record<string, unknown>;
  assert.equal(prepBody.resourceVersion, "rv-1");

  // 9. POST /v1/adapter/controlled-dispatch -> 200 verified by real Ed25519 ProofGuard
  const okDispatch = await app.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify(fixture.envelope),
    }),
  );
  assert.equal(okDispatch.status, 200);
  assert.equal(dispatchCalls, 1);
  const okBody = (await okDispatch.json()) as { evidence?: { receiverReceiptId?: string; outcomeKnowledge?: string } };
  assert.equal(okBody.evidence?.receiverReceiptId, "rcpt-1");
  assert.equal(okBody.evidence?.outcomeKnowledge, "OUTCOME_KNOWLEDGE_SUCCEEDED");

  // 10. Replay of same controlled-dispatch -> 409 Conflict (onDispatch NOT called again)
  const replayResp = await app.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify(fixture.envelope),
    }),
  );
  assert.equal(replayResp.status, 409);
  assert.equal(dispatchCalls, 1);

  // 11. Tampered params -> 403 Forbidden (onDispatch NOT called)
  const tampered = await buildSignedFixture({ tamperParams: true, execJti: "exec-tamper" });
  const tamperedApp = new AdapterApp({
    descriptors: [{ adapterId: "pay-adapter", receiverId: "rcvr-1", recipient: "bank", resource: "acct-99", spec }],
    guard: new ProofGuard(tampered.verifier, checker, () => tampered.nowMs),
    expectation: () => tampered.expectation,
    onDispatch: () => {
      throw new Error("must not execute tampered dispatch");
    },
  });
  const tamperedResp = await tamperedApp.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(tampered.envelope),
    }),
  );
  assert.equal(tamperedResp.status, 403);

  // Also verify AdapterDescriptor wire format on tamperedApp
  const fullDescResp = await tamperedApp.fetch(
    new Request("http://adapter.local/v1/adapter/descriptors", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    }),
  );
  assert.equal(fullDescResp.status, 200);
  const fullDescs = (await fullDescResp.json()) as Array<{ adapter_id: string; spec: { capabilityId: string } }>;
  assert.equal(fullDescs[0]?.adapter_id, "pay-adapter");
  assert.equal(fullDescs[0]?.spec.capabilityId, "pay");

  // 12. Unauthorized online execution check -> 403 Forbidden
  authorizedOnline = false;
  const freshUnauth = await buildSignedFixture({ execJti: "exec-denied", approvalJti: "app-denied" });
  const deniedApp = new AdapterApp({
    descriptors: [spec],
    guard: new ProofGuard(freshUnauth.verifier, checker, () => freshUnauth.nowMs),
    expectation: () => freshUnauth.expectation,
    onDispatch: () => {
      throw new Error("must not execute unauthorized dispatch");
    },
  });
  const deniedResp = await deniedApp.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(freshUnauth.envelope),
    }),
  );
  assert.equal(deniedResp.status, 403);
  authorizedOnline = true;

  // 13. Expired dispatch deadline -> 410 Gone
  const expiredDl = await buildSignedFixture({ deadlineOffsetSec: -5 });
  const dlApp = new AdapterApp({
    descriptors: [spec],
    guard: new ProofGuard(expiredDl.verifier, checker, () => expiredDl.nowMs),
    expectation: () => expiredDl.expectation,
    onDispatch: () => {
      throw new Error("must not execute expired dispatch");
    },
  });
  const dlResp = await dlApp.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(expiredDl.envelope),
    }),
  );
  assert.equal(dlResp.status, 410);

  // 14. Invalid JWT signature / expired approval -> 401 Unauthorized
  const badSig = await buildSignedFixture({ badExecSig: true });
  const badSigApp = new AdapterApp({
    descriptors: [spec],
    guard: new ProofGuard(badSig.verifier, checker, () => badSig.nowMs),
    expectation: () => badSig.expectation,
    onDispatch: () => {
      throw new Error("must not execute bad signature");
    },
  });
  const badSigResp = await badSigApp.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(badSig.envelope),
    }),
  );
  assert.equal(badSigResp.status, 401);

  const expiredApp = await buildSignedFixture({ approvalExpOffsetSec: -2 });
  const expiredAppServer = new AdapterApp({
    descriptors: [spec],
    guard: new ProofGuard(expiredApp.verifier, checker, () => expiredApp.nowMs),
    expectation: () => expiredApp.expectation,
    onDispatch: () => {
      throw new Error("must not execute expired approval");
    },
  });
  const expiredAppResp = await expiredAppServer.fetch(
    new Request("http://adapter.local/v1/adapter/controlled-dispatch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(expiredApp.envelope),
    }),
  );
  assert.equal(expiredAppResp.status, 401);

  // 15. POST /v1/adapter/reconcile & POST /v1/adapter/cancel -> 200
  const reconResp = await app.fetch(
    new Request("http://adapter.local/v1/adapter/reconcile", {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify({ effectId: "eff-1", capabilityId: "pay", capabilityVersion: "v1", dispatchEpoch: "1" }),
    }),
  );
  assert.equal(reconResp.status, 200);
  const reconBody = (await reconResp.json()) as { evidence?: { receiverReceiptId?: string } };
  assert.equal(reconBody.evidence?.receiverReceiptId, "recon-eff-1");

  const cancelResp = await app.fetch(
    new Request("http://adapter.local/v1/adapter/cancel", {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify({ effectId: "eff-1", capabilityId: "pay", capabilityVersion: "v1", dispatchEpoch: "1", reason: "user" }),
    }),
  );
  assert.equal(cancelResp.status, 200);
  const cancelBody = (await cancelResp.json()) as { evidence?: { cancelDisposition?: string } };
  assert.equal(cancelBody.evidence?.cancelDisposition, "CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED");
});
