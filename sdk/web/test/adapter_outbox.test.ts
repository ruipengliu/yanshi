import assert from "node:assert/strict";
import { test } from "node:test";
import {
  AdapterAuthError,
  JwksVerifier,
  MemoryOutboxCheckpointStore,
  OutboxClient,
  OutboxConsumer,
  OutboxEpochError,
  OutboxExpiredError,
  ProofGuard,
  canonicalizeJSON,
  computeDataLabelsSha256,
} from "../src/index.js";

const enc = new TextEncoder();

function b64u(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString("base64url");
}

async function sha256Hex(s: string): Promise<string> {
  const buf = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", enc.encode(s)));
  return Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");
}

async function signJwt(keyPair: CryptoKeyPair, header: Record<string, unknown>, claims: Record<string, unknown>): Promise<string> {
  const p0 = b64u(enc.encode(JSON.stringify(header)));
  const p1 = b64u(enc.encode(JSON.stringify(claims)));
  const sig = new Uint8Array(await globalThis.crypto.subtle.sign({ name: "Ed25519" }, keyPair.privateKey, enc.encode(`${p0}.${p1}`)));
  return `${p0}.${p1}.${b64u(sig)}`;
}

test("ProofGuard verifies Ed25519 proofs via Web Crypto and rejects tampering", async () => {
  const appPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const execPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const appPub = new Uint8Array(await globalThis.crypto.subtle.exportKey("raw", appPair.publicKey));
  const execPub = new Uint8Array(await globalThis.crypto.subtle.exportKey("raw", execPair.publicKey));

  const nowMs = Date.parse("2026-01-01T00:00:00Z");
  const nowSec = Math.floor(nowMs / 1000);
  const verifier = await JwksVerifier.fromJwks(
    {
      keys: [
        {
          kty: "OKP",
          crv: "Ed25519",
          alg: "EdDSA",
          kid: "app-1",
          x: b64u(appPub),
          purpose: "approval_proof",
          domain: "bl",
        },
        {
          kty: "OKP",
          crv: "Ed25519",
          alg: "EdDSA",
          kid: "exec-1",
          x: b64u(execPub),
          purpose: "execution_proof",
          domain: "bl",
        },
      ],
    },
    () => nowMs,
  );
  const paramsRaw = '{"amount":10}';
  const paramsSha = await sha256Hex(canonicalizeJSON(paramsRaw));
  const proj = { recipient: "svc", payloadSha256: paramsSha, texts: ["pay"] };
  const projSha = await sha256Hex(canonicalizeJSON(JSON.stringify(proj)));
  const labelsSha = await computeDataLabelsSha256(["b", "a", "a"]);

  const appTok = await signJwt(
    appPair,
    { alg: "EdDSA", typ: "yanshi-approval+jwt", kid: "app-1" },
    {
      jti: "ajti",
      aud: "billing",
      purpose: "approval_proof",
      domain: "bl",
      effect_id: "eff1",
      capability_version: "1",
      resource: "inv",
      params_sha256: paramsSha,
      projection_sha256: projSha,
      approver: "u1",
      revocation_epoch: 7,
      exp: nowSec + 30,
    },
  );
  const execTok = await signJwt(
    execPair,
    { alg: "EdDSA", typ: "yanshi-execution+jwt", kid: "exec-1" },
    {
      jti: "ejti",
      aud: "billing",
      purpose: "execution_proof",
      domain: "bl",
      business_line: "bl",
      end_user: "u1",
      session_id: "s1",
      exec_id: "x1",
      effect_id: "eff1",
      adapter_id: "billing",
      receiver_id: "billing:main",
      recipient: "svc",
      resource: "inv",
      operation: "charge",
      capability_id: "charge",
      capability_version: "1",
      canonicalizer_version: "jcs",
      params_sha256: paramsSha,
      projection_sha256: projSha,
      policy_version: "p1",
      data_labels_sha256: labelsSha,
      dispatch_epoch: 1,
      delivery_no: 1,
      session_seq: 3,
      revocation_epoch: 7,
      approval_jti: "ajti",
      exp: nowSec + 20,
    },
  );
  const dispatch = {
    request: {
      effectId: "eff1",
      deliveryNo: 1,
      dispatchEpoch: 1,
      capabilityId: "charge",
      capabilityVersion: "1",
      paramsSha256: paramsSha,
      deadline: "2026-01-01T00:01:00Z",
    },
    command: {
      sessionId: "s1",
      execId: "x1",
      businessLine: "bl",
      endUser: "u1",
      adapterId: "billing",
      receiverId: "billing:main",
      recipient: "svc",
      resource: "inv",
      operation: "charge",
      canonicalizerVersion: "jcs",
      json: { paramsJson: Buffer.from(paramsRaw).toString("base64"), safetyProjection: proj },
      projectionSha256: projSha,
      sessionSeq: 3,
      dataLabels: ["b", "a"],
      policyVersion: "p1",
    },
    authorization: {
      executionProof: execTok,
      revocationEpoch: 7,
      approved: { approvalProof: appTok, approver: "u1" },
    },
  };
  const guard = new ProofGuard(
    verifier,
    {
      async checkExecution(req) {
        return {
          requestId: req.requestId,
          authorized: true,
          revocationEpoch: 7,
          validUntil: "2026-01-01T00:00:10Z",
        };
      },
    },
    () => nowMs,
  );
  const expected = {
    domain: "bl",
    audience: "billing",
    adapterId: "billing",
    receiverId: "billing:main",
    spec: { capabilityId: "charge", capabilityVersion: "1", canonicalizerVersion: "jcs" },
    requireApproval: true,
  };
  const dec = await guard.authorizeControlled(dispatch, expected);
  assert.equal(dec.executionJti, "ejti");
  assert.equal(dec.approvalJti, "ajti");
  assert.equal(dec.validUntilMs, nowMs + 2000);

  const tampered = structuredClone(dispatch);
  tampered.command.json.paramsJson = Buffer.from('{"amount":999}').toString("base64");
  await assert.rejects(() => guard.authorizeControlled(tampered, expected), AdapterAuthError);
});

test("OutboxClient and OutboxConsumer handle discovery, checkpoints, and 410 errors", async () => {
  let status = 200;
  let reason = "";
  const client = new OutboxClient({
    baseUrl: "https://yanshi.example",
    businessLine: "bl",
    kinds: ["output_delivered"],
    bearer: () => "tok",
    fetch: async (input) => {
      const url = String(input);
      if (status !== 200) {
        return new Response(JSON.stringify({ reason }), { status });
      }
      if (url.includes("/partitions?")) {
        return new Response(JSON.stringify({ partitions: [{ handle: "p0" }] }), { status: 200 });
      }
      return new Response(JSON.stringify({ events: [{ envelopeId: "env1" }], nextToken: "tok2" }), { status: 200 });
    },
  });
  const ckpt = new MemoryOutboxCheckpointStore();
  const got: string[] = [];
  const count = await new OutboxConsumer(client, ckpt).pollOnce((h, evs) => {
    got.push(`${h}:${evs[0]?.envelopeId}`);
  });
  assert.equal(count, 1);
  assert.deepEqual(got, ["p0:env1"]);
  assert.equal(ckpt.load("p0"), "tok2");

  status = 410;
  reason = "outbox_epoch_changed";
  await assert.rejects(() => client.read("p0", "tok2"), OutboxEpochError);
  reason = "outbox_cursor_expired";
  await assert.rejects(() => client.read("p0", "tok2"), OutboxExpiredError);
});
