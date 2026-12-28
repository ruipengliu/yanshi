import assert from "node:assert/strict";
import { test } from "node:test";
import {
  AdapterAuthError,
  HttpExecutionChecker,
  JwksVerifier,
  MemoryOutboxCheckpointStore,
  MemoryReceiptDeduper,
  OutboxClient,
  OutboxConsumer,
  OutboxEpochError,
  OutboxExpiredError,
  ProofGuard,
  ReplayConflictError,
  canonicalizeJSON,
  computeDataLabelsSha256,
  computeDigestBinding,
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

async function expectedProjectionSha(
  proj: {
    texts?: string[];
    artifactRefs?: string[];
    externalUrls?: string[];
    recipient: string;
    payloadSha256: string;
  },
  sessionId: string,
  capabilityId: string,
): Promise<string> {
  const projected: Record<string, unknown> = {};
  if (proj.texts?.length) projected.texts = proj.texts;
  if (proj.artifactRefs?.length) projected.artifact_refs = proj.artifactRefs;
  if (proj.externalUrls?.length) projected.external_urls = proj.externalUrls;
  projected.recipient = proj.recipient;
  projected.payload_sha256 = proj.payloadSha256;
  const inner = await sha256Hex(canonicalizeJSON(JSON.stringify(projected)));
  return sha256Hex(`yanshi.approval-projection.v1\0${inner}${sessionId}\0${capabilityId}`);
}

test("ProofGuard matches Go kernel cryptography, rejects tampering, and enforces deduper", async () => {
  const appPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const execPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const appPub = new Uint8Array(await globalThis.crypto.subtle.exportKey("raw", appPair.publicKey));
  const execPub = new Uint8Array(await globalThis.crypto.subtle.exportKey("raw", execPair.publicKey));

  const nowMs = Date.parse("2026-01-01T00:00:00Z");
  const nowSec = Math.floor(nowMs / 1000);
  const dlSec = nowSec + 60;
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
          yanshi_domain: "bl",
        },
        {
          kty: "OKP",
          crv: "Ed25519",
          alg: "EdDSA",
          use: "sig",
          kid: "exec-1",
          x: b64u(execPub),
          yanshi_purpose: "execution_proof",
          yanshi_domain: "bl",
        },
      ],
    },
    () => nowMs,
  );
  const paramsRaw = '{"amount":10}';
  const paramsSha = await sha256Hex(canonicalizeJSON(paramsRaw));
  const proj = {
    recipient: "svc",
    payloadSha256: paramsSha,
    texts: ["pay & <confirm>"],
    artifactRefs: ["artifact://a1"],
    externalUrls: ["https://Example.COM:443/ref"],
  };
  const projSha = await expectedProjectionSha(proj, "s1", "charge");
  const labelsSha = await computeDataLabelsSha256(["a", "b"]);

  await assert.rejects(() => computeDataLabelsSha256(["b", "a"]), AdapterAuthError);
  await assert.rejects(() => computeDataLabelsSha256(["a", "a"]), AdapterAuthError);

  const appTok = await signJwt(
    appPair,
    { alg: "EdDSA", typ: "JWT", kid: "app-1" },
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
      iat: nowSec,
      exp: nowSec + 30,
    },
  );
  const execTok = await signJwt(
    execPair,
    { alg: "EdDSA", kid: "exec-1" },
    {
      protocol_version: 1,
      jti: "ejti",
      aud: ["billing"],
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
      deadline_seconds: dlSec,
      deadline_nanos: 0,
      approval_required: true,
      approval_jti: "ajti",
      iat: nowSec,
      exp: nowSec + 20,
    },
  );
  const dispatch = {
    protocolVersion: 1,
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
      dataLabels: ["a", "b"],
      policyVersion: "p1",
    },
    authorization: {
      executionProof: execTok,
      revocationEpoch: 7,
      approved: { approvalProof: appTok, approver: "u1" },
    },
  };
  const deduper = new MemoryReceiptDeduper({ nowMs: () => nowMs, maxEntries: 2 });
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
    2000,
    deduper,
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
  assert.equal(dec.replay, false);

  await assert.rejects(() => guard.authorizeControlled(dispatch, expected), ReplayConflictError);

  const bothOneof = structuredClone(dispatch) as Record<string, unknown>;
  (bothOneof.authorization as Record<string, unknown>).exempt = {};
  await assert.rejects(() => guard.authorizeControlled(bothOneof, expected), AdapterAuthError);

  const unknownField = structuredClone(dispatch) as Record<string, unknown>;
  unknownField.unexpectedExtra = true;
  await assert.rejects(() => guard.authorizeControlled(unknownField, expected), AdapterAuthError);

  const unknownCheckGuard = new ProofGuard(
    verifier,
    {
      async checkExecution(req) {
        return {
          requestId: req.requestId,
          authorized: true,
          revocationEpoch: 7,
          validUntil: "2026-01-01T00:00:10Z",
          extraField: "nope",
        } as never;
      },
    },
    () => nowMs,
    2000,
  );
  await assert.rejects(() => unknownCheckGuard.authorizeControlled(dispatch, expected), AdapterAuthError);

  // KEYED_RETRY reuses approval key and returns replay=true on a fresh execution proof delivery.
  const execTok2 = await signJwt(
    execPair,
    { alg: "EdDSA", kid: "exec-1" },
    {
      protocol_version: 1,
      jti: "ejti-2",
      aud: ["billing"],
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
      delivery_no: 2,
      session_seq: 3,
      revocation_epoch: 7,
      deadline_seconds: dlSec,
      deadline_nanos: 0,
      approval_required: true,
      approval_jti: "ajti",
      iat: nowSec,
      exp: nowSec + 20,
    },
  );
  const retryDeduper = new MemoryReceiptDeduper({ nowMs: () => nowMs });
  const retryGuard = new ProofGuard(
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
    2000,
    retryDeduper,
  );
  const keyedExpected = { ...expected, spec: { ...expected.spec, idempotencyMode: "IDEMPOTENCY_MODE_KEYED_RETRY" } };
  const retry1 = await retryGuard.authorizeControlled(dispatch, keyedExpected);
  assert.equal(retry1.replay, false);
  const dispatch2 = structuredClone(dispatch);
  dispatch2.request.deliveryNo = 2;
  dispatch2.authorization.executionProof = execTok2;
  const retry2 = await retryGuard.authorizeControlled(dispatch2, keyedExpected);
  assert.equal(retry2.replay, true);

  // Prepared path hashes raw immutableCommand bytes + displayManifestJcs + resourceVersion.
  const rawImmutable = enc.encode('{"z": 2, "a": 1}');
  const manifestJcs = canonicalizeJSON('{"b":2,"a":1}');
  const payloadSha = await sha256Hex(rawImmutable);
  const manifestSha = await sha256Hex(manifestJcs);
  const wantPrepParams = await sha256Hex(`yanshi.prepare.v1\0${payloadSha}${manifestSha}rv1`);
  const prepProj = { recipient: "svc", payloadSha256: payloadSha };
  const prepCmd = {
    sessionId: "s1",
    recipient: "svc",
    prepared: {
      immutableCommand: Buffer.from(rawImmutable).toString("base64"),
      displayManifestJcs: Buffer.from(manifestJcs).toString("base64"),
      resourceVersion: "rv1",
      safetyProjection: prepProj,
    },
  };
  const gotPrep = await computeDigestBinding(prepCmd, true, {
    sessionId: "s1",
    effectId: "eff1",
    capabilityId: "charge",
    recipient: "svc",
  });
  assert.equal(gotPrep.paramsSha256, wantPrepParams);
  assert.equal(gotPrep.projectionSha256, await expectedProjectionSha(prepProj, "s1", "charge"));

  // Non-canonical manifest and invalid URLs must be rejected.
  const badPrep = structuredClone(prepCmd);
  badPrep.prepared.displayManifestJcs = Buffer.from('{ "a": 1 }').toString("base64");
  await assert.rejects(
    () =>
      computeDigestBinding(badPrep, true, {
        sessionId: "s1",
        effectId: "eff1",
        capabilityId: "charge",
        recipient: "svc",
      }),
    AdapterAuthError,
  );
  await assert.rejects(
    () =>
      computeDigestBinding(prepCmd, false, {
        sessionId: "s1",
        effectId: "eff1",
        capabilityId: "charge",
        recipient: "svc",
      }),
    AdapterAuthError,
  );
  for (const host of ["a.local", "a.INTERNAL", "a.localhost", "a.lan", "a..com", "-a.com", "a-.com", "a_b.com", "a.123"]) {
    const badUrl = structuredClone(dispatch.command);
    badUrl.json.safetyProjection.externalUrls = [`https://${host}/ref`];
    await assert.rejects(
      () =>
        computeDigestBinding(badUrl, false, {
          sessionId: "s1",
          effectId: "eff1",
          capabilityId: "charge",
          recipient: "svc",
        }),
      AdapterAuthError,
    );
  }

  const tampered = structuredClone(dispatch);
  tampered.command.json.paramsJson = Buffer.from('{"amount":999}').toString("base64");
  await assert.rejects(() => guard.authorizeControlled(tampered, expected), AdapterAuthError);

  assert.equal(deduper.claimExecution("eff2", "jti-2"), true);
  assert.throws(() => deduper.claimExecution("eff3", "jti-3"), ReplayConflictError);
});

test("OutboxClient and OutboxConsumer normalize snake_case Go responses and handle 410 errors", async () => {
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
        return new Response(JSON.stringify({ code: "gone", reason }), { status });
      }
      if (url.includes("/partitions?")) {
        return new Response(
          JSON.stringify({
            topology_version: "tv1",
            singlePartition: true,
            partitions: [{ handle: "p0", status: "OUTBOX_PARTITION_STATUS_READY", recovery_token: "rt0" }],
          }),
          { status: 200 },
        );
      }
      if (url.includes("/recovery?")) {
        if (url.includes("end_user=")) return Response.json({ session_ids: ["s1"], next_session: "s2" });
        return new Response(
          JSON.stringify({
            through_seq: "3",
            snapshot_seq: "5",
            facts: [{ session_id: "s1", seq: "3" }],
            more: true,
          }),
          { status: 200 },
        );
      }
      return new Response(
        JSON.stringify({
          events: [
            {
              envelope_id: "env1",
              kind: "output_delivered",
              seq: "1",
              businessLine: "bl",
              endUser: "u1",
              sessionId: "s1",
              execId: "ex1",
              effectId: "ef1",
              proposalId: "pr1",
              targetId: "t1",
              targetVersion: "v1",
            },
          ],
          next_token: "tok2",
        }),
        { status: 200 },
      );
    },
  });
  const ckpt = new MemoryOutboxCheckpointStore();
  const got: string[] = [];
  const count = await new OutboxConsumer(client, ckpt, { startFromRetained: true }).pollOnce((h, evs) => {
    const ev = evs[0]!;
    got.push(`${h}:${ev.envelopeId}:${ev.sessionId}:${ev.effectId}:${ev.targetId}:${ev.deletionRequestId}`);
  });
  assert.equal(count, 1);
  assert.deepEqual(got, ["p0:env1:s1:ef1:t1:undefined"]);
  assert.equal(ckpt.load("p0"), "tok2");

  const disc = await client.discover();
  assert.equal(disc.topologyVersion, "tv1");
  assert.equal(disc.singlePartition, true);
  assert.equal(disc.partitions?.[0]?.recoveryToken, "rt0");

  const rec = await client.facts("p0", "rt0", "s1", 0, 5);
  const account = await client.account("p0", "rt0", "u1");
  assert.deepEqual(account.sessionIds, ["s1"]);
  assert.equal(account.nextSession, "s2");
  assert.equal(rec.throughSeq, "3");
  assert.equal(rec.snapshotSeq, "5");
  assert.equal(rec.facts?.length, 1);
  assert.equal(rec.more, true);
  assert.equal(rec.facts?.[0]?.sessionId, "s1");

  status = 410;
  reason = "outbox_epoch_changed";
  await assert.rejects(() => client.read("p0", "tok2"), OutboxEpochError);
  reason = "outbox_cursor_expired";
  await assert.rejects(() => client.read("p0", "tok2"), OutboxExpiredError);
});

test("HttpExecutionChecker and ProofGuard normalize protojson uint64 strings and snake_case, and fail closed", async () => {
  const req = {
    requestId: "chk:eff1:1",
    sessionId: "s1",
    effectId: "eff1",
    dispatchEpoch: 1,
    deliveryNo: 1,
    executionProof: "tok",
  };
  const makeChecker = (body: unknown) =>
    new HttpExecutionChecker("https://yanshi.example/v2/internal/effects/check-execution", "svc-tok", async () => {
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

  // Protojson uint64 string for revocationEpoch.
  const protoOk = await makeChecker({
    requestId: "chk:eff1:1",
    authorized: true,
    revocationEpoch: "1",
    validUntil: "2026-01-01T00:00:10Z",
  }).checkExecution(req);
  assert.deepEqual(protoOk, {
    requestId: "chk:eff1:1",
    authorized: true,
    revocationEpoch: 1,
    validUntil: "2026-01-01T00:00:10Z",
  });

  // Protojson denied response omits default false/0/empty fields.
  const protoDenied = await makeChecker({
    requestId: "chk:eff1:1",
    rejectionCode: "delivery_already_consumed",
  }).checkExecution(req);
  assert.deepEqual(protoDenied, {
    requestId: "chk:eff1:1",
    authorized: false,
    revocationEpoch: 0,
    validUntil: "",
    rejectionCode: "delivery_already_consumed",
  });

  // Snake_case response fields including revocation_epoch and rejection_code.
  const snakeOk = await makeChecker({
    request_id: "chk:eff1:1",
    authorized: true,
    revocation_epoch: "1",
    valid_until: "2026-01-01T00:00:10Z",
  }).checkExecution(req);
  assert.deepEqual(snakeOk, {
    requestId: "chk:eff1:1",
    authorized: true,
    revocationEpoch: 1,
    validUntil: "2026-01-01T00:00:10Z",
  });

  const snakeDenied = await makeChecker({
    request_id: "chk:eff1:1",
    authorized: false,
    revocation_epoch: "1",
    rejection_code: "revoked",
  }).checkExecution(req);
  assert.deepEqual(snakeDenied, {
    requestId: "chk:eff1:1",
    authorized: false,
    revocationEpoch: 1,
    validUntil: "",
    rejectionCode: "revoked",
  });

  // Malformed revocationEpoch, non-boolean authorized, and duplicate camel/snake keys fail closed.
  for (const bad of ["abc", "-1", "1.5", "", "01", " 1", "1 ", "+1", "9007199254740992", null, true, -1, 1.5, 9007199254740992]) {
    await assert.rejects(
      () =>
        makeChecker({ requestId: "chk:eff1:1", authorized: true, revocationEpoch: bad, validUntil: "2026-01-01T00:00:10Z" }).checkExecution(
          req,
        ),
      AdapterAuthError,
    );
  }
  await assert.rejects(
    () => makeChecker({ requestId: "chk:eff1:1", authorized: true, revocationEpoch: 1, revocation_epoch: "1" }).checkExecution(req),
    AdapterAuthError,
  );
  await assert.rejects(
    () => makeChecker({ requestId: "chk:eff1:1", authorized: "true", revocationEpoch: "1" }).checkExecution(req),
    AdapterAuthError,
  );
  await assert.rejects(() => makeChecker([]).checkExecution(req), AdapterAuthError);

  // End-to-end ProofGuard with protojson uint64 strings on both ControlledDispatch and ExecutionCheckResponse.
  const execPair = (await globalThis.crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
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
          use: "sig",
          kid: "exec-1",
          x: b64u(execPub),
          yanshi_purpose: "execution_proof",
          yanshi_domain: "bl",
        },
      ],
    },
    () => nowMs,
  );
  const paramsRaw = '{"amount":10}';
  const paramsSha = await sha256Hex(canonicalizeJSON(paramsRaw));
  const proj = { recipient: "svc", payloadSha256: paramsSha };
  const projSha = await expectedProjectionSha(proj, "s1", "charge");
  const labelsSha = await computeDataLabelsSha256([]);
  const execTok = await signJwt(
    execPair,
    { alg: "EdDSA", kid: "exec-1" },
    {
      protocol_version: 1,
      jti: "ejti-str",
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
      delivery_no: 2,
      session_seq: 3,
      revocation_epoch: 1,
      deadline_seconds: nowSec + 60,
      deadline_nanos: 0,
      approval_required: false,
      approval_jti: "",
      iat: nowSec,
      exp: nowSec + 20,
    },
  );
  const dispatch = {
    protocolVersion: 1,
    request: {
      effectId: "eff1",
      deliveryNo: "2",
      dispatchEpoch: "1",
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
      sessionSeq: "3",
      dataLabels: [],
      policyVersion: "p1",
    },
    authorization: {
      executionProof: execTok,
      revocationEpoch: "1",
      exempt: {},
    },
  };
  const expected = {
    domain: "bl",
    audience: "billing",
    adapterId: "billing",
    receiverId: "billing:main",
    spec: { capabilityId: "charge", capabilityVersion: "1", canonicalizerVersion: "jcs" },
  };
  const guard = new ProofGuard(
    verifier,
    makeChecker({
      requestId: "chk:eff1:2",
      authorized: true,
      revocationEpoch: "1",
      validUntil: "2026-01-01T00:00:10Z",
    }),
    () => nowMs,
  );
  const dec = await guard.authorizeControlled(dispatch, expected);
  assert.equal(dec.revocationEpoch, 1);
  assert.equal(dec.executionJti, "ejti-str");

  // Also reject malformed uint64 strings on ControlledDispatch instead of coercing with Number().
  for (const badEpoch of ["", " 1 ", "1.5", "abc"]) {
    const badDispatch = structuredClone(dispatch);
    badDispatch.authorization.revocationEpoch = badEpoch;
    await assert.rejects(() => guard.authorizeControlled(badDispatch, expected), AdapterAuthError);
  }
  // Custom ExecutionChecker returning snake_case with rejection_code must fail closed.
  const deniedGuard = new ProofGuard(
    verifier,
    {
      async checkExecution(r) {
        return {
          request_id: r.requestId,
          authorized: false,
          revocation_epoch: "1",
          rejection_code: "revoked",
        } as unknown as import("../src/index.js").ExecutionCheckResponse;
      },
    },
    () => nowMs,
  );
  await assert.rejects(() => deniedGuard.authorizeControlled(dispatch, expected), AdapterAuthError);
});
