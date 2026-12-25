// Effect adapter verifier SDK for Yanshi v2 controlled dispatch.
// Uses standard Web Crypto (Ed25519) and Fetch APIs so it bundles cleanly for browsers and Node 22+.

import { canonicalizeJSON } from "./jcs.js";

export const APPROVAL_JWT_TYPE = "yanshi-approval+jwt";
export const EXECUTION_JWT_TYPE = "yanshi-execution+jwt";
export const DEFAULT_MAX_CHECK_WINDOW_MS = 2000;

export class AdapterAuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AdapterAuthError";
  }
}

export interface JwkKey {
  kty: string;
  crv: string;
  alg: string;
  use?: string;
  kid: string;
  x: string;
  purpose: string;
  domain: string;
}

export interface JwksDocument {
  keys: JwkKey[];
}

export interface TokenLifetime {
  jti: string;
  expiresAtMs: number;
}

export interface ApprovalBinding {
  audience: string;
  effectId: string;
  capabilityVersion: string;
  resource: string;
  paramsSha256: string;
  projectionSha256: string;
  approver: string;
  revocationEpoch: number;
}

export interface ExecutionBinding extends Omit<ApprovalBinding, "approver"> {
  businessLine: string;
  endUser: string;
  sessionId: string;
  execId: string;
  adapterId: string;
  receiverId: string;
  recipient: string;
  operation: string;
  capabilityId: string;
  canonicalizerVersion: string;
  policyVersion: string;
  dataLabelsSha256: string;
  dispatchEpoch: number;
  deliveryNo: number;
  sessionSeq: number;
  approvalRequired: boolean;
  approvalJti?: string;
}

export interface ControlledExpectation {
  domain: string;
  audience: string;
  adapterId: string;
  receiverId: string;
  spec: {
    capabilityId: string;
    capabilityVersion: string;
    canonicalizerVersion: string;
    requiresPrepare?: boolean;
  };
  policyVersion?: string;
  expectedOperation?: string;
  expectedRecipient?: string;
  allowedBusinessLines?: string[];
  requireApproval?: boolean;
  requestId?: string;
}

export interface ControlledDecision {
  executionJti: string;
  approvalJti: string;
  revocationEpoch: number;
  validUntilMs: number;
}

export interface ExecutionCheckRequest {
  requestId: string;
  sessionId: string;
  effectId: string;
  dispatchEpoch: number;
  deliveryNo: number;
  executionProof: string;
}

export interface ExecutionCheckResponse {
  requestId: string;
  authorized: boolean;
  revocationEpoch: number;
  validUntil: string;
  rejectionCode?: string;
}

export interface ExecutionChecker {
  checkExecution(req: ExecutionCheckRequest): Promise<ExecutionCheckResponse>;
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

function b64UrlDecode(segment: string): Uint8Array<ArrayBuffer> {
  if (!segment || /[+/=]/.test(segment)) throw new AdapterAuthError("invalid base64url segment");
  const padded = segment.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (segment.length % 4)) % 4);
  const bin = globalThis.atob(padded);
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function b64Decode(raw: string): Uint8Array<ArrayBuffer> {
  const bin = globalThis.atob(raw);
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

async function sha256Hex(bytes: Uint8Array<ArrayBuffer>): Promise<string> {
  const digest = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", bytes));
  return Array.from(digest, (b) => b.toString(16).padStart(2, "0")).join("");
}

function bytesOf(text: string): Uint8Array<ArrayBuffer> {
  const encoded = textEncoder.encode(text);
  const buf = new Uint8Array(new ArrayBuffer(encoded.byteLength));
  buf.set(encoded);
  return buf;
}

function audContains(aud: unknown, expected: string): boolean {
  if (typeof aud === "string") return aud === expected;
  if (Array.isArray(aud)) return aud.includes(expected);
  return false;
}

export async function computeDataLabelsSha256(labels?: string[]): Promise<string> {
  const unique = Array.from(new Set(labels ?? [])).sort();
  return sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify(unique))));
}

export async function computeDigestBinding(
  command: Record<string, unknown>,
  requiresPrepare: boolean,
): Promise<{ paramsSha256: string; projectionSha256: string }> {
  if (requiresPrepare) {
    const prepared = command.prepared as Record<string, unknown> | undefined;
    if (!prepared) throw new AdapterAuthError("missing prepared payload");
    const cmdText = textDecoder.decode(b64Decode(String(prepared.immutableCommand ?? "")));
    const manText = textDecoder.decode(b64Decode(String(prepared.displayManifestJcs ?? "")));
    return {
      paramsSha256: await sha256Hex(bytesOf(canonicalizeJSON(cmdText))),
      projectionSha256: await sha256Hex(bytesOf(canonicalizeJSON(manText))),
    };
  }
  const jsonCmd = command.json as Record<string, unknown> | undefined;
  if (!jsonCmd || !jsonCmd.safetyProjection) throw new AdapterAuthError("missing json command payload");
  const paramsText = textDecoder.decode(b64Decode(String(jsonCmd.paramsJson ?? "")));
  return {
    paramsSha256: await sha256Hex(bytesOf(canonicalizeJSON(paramsText))),
    projectionSha256: await sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify(jsonCmd.safetyProjection)))),
  };
}

export class JwksVerifier {
  readonly #keys: Map<string, { meta: JwkKey; cryptoKey: CryptoKey }>;
  readonly #nowMs: () => number;

  private constructor(keys: Map<string, { meta: JwkKey; cryptoKey: CryptoKey }>, nowMs: () => number) {
    this.#keys = keys;
    this.#nowMs = nowMs;
  }

  static async fromJwks(jwks: JwksDocument, nowMs: () => number = () => Date.now()): Promise<JwksVerifier> {
    if (!Array.isArray(jwks.keys)) throw new AdapterAuthError("JWKS missing keys array");
    const map = new Map<string, { meta: JwkKey; cryptoKey: CryptoKey }>();
    for (const k of jwks.keys) {
      if (k.kty !== "OKP" || k.crv !== "Ed25519" || k.alg !== "EdDSA") continue;
      if (!k.kid || !k.x || !k.purpose || !k.domain) throw new AdapterAuthError("JWK missing required fields");
      if (map.has(k.kid)) throw new AdapterAuthError("duplicate JWK kid");
      const rawKey = b64UrlDecode(k.x);
      if (rawKey.byteLength !== 32) throw new AdapterAuthError("invalid Ed25519 key length");
      const cryptoKey = await globalThis.crypto.subtle.importKey("raw", rawKey, { name: "Ed25519" }, false, ["verify"]);
      map.set(k.kid, { meta: k, cryptoKey });
    }
    return new JwksVerifier(map, nowMs);
  }

  async #verifyJwt(token: string, expectedTyp: string, expectedPurpose: string, domain: string): Promise<Record<string, unknown>> {
    const parts = token.split(".");
    const [p0, p1, p2] = parts;
    if (parts.length !== 3 || !p0 || !p1 || !p2) throw new AdapterAuthError("malformed JWT");
    const header = JSON.parse(textDecoder.decode(b64UrlDecode(p0))) as Record<string, unknown>;
    const claims = JSON.parse(textDecoder.decode(b64UrlDecode(p1))) as Record<string, unknown>;
    const sig = b64UrlDecode(p2);
    if (header.alg !== "EdDSA" || header.typ !== expectedTyp) throw new AdapterAuthError("unexpected JWT alg or typ");
    const kid = String(header.kid ?? "");
    const entry = this.#keys.get(kid);
    if (!entry || entry.meta.purpose !== expectedPurpose || entry.meta.domain !== domain) {
      throw new AdapterAuthError("unknown or mismatched JWK");
    }
    const ok = await globalThis.crypto.subtle.verify({ name: "Ed25519" }, entry.cryptoKey, sig, bytesOf(`${p0}.${p1}`));
    if (!ok) throw new AdapterAuthError("JWT signature verification failed");
    const nowSec = this.#nowMs() / 1000;
    if (typeof claims.jti !== "string" || !claims.jti || typeof claims.exp !== "number") {
      throw new AdapterAuthError("JWT missing jti or exp");
    }
    if (typeof claims.nbf === "number" && nowSec < claims.nbf) throw new AdapterAuthError("JWT not yet valid");
    if (claims.purpose !== expectedPurpose || claims.domain !== domain) {
      throw new AdapterAuthError("JWT claim purpose or domain mismatch");
    }
    if (nowSec >= claims.exp) throw new AdapterAuthError("JWT expired");
    return claims;
  }

  async verifyApprovalProof(token: string, domain: string, b: ApprovalBinding): Promise<TokenLifetime> {
    const c = await this.#verifyJwt(token, APPROVAL_JWT_TYPE, "approval_proof", domain);
    if (
      !audContains(c.aud, b.audience) ||
      c.effect_id !== b.effectId ||
      c.capability_version !== b.capabilityVersion ||
      c.resource !== b.resource ||
      c.params_sha256 !== b.paramsSha256 ||
      c.projection_sha256 !== b.projectionSha256 ||
      c.approver !== b.approver ||
      c.revocation_epoch !== b.revocationEpoch
    ) {
      throw new AdapterAuthError("approval binding mismatch");
    }
    return { jti: String(c.jti), expiresAtMs: Number(c.exp) * 1000 };
  }

  async verifyExecutionProof(token: string, domain: string, b: ExecutionBinding): Promise<TokenLifetime> {
    const c = await this.#verifyJwt(token, EXECUTION_JWT_TYPE, "execution_proof", domain);
    if (
      !audContains(c.aud, b.audience) ||
      c.business_line !== b.businessLine ||
      c.end_user !== b.endUser ||
      c.session_id !== b.sessionId ||
      c.exec_id !== b.execId ||
      c.effect_id !== b.effectId ||
      c.adapter_id !== b.adapterId ||
      c.receiver_id !== b.receiverId ||
      c.recipient !== b.recipient ||
      c.resource !== b.resource ||
      c.operation !== b.operation ||
      c.capability_id !== b.capabilityId ||
      c.capability_version !== b.capabilityVersion ||
      c.canonicalizer_version !== b.canonicalizerVersion ||
      c.params_sha256 !== b.paramsSha256 ||
      c.projection_sha256 !== b.projectionSha256 ||
      c.policy_version !== b.policyVersion ||
      c.data_labels_sha256 !== b.dataLabelsSha256 ||
      c.dispatch_epoch !== b.dispatchEpoch ||
      c.delivery_no !== b.deliveryNo ||
      c.session_seq !== b.sessionSeq ||
      c.revocation_epoch !== b.revocationEpoch ||
      (b.approvalRequired && c.approval_jti !== b.approvalJti)
    ) {
      throw new AdapterAuthError("execution binding mismatch");
    }
    return { jti: String(c.jti), expiresAtMs: Number(c.exp) * 1000 };
  }
}

export class HttpExecutionChecker implements ExecutionChecker {
  readonly #url: string;
  readonly #token: string;
  readonly #fetchFn: typeof globalThis.fetch;

  constructor(url: string, token: string, fetchFn: typeof globalThis.fetch = globalThis.fetch.bind(globalThis)) {
    this.#url = url;
    this.#token = token;
    this.#fetchFn = fetchFn;
  }

  async checkExecution(req: ExecutionCheckRequest): Promise<ExecutionCheckResponse> {
    const resp = await this.#fetchFn(this.#url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${this.#token}`,
      },
      body: JSON.stringify(req),
      redirect: "manual",
    });
    if (!resp.ok) throw new AdapterAuthError(`execution check rejected with HTTP ${resp.status}`);
    return (await resp.json()) as ExecutionCheckResponse;
  }
}

export class ProofGuard {
  readonly #verifier: JwksVerifier;
  readonly #checker: ExecutionChecker;
  readonly #nowMs: () => number;
  readonly #maxCheckWindowMs: number;

  constructor(
    verifier: JwksVerifier,
    checker: ExecutionChecker,
    nowMs: () => number = () => Date.now(),
    maxCheckWindowMs = DEFAULT_MAX_CHECK_WINDOW_MS,
  ) {
    this.#verifier = verifier;
    this.#checker = checker;
    this.#nowMs = nowMs;
    this.#maxCheckWindowMs = maxCheckWindowMs > 0 ? maxCheckWindowMs : DEFAULT_MAX_CHECK_WINDOW_MS;
  }

  async authorizeControlled(dispatch: Record<string, unknown>, expected: ControlledExpectation): Promise<ControlledDecision> {
    const req = dispatch.request as Record<string, unknown>;
    const cmd = dispatch.command as Record<string, unknown>;
    const auth = dispatch.authorization as Record<string, unknown>;
    if (!req || !cmd || !auth) throw new AdapterAuthError("malformed controlled dispatch");
    if (
      expected.adapterId !== cmd.adapterId ||
      expected.receiverId !== cmd.receiverId ||
      expected.spec.capabilityId !== req.capabilityId ||
      expected.spec.capabilityVersion !== req.capabilityVersion ||
      expected.spec.canonicalizerVersion !== cmd.canonicalizerVersion ||
      (expected.policyVersion && expected.policyVersion !== cmd.policyVersion) ||
      (expected.expectedOperation && expected.expectedOperation !== cmd.operation) ||
      (expected.expectedRecipient && expected.expectedRecipient !== cmd.recipient) ||
      (expected.allowedBusinessLines?.length && !expected.allowedBusinessLines.includes(String(cmd.businessLine)))
    ) {
      throw new AdapterAuthError("dispatch identity mismatch");
    }
    const digests = await computeDigestBinding(cmd, !!expected.spec.requiresPrepare);
    if (digests.paramsSha256 !== req.paramsSha256 || digests.projectionSha256 !== cmd.projectionSha256) {
      throw new AdapterAuthError("digest binding mismatch");
    }
    const deadlineMs = Date.parse(String(req.deadline ?? ""));
    if (!Number.isFinite(deadlineMs) || this.#nowMs() >= deadlineMs) {
      throw new AdapterAuthError("dispatch deadline passed");
    }
    const approved = auth.approved as { approvalProof: string; approver: string } | undefined;
    if (expected.requireApproval && !approved) throw new AdapterAuthError("approval proof required");
    const revEpoch = Number(auth.revocationEpoch);
    let approvalJti = "";
    let approvalExpMs = Infinity;
    if (approved) {
      const life = await this.#verifier.verifyApprovalProof(approved.approvalProof, expected.domain, {
        audience: expected.audience,
        effectId: String(req.effectId),
        capabilityVersion: String(req.capabilityVersion),
        resource: String(cmd.resource),
        paramsSha256: digests.paramsSha256,
        projectionSha256: digests.projectionSha256,
        approver: approved.approver,
        revocationEpoch: revEpoch,
      });
      approvalJti = life.jti;
      approvalExpMs = life.expiresAtMs;
    }
    const labelsSha = await computeDataLabelsSha256(cmd.dataLabels as string[] | undefined);
    const execProof = String(auth.executionProof ?? "");
    const execLife = await this.#verifier.verifyExecutionProof(execProof, expected.domain, {
      audience: expected.audience,
      businessLine: String(cmd.businessLine),
      endUser: String(cmd.endUser),
      sessionId: String(cmd.sessionId),
      execId: String(cmd.execId),
      effectId: String(req.effectId),
      adapterId: String(cmd.adapterId),
      receiverId: String(cmd.receiverId),
      recipient: String(cmd.recipient),
      resource: String(cmd.resource),
      operation: String(cmd.operation),
      capabilityId: String(req.capabilityId),
      capabilityVersion: String(req.capabilityVersion),
      canonicalizerVersion: String(cmd.canonicalizerVersion),
      paramsSha256: digests.paramsSha256,
      projectionSha256: digests.projectionSha256,
      policyVersion: String(cmd.policyVersion),
      dataLabelsSha256: labelsSha,
      dispatchEpoch: Number(req.dispatchEpoch),
      deliveryNo: Number(req.deliveryNo),
      sessionSeq: Number(cmd.sessionSeq),
      revocationEpoch: revEpoch,
      approvalRequired: !!approved,
      approvalJti,
    });
    if (execLife.expiresAtMs > deadlineMs || (approved && execLife.expiresAtMs > approvalExpMs)) {
      throw new AdapterAuthError("execution proof exceeds deadline or approval lifetime");
    }
    const requestId = expected.requestId || `chk:${String(req.effectId)}:${String(req.deliveryNo)}`;
    const check = await this.#checker.checkExecution({
      requestId,
      sessionId: String(cmd.sessionId),
      effectId: String(req.effectId),
      dispatchEpoch: Number(req.dispatchEpoch),
      deliveryNo: Number(req.deliveryNo),
      executionProof: execProof,
    });
    const checkedAtMs = this.#nowMs();
    if (check.requestId !== requestId || !check.authorized || check.rejectionCode || check.revocationEpoch !== revEpoch) {
      throw new AdapterAuthError("authority rejected execution check");
    }
    const validUntilMs = Math.min(execLife.expiresAtMs, Date.parse(check.validUntil), checkedAtMs + this.#maxCheckWindowMs);
    if (!Number.isFinite(validUntilMs) || checkedAtMs >= validUntilMs) {
      throw new AdapterAuthError("execution check window elapsed");
    }
    return { executionJti: execLife.jti, approvalJti, revocationEpoch: revEpoch, validUntilMs };
  }
}
