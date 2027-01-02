// EdDSA (Ed25519) JWKS and proof JWT verifier for Yanshi v1 controlled adapters.

import {
  AdapterAuthError,
  ApprovalExpiredError,
  CLOCK_SKEW_SEC,
  DEFAULT_APPROVAL_PROOF_MAX_TTL_SEC,
  DEFAULT_EXECUTION_PROOF_MAX_TTL_SEC,
  DispatchDeadlineError,
  InvalidBindingError,
  InvalidTokenError,
  b64UrlDecode,
  bytesOf,
  singleAudienceMatches,
  textDecoder,
  validText,
  type ApprovalBinding,
  type ExecutionBinding,
  type JwksDocument,
  type TokenLifetime,
} from "./adapter_common.js";
import { sha256Hex } from "./adapter_digest.js";
import { canonicalizeJSON } from "./jcs.js";

/** Compute the canonical JCS SHA-256 fingerprint of a kernel JWKS sorted by kid. */
export async function computeKeysetSha256(jwks: JwksDocument): Promise<string> {
  const verifier = await JwksVerifier.fromJwks(jwks);
  return verifier.keysetSha256;
}

export class JwksVerifier {
  readonly #keys: Map<string, { purpose: string; domain: string; cryptoKey: CryptoKey }>;
  readonly #keysetSha256: string;
  readonly #nowMs: () => number;
  readonly #approvalMaxTtlSec: number;
  readonly #executionMaxTtlSec: number;

  private constructor(
    keys: Map<string, { purpose: string; domain: string; cryptoKey: CryptoKey }>,
    keysetSha256: string,
    nowMs: () => number,
    approvalMaxTtlSec: number,
    executionMaxTtlSec: number,
  ) {
    this.#keys = keys;
    this.#keysetSha256 = keysetSha256;
    this.#nowMs = nowMs;
    this.#approvalMaxTtlSec = approvalMaxTtlSec;
    this.#executionMaxTtlSec = executionMaxTtlSec;
  }

  /** Canonical JCS SHA-256 fingerprint of this JWKS snapshot sorted by kid. */
  get keysetSha256(): string {
    return this.#keysetSha256;
  }

  static async fromJwks(
    jwks: JwksDocument,
    nowMs: () => number = () => Date.now(),
    opts?: { approvalMaxTtlSec?: number; executionMaxTtlSec?: number },
  ): Promise<JwksVerifier> {
    if (!Array.isArray(jwks.keys)) throw new AdapterAuthError("JWKS missing keys array");
    const map = new Map<string, { purpose: string; domain: string; cryptoKey: CryptoKey }>();
    const seenPub = new Set<string>();
    const canonicalKeys: Array<{
      kty: string;
      crv: string;
      alg: string;
      use: string;
      kid: string;
      x: string;
      yanshi_purpose: string;
      yanshi_domain: string;
    }> = [];
    for (const k of jwks.keys) {
      if (k.kty !== "OKP" || k.crv !== "Ed25519" || k.alg !== "EdDSA") continue;
      if (k.use !== undefined && k.use !== "sig") throw new AdapterAuthError("unsupported JWK use");
      const purpose = "yanshi_purpose" in k ? k.yanshi_purpose : k.purpose;
      const domain = "yanshi_domain" in k ? k.yanshi_domain : k.domain;
      if (!validText(k.kid, k.x, purpose, domain)) throw new AdapterAuthError("JWK missing required fields");
      if (map.has(k.kid)) throw new AdapterAuthError("duplicate JWK kid");
      const rawKey = b64UrlDecode(k.x);
      if (rawKey.byteLength !== 32) throw new AdapterAuthError("invalid Ed25519 key length");
      const pubHex = Array.from(rawKey, (b) => b.toString(16).padStart(2, "0")).join("");
      if (seenPub.has(pubHex)) throw new AdapterAuthError("duplicate JWK public key material");
      seenPub.add(pubHex);
      const cryptoKey = await globalThis.crypto.subtle.importKey("raw", rawKey, { name: "Ed25519" }, false, ["verify"]);
      map.set(k.kid, { purpose: purpose!, domain: domain!, cryptoKey });
      canonicalKeys.push({
        kty: "OKP",
        crv: "Ed25519",
        alg: "EdDSA",
        use: "sig",
        kid: k.kid,
        x: k.x,
        yanshi_purpose: purpose!,
        yanshi_domain: domain!,
      });
    }
    canonicalKeys.sort((a, b) => (a.kid < b.kid ? -1 : a.kid > b.kid ? 1 : 0));
    const keysetSha256 = await sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify({ keys: canonicalKeys }))));
    const appMax = opts?.approvalMaxTtlSec && opts.approvalMaxTtlSec > 0 ? opts.approvalMaxTtlSec : DEFAULT_APPROVAL_PROOF_MAX_TTL_SEC;
    const execMax =
      opts?.executionMaxTtlSec && opts.executionMaxTtlSec > 0 && opts.executionMaxTtlSec <= DEFAULT_EXECUTION_PROOF_MAX_TTL_SEC
        ? opts.executionMaxTtlSec
        : DEFAULT_EXECUTION_PROOF_MAX_TTL_SEC;
    return new JwksVerifier(map, keysetSha256, nowMs, appMax, execMax);
  }

  async #verifyJwt(
    token: string,
    expectedPurpose: string,
    domain: string,
    maxTtlSec: number,
    allowSkew: boolean,
  ): Promise<Record<string, unknown>> {
    if (!validText(domain)) throw new InvalidTokenError("invalid domain");
    const parts = token.split(".");
    const [p0, p1, p2] = parts;
    if (parts.length !== 3 || !p0 || !p1 || !p2) throw new InvalidTokenError("malformed JWT");
    let header: Record<string, unknown>;
    let claims: Record<string, unknown>;
    let sig: Uint8Array<ArrayBuffer>;
    try {
      header = JSON.parse(textDecoder.decode(b64UrlDecode(p0))) as Record<string, unknown>;
      claims = JSON.parse(textDecoder.decode(b64UrlDecode(p1))) as Record<string, unknown>;
      sig = b64UrlDecode(p2);
    } catch (err) {
      if (err instanceof AdapterAuthError) throw err;
      throw new InvalidTokenError("JWT decode failed");
    }
    if (!header || typeof header !== "object" || Array.isArray(header)) throw new InvalidTokenError("invalid JWT header");
    for (const key of Object.keys(header)) {
      if (key !== "alg" && key !== "typ" && key !== "kid") throw new InvalidTokenError("unexpected JWT header field");
    }
    const typ = header.typ === undefined ? "" : header.typ;
    if (typeof typ !== "string" || (typ !== "" && typ !== "JWT")) {
      throw new InvalidTokenError("unexpected JWT typ");
    }
    if (header.alg !== "EdDSA") throw new InvalidTokenError("unexpected JWT alg");
    const kid = header.kid;
    if (typeof kid !== "string" || !validText(kid)) throw new InvalidTokenError("missing JWT kid");
    if (sig.byteLength !== 64) throw new InvalidTokenError("invalid Ed25519 signature length");
    const entry = this.#keys.get(kid);
    if (!entry || entry.purpose !== expectedPurpose || entry.domain !== domain) {
      throw new InvalidTokenError("unknown or mismatched JWK");
    }
    const ok = await globalThis.crypto.subtle.verify({ name: "Ed25519" }, entry.cryptoKey, sig, bytesOf(`${p0}.${p1}`));
    if (!ok) throw new InvalidTokenError("JWT signature verification failed");
    const nowSec = this.#nowMs() / 1000;
    const iat = claims.iat;
    const exp = claims.exp;
    if (
      !validText(claims.jti) ||
      typeof iat !== "number" ||
      !Number.isSafeInteger(iat) ||
      typeof exp !== "number" ||
      !Number.isSafeInteger(exp)
    ) {
      throw new InvalidTokenError("JWT missing valid jti, iat, or exp");
    }
    if (exp <= iat || exp - iat > maxTtlSec) {
      throw new InvalidTokenError("JWT lifetime out of bounds");
    }
    if (claims.nbf !== undefined && (typeof claims.nbf !== "number" || !Number.isSafeInteger(claims.nbf) || nowSec < claims.nbf)) {
      throw new InvalidTokenError("JWT not yet valid");
    }
    if (claims.purpose !== expectedPurpose || claims.domain !== domain) {
      throw new InvalidTokenError("JWT claim purpose or domain mismatch");
    }
    if (allowSkew ? nowSec + CLOCK_SKEW_SEC < iat : nowSec < iat) {
      throw new InvalidTokenError("JWT issued in the future");
    }
    if (nowSec >= exp) {
      if (expectedPurpose === "approval_proof") throw new ApprovalExpiredError("approval proof expired");
      throw new DispatchDeadlineError("execution proof expired");
    }
    return claims;
  }

  async verifyApprovalProof(token: string, domain: string, b: ApprovalBinding): Promise<TokenLifetime> {
    const c = await this.#verifyJwt(token, "approval_proof", domain, this.#approvalMaxTtlSec, true);
    if (
      !singleAudienceMatches(c.aud, b.audience) ||
      c.effect_id !== b.effectId ||
      c.capability_version !== b.capabilityVersion ||
      c.resource !== b.resource ||
      c.params_sha256 !== b.paramsSha256 ||
      c.projection_sha256 !== b.projectionSha256 ||
      c.approver !== b.approver ||
      typeof c.revocation_epoch !== "number" ||
      !Number.isSafeInteger(c.revocation_epoch) ||
      c.revocation_epoch !== b.revocationEpoch
    ) {
      throw new InvalidBindingError("approval binding mismatch");
    }
    return { jti: String(c.jti), expiresAtMs: Number(c.exp) * 1000 };
  }

  async verifyExecutionProof(token: string, domain: string, b: ExecutionBinding): Promise<TokenLifetime> {
    const c = await this.#verifyJwt(token, "execution_proof", domain, this.#executionMaxTtlSec, false);
    if (c.protocol_version !== 1 || (b.protocolVersion !== undefined && b.protocolVersion !== 1)) {
      throw new InvalidTokenError("execution proof protocol_version must be 1");
    }
    if (
      !singleAudienceMatches(c.aud, b.audience) ||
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
      typeof c.dispatch_epoch !== "number" ||
      c.dispatch_epoch !== b.dispatchEpoch ||
      typeof c.delivery_no !== "number" ||
      c.delivery_no !== b.deliveryNo ||
      typeof c.session_seq !== "number" ||
      c.session_seq !== b.sessionSeq ||
      typeof c.revocation_epoch !== "number" ||
      c.revocation_epoch !== b.revocationEpoch ||
      typeof c.approval_required !== "boolean" ||
      c.approval_required !== b.approvalRequired ||
      typeof c.approval_jti !== "string" ||
      (b.approvalRequired ? !validText(b.approvalJti) || c.approval_jti !== b.approvalJti : c.approval_jti !== "")
    ) {
      throw new InvalidBindingError("execution binding mismatch");
    }
    if (b.deadlineSeconds !== undefined && b.deadlineNanos !== undefined) {
      if (c.deadline_seconds !== b.deadlineSeconds || c.deadline_nanos !== b.deadlineNanos) {
        throw new InvalidBindingError("execution deadline mismatch");
      }
      if (Number(c.exp) > b.deadlineSeconds) {
        throw new InvalidTokenError("execution proof exceeds deadline");
      }
    }
    return { jti: String(c.jti), expiresAtMs: Number(c.exp) * 1000 };
  }
}
