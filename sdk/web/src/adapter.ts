// Effect adapter verifier SDK for Yanshi v2 controlled dispatch.
// Uses standard Web Crypto (Ed25519) and Fetch APIs so it bundles cleanly for browsers and Node 22+.

import { fromJson, type JsonValue } from "@bufbuild/protobuf";
import { ControlledDispatchSchema, ExecutionCheckResponseSchema, IdempotencyMode } from "./gen/yanshi/v2/adapter_pb.js";
import { canonicalizeJSON } from "./jcs.js";

export const DEFAULT_MAX_CHECK_WINDOW_MS = 2000;
export const DEFAULT_APPROVAL_PROOF_MAX_TTL_SEC = 300;
export const DEFAULT_EXECUTION_PROOF_MAX_TTL_SEC = 60;
export const CLOCK_SKEW_SEC = 30;
export const DEFAULT_DEDUPER_MAX_ENTRIES = 10_000;

export class AdapterAuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AdapterAuthError";
  }
}

export class ReplayConflictError extends AdapterAuthError {
  constructor(message = "execution proof jti replayed") {
    super(message);
    this.name = "ReplayConflictError";
  }
}

export interface JwkKey {
  kty: string;
  crv: string;
  alg: string;
  use?: string;
  kid: string;
  x: string;
  purpose?: string;
  domain?: string;
  yanshi_purpose?: string;
  yanshi_domain?: string;
}

export interface JwksDocument {
  keys: JwkKey[];
}

export interface TokenLifetime {
  jti: string;
  expiresAtMs: number;
}

export interface DigestBindingContext {
  sessionId: string;
  effectId: string;
  capabilityId: string;
  recipient: string;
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
  protocolVersion?: number;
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
  deadlineSeconds?: number;
  deadlineNanos?: number;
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
    idempotencyMode?: IdempotencyMode | string;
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
  replay: boolean;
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

/**
 * Records consumed execution proof JTIs to block replay within the active TTL window.
 * Implementations must throw `ReplayConflictError` or return `false` on replay.
 */
export interface ReceiptDeduper {
  claimExecution(effectId: string, jti: string): boolean | Promise<boolean>;
  claimApprovalMode?(effectId: string, jti: string, mode: IdempotencyMode): boolean | Promise<boolean>;
  claimEffectMode?(effectId: string, key: string, mode: IdempotencyMode): boolean | Promise<boolean>;
}

function normalizeIdempotencyMode(raw: unknown): IdempotencyMode {
  if (
    raw === undefined ||
    raw === null ||
    raw === "" ||
    raw === 0 ||
    raw === "IDEMPOTENCY_MODE_UNSPECIFIED" ||
    raw === 1 ||
    raw === "IDEMPOTENCY_MODE_NONE"
  ) {
    return IdempotencyMode.NONE;
  }
  if (raw === 2 || raw === "IDEMPOTENCY_MODE_KEYED_RETRY") {
    return IdempotencyMode.KEYED_RETRY;
  }
  throw new AdapterAuthError("unsupported idempotencyMode");
}

/**
 * Bounded in-memory `ReceiptDeduper` for single-process runs and tests.
 * Fails closed with `ReplayConflictError` if a map is saturated with unexpired entries.
 */
export class MemoryReceiptDeduper implements ReceiptDeduper {
  readonly #nowMs: () => number;
  readonly #windowMs: number;
  readonly #maxEntries: number;
  readonly #entries = new Map<string, { effectId: string; mode: IdempotencyMode; expiresAtMs: number }>();
  readonly #approvals = new Map<string, { effectId: string; mode: IdempotencyMode; expiresAtMs: number }>();
  readonly #effects = new Map<string, { effectId: string; mode: IdempotencyMode; expiresAtMs: number }>();

  constructor(opts?: { nowMs?: () => number; windowMs?: number; maxEntries?: number }) {
    const windowMs = opts?.windowMs ?? (DEFAULT_APPROVAL_PROOF_MAX_TTL_SEC + CLOCK_SKEW_SEC) * 1000;
    const maxEntries = opts?.maxEntries ?? DEFAULT_DEDUPER_MAX_ENTRIES;
    if (windowMs <= 0 || maxEntries <= 0) {
      throw new Error("windowMs and maxEntries must be positive");
    }
    this.#nowMs = opts?.nowMs ?? (() => Date.now());
    this.#windowMs = windowMs;
    this.#maxEntries = maxEntries;
  }

  #claimInto(
    table: Map<string, { effectId: string; mode: IdempotencyMode; expiresAtMs: number }>,
    effectId: string,
    key: string,
    mode: IdempotencyMode,
    label: string,
  ): boolean {
    if (!validText(effectId, key)) throw new AdapterAuthError("effectId and key are required");
    const now = this.#nowMs();
    for (const [entryKey, entry] of table) {
      if (now < entry.expiresAtMs) break;
      table.delete(entryKey);
    }
    const prior = table.get(key);
    if (prior) {
      if (prior.effectId === effectId && prior.mode === IdempotencyMode.KEYED_RETRY && mode === IdempotencyMode.KEYED_RETRY) {
        return true;
      }
      throw new ReplayConflictError(`${label} proof jti replayed`);
    }
    if (table.size >= this.#maxEntries) {
      throw new ReplayConflictError("receipt deduper capacity exceeded");
    }
    table.set(key, { effectId, mode, expiresAtMs: now + this.#windowMs });
    return false;
  }

  claimExecution(effectId: string, jti: string): boolean {
    this.#claimInto(this.#entries, effectId, jti, IdempotencyMode.NONE, "execution");
    return true;
  }

  claimApprovalMode(effectId: string, jti: string, mode: IdempotencyMode): boolean {
    return this.#claimInto(this.#approvals, effectId, jti, mode, "approval");
  }

  claimEffectMode(effectId: string, key: string, mode: IdempotencyMode): boolean {
    return this.#claimInto(this.#effects, effectId, key, mode, "effect");
  }
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });
const SURROGATE_RE = /\p{Surrogate}/u;
const DIGEST_RE = /^[0-9a-f]{64}$/;
const UINT64_DECIMAL_RE = /^(?:0|[1-9]\d*)$/;
const RFC3339_RE = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/;
const RESERVED_TLDS = new Set(["local", "localhost", "internal", "lan"]);

function validText(...values: unknown[]): boolean {
  return values.every((v) => typeof v === "string" && v.trim().length > 0 && !SURROGATE_RE.test(v));
}

function validDigest(value: unknown): value is string {
  return typeof value === "string" && DIGEST_RE.test(value);
}

function pickAlias(rec: Record<string, unknown>, camel: string, snake: string): unknown {
  const hasCamel = Object.prototype.hasOwnProperty.call(rec, camel);
  const hasSnake = Object.prototype.hasOwnProperty.call(rec, snake);
  if (hasCamel && hasSnake) {
    throw new AdapterAuthError(`ambiguous duplicate field: ${camel}`);
  }
  return hasCamel ? rec[camel] : hasSnake ? rec[snake] : undefined;
}

function parseUint64Safe(value: unknown, field: string): number {
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new AdapterAuthError(`invalid ${field}`);
    }
    return value === 0 ? 0 : value;
  }
  if (typeof value === "string") {
    if (!UINT64_DECIMAL_RE.test(value)) {
      throw new AdapterAuthError(`invalid ${field}`);
    }
    const big = BigInt(value);
    if (big > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new AdapterAuthError(`invalid ${field}: exceeds safe integer range`);
    }
    return Number(big);
  }
  throw new AdapterAuthError(`invalid ${field}`);
}

function normalizeExecutionCheckResponse(raw: unknown): ExecutionCheckResponse {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new AdapterAuthError("malformed execution check response");
  }
  const rec = raw as Record<string, unknown>;
  try {
    fromJson(ExecutionCheckResponseSchema, rec as JsonValue, { ignoreUnknownFields: false });
  } catch (err) {
    throw new AdapterAuthError(`invalid execution check response: ${err instanceof Error ? err.message : String(err)}`);
  }
  const rawRequestId = pickAlias(rec, "requestId", "request_id");
  const requestId = rawRequestId === undefined ? "" : rawRequestId;
  if (typeof requestId !== "string") {
    throw new AdapterAuthError("invalid execution check requestId");
  }
  const rawAuthorized = Object.prototype.hasOwnProperty.call(rec, "authorized") ? rec.authorized : undefined;
  const authorized = rawAuthorized === undefined ? false : rawAuthorized;
  if (typeof authorized !== "boolean") {
    throw new AdapterAuthError("invalid execution check authorized");
  }
  const rawRevEpoch = pickAlias(rec, "revocationEpoch", "revocation_epoch");
  const revocationEpoch = rawRevEpoch === undefined ? 0 : parseUint64Safe(rawRevEpoch, "execution check revocationEpoch");
  const rawValidUntil = pickAlias(rec, "validUntil", "valid_until");
  const validUntil = rawValidUntil === undefined ? "" : rawValidUntil;
  if (typeof validUntil !== "string") {
    throw new AdapterAuthError("invalid execution check validUntil");
  }
  const rawRejectionCode = pickAlias(rec, "rejectionCode", "rejection_code");
  if (rawRejectionCode !== undefined && typeof rawRejectionCode !== "string") {
    throw new AdapterAuthError("invalid execution check rejectionCode");
  }
  const out: ExecutionCheckResponse = { requestId, authorized, revocationEpoch, validUntil };
  if (rawRejectionCode !== undefined && rawRejectionCode !== "") {
    out.rejectionCode = rawRejectionCode;
  }
  return out;
}

function b64UrlEncode(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return globalThis.btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function b64UrlDecode(segment: string): Uint8Array<ArrayBuffer> {
  if (!segment || /[+/=]/.test(segment)) throw new AdapterAuthError("invalid base64url segment");
  const padded = segment.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (segment.length % 4)) % 4);
  const bin = globalThis.atob(padded);
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  if (b64UrlEncode(out) !== segment) throw new AdapterAuthError("non-canonical base64url segment");
  return out;
}

function b64Decode(raw: string): Uint8Array<ArrayBuffer> {
  if (!raw) throw new AdapterAuthError("missing base64 payload");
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

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function compareUtf8(a: string, b: string): number {
  const ab = textEncoder.encode(a);
  const bb = textEncoder.encode(b);
  const len = Math.min(ab.length, bb.length);
  for (let i = 0; i < len; i++) {
    if (ab[i]! !== bb[i]!) return ab[i]! - bb[i]!;
  }
  return ab.length - bb.length;
}

function singleAudienceMatches(aud: unknown, expected: string): boolean {
  if (typeof aud === "string") return validText(aud) && aud === expected;
  if (Array.isArray(aud) && aud.length === 1 && typeof aud[0] === "string") {
    return validText(aud[0]) && aud[0] === expected;
  }
  return false;
}

function parseRfc3339Parts(raw: string): { seconds: number; nanos: number } {
  const match = RFC3339_RE.exec(raw);
  if (!match) throw new AdapterAuthError("invalid timestamp");
  const ms = Date.parse(raw);
  if (!Number.isFinite(ms)) throw new AdapterAuthError("invalid timestamp");
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  const frac = match[7] ?? "";
  const nanos = frac ? Number(frac.padEnd(9, "0")) : 0;
  let offsetSec = 0;
  if (match[8] !== "Z") {
    const sign = match[9] === "+" ? 1 : -1;
    offsetSec = sign * (Number(match[10]) * 3600 + Number(match[11]) * 60);
  }
  const seconds = Math.floor(Date.UTC(year, month - 1, day, hour, minute, second) / 1000) - offsetSec;
  return { seconds, nanos };
}

function validExternalUrl(raw: unknown): boolean {
  if (typeof raw !== "string" || SURROGATE_RE.test(raw) || /[\\\r\n\t]/.test(raw)) return false;
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    return false;
  }
  if (u.protocol !== "https:" || u.username || u.password) return false;
  if (!/^https:\/\//i.test(raw)) return false;
  const afterScheme = raw.slice(8);
  const authEnd = afterScheme.search(/[/?#]/);
  const authority = authEnd === -1 ? afterScheme : afterScheme.slice(0, authEnd);
  if (!authority || authority.includes("@")) return false;
  if (u.port !== "" && u.port !== "443") return false;
  const labels = u.hostname.toLowerCase().split(".");
  if (labels.length < 2) return false;
  const tld = labels[labels.length - 1] ?? "";
  if (!tld || tld[0]! < "a" || tld[0]! > "z" || RESERVED_TLDS.has(tld)) return false;
  for (const label of labels) {
    if (!label || label.length > 63 || label.startsWith("-") || label.endsWith("-")) return false;
    if (!/^[a-z0-9-]+$/.test(label)) return false;
  }
  return true;
}

export async function computeDataLabelsSha256(labels?: string[]): Promise<string> {
  if (labels === undefined) {
    return sha256Hex(bytesOf("[]"));
  }
  if (!Array.isArray(labels)) {
    throw new AdapterAuthError("dataLabels must be an array of strings");
  }
  let prev = "";
  for (let i = 0; i < labels.length; i++) {
    const label = labels[i];
    if (typeof label !== "string" || !label || SURROGATE_RE.test(label) || (i > 0 && compareUtf8(prev, label) >= 0)) {
      throw new AdapterAuthError("dataLabels must be non-empty unique strings in strictly increasing order");
    }
    prev = label;
  }
  return sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify(labels))));
}

async function hashSafetyProjection(recipient: string, payloadSha: string, projection: unknown): Promise<string> {
  if (!projection || typeof projection !== "object" || Array.isArray(projection)) {
    throw new AdapterAuthError("missing safetyProjection");
  }
  const p = projection as Record<string, unknown>;
  const projRecipient = p.recipient;
  const projPayloadSha = "payloadSha256" in p ? p.payloadSha256 : p.payload_sha256;
  if (!validText(recipient) || projRecipient !== recipient || !validDigest(payloadSha) || projPayloadSha !== payloadSha) {
    throw new AdapterAuthError("safetyProjection recipient or payloadSha256 mismatch");
  }

  const rawTexts = p.texts ?? [];
  if (!Array.isArray(rawTexts) || !rawTexts.every((t) => typeof t === "string" && !SURROGATE_RE.test(t))) {
    throw new AdapterAuthError("invalid safetyProjection texts");
  }
  const rawArtifacts = ("artifactRefs" in p ? p.artifactRefs : p.artifact_refs) ?? [];
  if (!Array.isArray(rawArtifacts) || !rawArtifacts.every((a) => typeof a === "string" && !SURROGATE_RE.test(a))) {
    throw new AdapterAuthError("invalid safetyProjection artifact_refs");
  }
  const rawUrls = ("externalUrls" in p ? p.externalUrls : p.external_urls) ?? [];
  if (!Array.isArray(rawUrls) || !rawUrls.every((u) => validExternalUrl(u))) {
    throw new AdapterAuthError("invalid safetyProjection external_urls");
  }

  const projected: Record<string, unknown> = {};
  if (rawTexts.length > 0) projected.texts = rawTexts;
  if (rawArtifacts.length > 0) projected.artifact_refs = rawArtifacts;
  if (rawUrls.length > 0) projected.external_urls = rawUrls;
  projected.recipient = projRecipient;
  projected.payload_sha256 = projPayloadSha;
  return sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify(projected))));
}

export async function computeDigestBinding(
  command: Record<string, unknown>,
  requiresPrepare: boolean,
  binding?: DigestBindingContext,
): Promise<{ paramsSha256: string; projectionSha256: string }> {
  const sessionId = binding?.sessionId ?? (command.sessionId as string | undefined);
  const effectId = binding?.effectId;
  const capabilityId = binding?.capabilityId;
  const recipient = binding?.recipient ?? (command.recipient as string | undefined);
  if (!validText(sessionId, effectId, capabilityId, recipient)) {
    throw new AdapterAuthError("sessionId, effectId, capabilityId, and recipient are required");
  }

  let paramsSha256: string;
  let payloadSha: string;
  let projection: unknown;

  if (requiresPrepare) {
    const prepared = command.prepared as Record<string, unknown> | undefined;
    if (!prepared || command.json !== undefined) {
      throw new AdapterAuthError("missing prepared payload or unexpected json payload");
    }
    const rejectionCode = String(prepared.rejectionCode ?? prepared.rejection_code ?? "");
    const resourceVersion = String(prepared.resourceVersion ?? prepared.resource_version ?? "");
    if (rejectionCode !== "" || !resourceVersion || SURROGATE_RE.test(resourceVersion)) {
      throw new AdapterAuthError("invalid prepared command metadata");
    }
    const immutableBytes = b64Decode(String(prepared.immutableCommand ?? prepared.immutable_command ?? ""));
    const manifestBytes = b64Decode(String(prepared.displayManifestJcs ?? prepared.display_manifest_jcs ?? ""));
    const manifestText = textDecoder.decode(manifestBytes);
    const canonicalManifest = canonicalizeJSON(manifestText);
    if (!bytesEqual(bytesOf(canonicalManifest), manifestBytes)) {
      throw new AdapterAuthError("displayManifestJcs is not canonically encoded");
    }
    payloadSha = await sha256Hex(immutableBytes);
    const manifestSha = await sha256Hex(manifestBytes);
    paramsSha256 = await sha256Hex(bytesOf(`yanshi.prepare.v1\0${payloadSha}${manifestSha}${resourceVersion}`));
    projection = prepared.safetyProjection ?? prepared.safety_projection;
  } else {
    if (command.prepared !== undefined && command.prepared !== null) {
      throw new AdapterAuthError("unexpected prepared payload when requiresPrepare is false");
    }
    const jsonCmd = command.json as Record<string, unknown> | undefined;
    if (!jsonCmd) throw new AdapterAuthError("missing json command payload");
    const paramsText = textDecoder.decode(b64Decode(String(jsonCmd.paramsJson ?? jsonCmd.params_json ?? "")));
    paramsSha256 = await sha256Hex(bytesOf(canonicalizeJSON(paramsText)));
    payloadSha = paramsSha256;
    projection = jsonCmd.safetyProjection ?? jsonCmd.safety_projection;
  }

  const projInner = await hashSafetyProjection(recipient!, payloadSha, projection);
  const projectionSha256 = await sha256Hex(bytesOf(`yanshi.approval-projection.v1\0${projInner}${sessionId!}\0${capabilityId!}`));
  return { paramsSha256, projectionSha256 };
}

export class JwksVerifier {
  readonly #keys: Map<string, { purpose: string; domain: string; cryptoKey: CryptoKey }>;
  readonly #nowMs: () => number;
  readonly #approvalMaxTtlSec: number;
  readonly #executionMaxTtlSec: number;

  private constructor(
    keys: Map<string, { purpose: string; domain: string; cryptoKey: CryptoKey }>,
    nowMs: () => number,
    approvalMaxTtlSec: number,
    executionMaxTtlSec: number,
  ) {
    this.#keys = keys;
    this.#nowMs = nowMs;
    this.#approvalMaxTtlSec = approvalMaxTtlSec;
    this.#executionMaxTtlSec = executionMaxTtlSec;
  }

  static async fromJwks(
    jwks: JwksDocument,
    nowMs: () => number = () => Date.now(),
    opts?: { approvalMaxTtlSec?: number; executionMaxTtlSec?: number },
  ): Promise<JwksVerifier> {
    if (!Array.isArray(jwks.keys)) throw new AdapterAuthError("JWKS missing keys array");
    const map = new Map<string, { purpose: string; domain: string; cryptoKey: CryptoKey }>();
    const seenPub = new Set<string>();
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
    }
    const appMax = opts?.approvalMaxTtlSec && opts.approvalMaxTtlSec > 0 ? opts.approvalMaxTtlSec : DEFAULT_APPROVAL_PROOF_MAX_TTL_SEC;
    const execMax =
      opts?.executionMaxTtlSec && opts.executionMaxTtlSec > 0 && opts.executionMaxTtlSec <= DEFAULT_EXECUTION_PROOF_MAX_TTL_SEC
        ? opts.executionMaxTtlSec
        : DEFAULT_EXECUTION_PROOF_MAX_TTL_SEC;
    return new JwksVerifier(map, nowMs, appMax, execMax);
  }

  async #verifyJwt(
    token: string,
    expectedPurpose: string,
    domain: string,
    maxTtlSec: number,
    allowSkew: boolean,
  ): Promise<Record<string, unknown>> {
    if (!validText(domain)) throw new AdapterAuthError("invalid domain");
    const parts = token.split(".");
    const [p0, p1, p2] = parts;
    if (parts.length !== 3 || !p0 || !p1 || !p2) throw new AdapterAuthError("malformed JWT");
    const header = JSON.parse(textDecoder.decode(b64UrlDecode(p0))) as Record<string, unknown>;
    const claims = JSON.parse(textDecoder.decode(b64UrlDecode(p1))) as Record<string, unknown>;
    const sig = b64UrlDecode(p2);
    if (!header || typeof header !== "object" || Array.isArray(header)) throw new AdapterAuthError("invalid JWT header");
    for (const key of Object.keys(header)) {
      if (key !== "alg" && key !== "typ" && key !== "kid") throw new AdapterAuthError("unexpected JWT header field");
    }
    const typ = header.typ === undefined ? "" : header.typ;
    if (typeof typ !== "string" || (typ !== "" && typ !== "JWT")) {
      throw new AdapterAuthError("unexpected JWT typ");
    }
    if (header.alg !== "EdDSA") throw new AdapterAuthError("unexpected JWT alg");
    const kid = header.kid;
    if (typeof kid !== "string" || !validText(kid)) throw new AdapterAuthError("missing JWT kid");
    if (sig.byteLength !== 64) throw new AdapterAuthError("invalid Ed25519 signature length");
    const entry = this.#keys.get(kid);
    if (!entry || entry.purpose !== expectedPurpose || entry.domain !== domain) {
      throw new AdapterAuthError("unknown or mismatched JWK");
    }
    const ok = await globalThis.crypto.subtle.verify({ name: "Ed25519" }, entry.cryptoKey, sig, bytesOf(`${p0}.${p1}`));
    if (!ok) throw new AdapterAuthError("JWT signature verification failed");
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
      throw new AdapterAuthError("JWT missing valid jti, iat, or exp");
    }
    if (exp <= iat || exp - iat > maxTtlSec) {
      throw new AdapterAuthError("JWT lifetime out of bounds");
    }
    if (claims.nbf !== undefined && (typeof claims.nbf !== "number" || !Number.isSafeInteger(claims.nbf) || nowSec < claims.nbf)) {
      throw new AdapterAuthError("JWT not yet valid");
    }
    if (claims.purpose !== expectedPurpose || claims.domain !== domain) {
      throw new AdapterAuthError("JWT claim purpose or domain mismatch");
    }
    if (allowSkew ? nowSec + CLOCK_SKEW_SEC < iat : nowSec < iat) {
      throw new AdapterAuthError("JWT issued in the future");
    }
    if (nowSec >= exp) throw new AdapterAuthError("JWT expired");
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
      throw new AdapterAuthError("approval binding mismatch");
    }
    return { jti: String(c.jti), expiresAtMs: Number(c.exp) * 1000 };
  }

  async verifyExecutionProof(token: string, domain: string, b: ExecutionBinding): Promise<TokenLifetime> {
    const c = await this.#verifyJwt(token, "execution_proof", domain, this.#executionMaxTtlSec, false);
    if (c.protocol_version !== 1 || (b.protocolVersion !== undefined && b.protocolVersion !== 1)) {
      throw new AdapterAuthError("execution proof protocol_version must be 1");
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
      throw new AdapterAuthError("execution binding mismatch");
    }
    if (b.deadlineSeconds !== undefined && b.deadlineNanos !== undefined) {
      if (c.deadline_seconds !== b.deadlineSeconds || c.deadline_nanos !== b.deadlineNanos) {
        throw new AdapterAuthError("execution deadline mismatch");
      }
      if (Number(c.exp) > b.deadlineSeconds) {
        throw new AdapterAuthError("execution proof exceeds deadline");
      }
    }
    return { jti: String(c.jti), expiresAtMs: Number(c.exp) * 1000 };
  }
}

/** HTTP client calling Yanshi's POST /v2/internal/effects/check-execution endpoint. */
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
    return normalizeExecutionCheckResponse(await resp.json());
  }
}

export class ProofGuard {
  readonly #verifier: JwksVerifier;
  readonly #checker: ExecutionChecker;
  readonly #nowMs: () => number;
  readonly #maxCheckWindowMs: number;
  readonly #deduper?: ReceiptDeduper;

  constructor(
    verifier: JwksVerifier,
    checker: ExecutionChecker,
    nowMs: () => number = () => Date.now(),
    maxCheckWindowMs = DEFAULT_MAX_CHECK_WINDOW_MS,
    deduper?: ReceiptDeduper,
  ) {
    this.#verifier = verifier;
    this.#checker = checker;
    this.#nowMs = nowMs;
    this.#maxCheckWindowMs = maxCheckWindowMs > 0 ? maxCheckWindowMs : DEFAULT_MAX_CHECK_WINDOW_MS;
    this.#deduper = deduper;
  }

  async authorizeControlled(dispatch: Record<string, unknown>, expected: ControlledExpectation): Promise<ControlledDecision> {
    try {
      fromJson(ControlledDispatchSchema, dispatch as JsonValue, { ignoreUnknownFields: false });
    } catch (err) {
      throw new AdapterAuthError(`invalid controlled dispatch: ${err instanceof Error ? err.message : String(err)}`);
    }
    if (dispatch.protocolVersion !== 1) {
      throw new AdapterAuthError("expected controlled dispatch protocolVersion 1");
    }
    const req = dispatch.request as Record<string, unknown>;
    const cmd = dispatch.command as Record<string, unknown>;
    const auth = dispatch.authorization as Record<string, unknown>;
    if (!req || !cmd || !auth) throw new AdapterAuthError("malformed controlled dispatch");
    const idemMode = normalizeIdempotencyMode(expected.spec.idempotencyMode);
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
    const digests = await computeDigestBinding(cmd, !!expected.spec.requiresPrepare, {
      sessionId: String(cmd.sessionId ?? ""),
      effectId: String(req.effectId ?? ""),
      capabilityId: String(req.capabilityId ?? ""),
      recipient: String(cmd.recipient ?? ""),
    });
    if (digests.paramsSha256 !== req.paramsSha256 || digests.projectionSha256 !== cmd.projectionSha256) {
      throw new AdapterAuthError("digest binding mismatch");
    }
    const dlParts = parseRfc3339Parts(String(req.deadline ?? ""));
    const deadlineMs = dlParts.seconds * 1000 + Math.floor(dlParts.nanos / 1_000_000);
    if (!Number.isFinite(deadlineMs) || this.#nowMs() >= dlParts.seconds * 1000 + dlParts.nanos / 1_000_000) {
      throw new AdapterAuthError("dispatch deadline passed");
    }
    const hasApproved = Object.prototype.hasOwnProperty.call(auth, "approved") && auth.approved !== undefined && auth.approved !== null;
    const hasExempt = Object.prototype.hasOwnProperty.call(auth, "exempt") && auth.exempt !== undefined && auth.exempt !== null;
    if (hasApproved === hasExempt) {
      throw new AdapterAuthError("authorization must specify exactly one of approved or exempt");
    }
    const approved = hasApproved ? (auth.approved as { approvalProof: string; approver: string }) : undefined;
    if (expected.requireApproval && !approved) throw new AdapterAuthError("approval proof required");
    const revEpoch = parseUint64Safe(auth.revocationEpoch, "revocationEpoch");
    const dispatchEpoch = parseUint64Safe(req.dispatchEpoch, "dispatchEpoch");
    const deliveryNo = parseUint64Safe(req.deliveryNo, "deliveryNo");
    const sessionSeq = parseUint64Safe(cmd.sessionSeq, "sessionSeq");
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
      protocolVersion: 1,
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
      dispatchEpoch,
      deliveryNo,
      sessionSeq,
      revocationEpoch: revEpoch,
      deadlineSeconds: dlParts.seconds,
      deadlineNanos: dlParts.nanos,
      approvalRequired: !!approved,
      approvalJti,
    });
    if (execLife.expiresAtMs > dlParts.seconds * 1000 || (approved && execLife.expiresAtMs > approvalExpMs)) {
      throw new AdapterAuthError("execution proof exceeds deadline or approval lifetime");
    }
    const requestId = expected.requestId || `chk:${String(req.effectId)}:${deliveryNo}`;
    const check = normalizeExecutionCheckResponse(
      await this.#checker.checkExecution({
        requestId,
        sessionId: String(cmd.sessionId),
        effectId: String(req.effectId),
        dispatchEpoch,
        deliveryNo,
        executionProof: execProof,
      }),
    );
    const checkedAtMs = this.#nowMs();
    if (check.requestId !== requestId || !check.authorized || check.rejectionCode || check.revocationEpoch !== revEpoch) {
      throw new AdapterAuthError("authority rejected execution check");
    }
    const validUntilMs = Math.min(execLife.expiresAtMs, Date.parse(check.validUntil), checkedAtMs + this.#maxCheckWindowMs);
    if (!Number.isFinite(validUntilMs) || checkedAtMs >= validUntilMs) {
      throw new AdapterAuthError("execution check window elapsed");
    }
    let replay = false;
    if (this.#deduper) {
      const claimed = await this.#deduper.claimExecution(String(req.effectId), execLife.jti);
      if (!claimed) throw new ReplayConflictError();
      if (approved && approvalJti && this.#deduper.claimApprovalMode) {
        replay = await this.#deduper.claimApprovalMode(String(req.effectId), approvalJti, idemMode);
      } else if (!approved && idemMode === IdempotencyMode.KEYED_RETRY && this.#deduper.claimEffectMode) {
        replay = await this.#deduper.claimEffectMode(
          String(req.effectId),
          `effect:${String(cmd.sessionId)}:${String(req.effectId)}`,
          idemMode,
        );
      }
      if (this.#nowMs() >= validUntilMs) throw new AdapterAuthError("execution check window elapsed");
    }
    return { executionJti: execLife.jti, approvalJti, revocationEpoch: revEpoch, validUntilMs, replay };
  }
}
