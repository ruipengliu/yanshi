// Shared constants, types, validators, and deduper for Yanshi v1 adapters.

import { fromJson, type JsonValue } from "@bufbuild/protobuf";
import { ExecutionCheckResponseSchema, IdempotencyMode } from "./gen/yanshi/v1/adapter_pb.js";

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

export class InvalidTokenError extends AdapterAuthError {
  constructor(message: string) {
    super(message);
    this.name = "InvalidTokenError";
  }
}

export class InvalidBindingError extends AdapterAuthError {
  constructor(message: string) {
    super(message);
    this.name = "InvalidBindingError";
  }
}

export class ApprovalExpiredError extends AdapterAuthError {
  constructor(message = "approval proof expired") {
    super(message);
    this.name = "ApprovalExpiredError";
  }
}

export class DispatchDeadlineError extends AdapterAuthError {
  constructor(message = "dispatch deadline passed") {
    super(message);
    this.name = "DispatchDeadlineError";
  }
}

export class ExecutionDeniedError extends AdapterAuthError {
  constructor(message = "authority rejected execution check") {
    super(message);
    this.name = "ExecutionDeniedError";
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

export function normalizeIdempotencyMode(raw: unknown): IdempotencyMode {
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

export const textEncoder = new TextEncoder();
export const textDecoder = new TextDecoder("utf-8", { fatal: true });
export const SURROGATE_RE = /\p{Surrogate}/u;
const UINT64_DECIMAL_RE = /^(?:0|[1-9]\d*)$/;
const RFC3339_RE = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/;

export function validText(...values: unknown[]): boolean {
  return values.every((v) => typeof v === "string" && v.trim().length > 0 && !SURROGATE_RE.test(v));
}

import { assertStrictProtoJSONObject } from "./wire-json.js";

export function parseUint64Safe(value: unknown, field: string): number {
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

export function normalizeExecutionCheckResponse(raw: unknown): ExecutionCheckResponse {
  try {
    assertStrictProtoJSONObject(ExecutionCheckResponseSchema, raw);
    const msg = fromJson(ExecutionCheckResponseSchema, raw as JsonValue, { ignoreUnknownFields: false });
    const rec = raw as Record<string, unknown>;
    const hasRevCamel = Object.prototype.hasOwnProperty.call(rec, "revocationEpoch");
    const hasRevSnake = Object.prototype.hasOwnProperty.call(rec, "revocation_epoch");
    const revocationEpoch =
      hasRevCamel || hasRevSnake ? parseUint64Safe(hasRevCamel ? rec.revocationEpoch : rec.revocation_epoch, "revocationEpoch") : 0;
    const rawValidUntil = Object.prototype.hasOwnProperty.call(rec, "validUntil") ? rec.validUntil : rec.valid_until;
    const validUntil = typeof rawValidUntil === "string" ? rawValidUntil : "";
    const out: ExecutionCheckResponse = {
      requestId: msg.requestId,
      authorized: msg.authorized,
      revocationEpoch,
      validUntil,
    };
    if (msg.rejectionCode) {
      out.rejectionCode = msg.rejectionCode;
    }
    return out;
  } catch (err) {
    if (err instanceof AdapterAuthError) throw err;
    throw new AdapterAuthError(`invalid execution check response: ${err instanceof Error ? err.message : String(err)}`);
  }
}

function b64UrlEncode(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return globalThis.btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

export function b64UrlDecode(segment: string): Uint8Array<ArrayBuffer> {
  if (!segment || /[+/=]/.test(segment)) throw new InvalidTokenError("invalid base64url segment");
  const padded = segment.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (segment.length % 4)) % 4);
  const bin = globalThis.atob(padded);
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  if (b64UrlEncode(out) !== segment) throw new InvalidTokenError("non-canonical base64url segment");
  return out;
}

export function bytesOf(text: string): Uint8Array<ArrayBuffer> {
  const encoded = textEncoder.encode(text);
  const buf = new Uint8Array(new ArrayBuffer(encoded.byteLength));
  buf.set(encoded);
  return buf;
}

export function singleAudienceMatches(aud: unknown, expected: string): boolean {
  if (typeof aud === "string") return validText(aud) && aud === expected;
  if (Array.isArray(aud) && aud.length === 1 && typeof aud[0] === "string") {
    return validText(aud[0]) && aud[0] === expected;
  }
  return false;
}

export function parseRfc3339Parts(raw: string): { seconds: number; nanos: number } {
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
