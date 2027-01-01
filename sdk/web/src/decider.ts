// Pure-L0 TypeScript DeciderApp implementing Yanshi v1 POST /negotiate and POST /decide
// (both unary application/json and streaming application/x-ndjson) using standard Fetch Request/Response.

import { fromJson, toJson, type DescMessage, type JsonValue } from "@bufbuild/protobuf";
import { ExecutionControlKind, OutcomeKnowledge, type MandatoryConstraint } from "./gen/yanshi/v1/event_pb.js";
import {
  CommitBarrier,
  DecideRequestSchema,
  EffectKind,
  NegotiateRequestSchema,
  ProposalSchema,
  type DecideRequest,
  type Proposal,
} from "./gen/yanshi/v1/execution_pb.js";
import { canonicalizeJSON } from "./jcs.js";

export const PROTOCOL_MAJOR = 1;
export const PROTOCOL_MINOR = 0;
export const TIER_L0_MEDIATED = "TIER_L0_MEDIATED";
export const TIER_STEP_CHECKPOINT = "TIER_STEP_CHECKPOINT";
export const STANDARD_SEMANTICS = ["strict_proposal_json", "effect_intents", "durable_control"] as const;
export const CONTENT_TYPE_JSON = "application/json";
export const CONTENT_TYPE_NDJSON = "application/x-ndjson";
export const MAX_NEGOTIATE_BYTES = 64 * 1024;
export const MAX_EXACT_SNAPSHOT_BYTES = 64 * 1024;
export const MAX_DECIDE_BODY_BYTES = 8 * 1024 * 1024;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const copy = new Uint8Array(new ArrayBuffer(bytes.byteLength));
  copy.set(bytes);
  const digest = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", copy));
  return Array.from(digest, (b) => b.toString(16).padStart(2, "0")).join("");
}

function bytesToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return globalThis.btoa(bin);
}

function knownTier(tier: string): boolean {
  return tier === TIER_L0_MEDIATED || tier === TIER_STEP_CHECKPOINT;
}

function supportsAll(have: readonly string[], needed: readonly string[]): boolean {
  const available = new Set(have);
  const requested = new Set(needed);
  if (available.has("") || requested.has("") || available.size !== have.length || requested.size !== needed.length) {
    return false;
  }
  for (const item of requested) {
    if (!available.has(item)) return false;
  }
  return true;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

/**
 * Verifies a raw JSON value has no camelCase/snake_case alias collisions,
 * conflicting oneof members, or malformed non-array list containers before
 * strict ProtoJSON decoding via @bufbuild/protobuf.
 */
function assertStrictProtoJSONObject(desc: DescMessage, value: unknown): void {
  if (!isPlainObject(value)) {
    throw new Error(`expected JSON object for ${desc.typeName}`);
  }
  const seenOneofs = new Set<string>();
  for (const field of desc.fields) {
    const hasJson = Object.prototype.hasOwnProperty.call(value, field.jsonName);
    const hasProto = field.name !== field.jsonName && Object.prototype.hasOwnProperty.call(value, field.name);
    if (hasJson && hasProto) {
      throw new Error(`duplicate field alias for ${desc.typeName}.${field.name}`);
    }
    if (!hasJson && !hasProto) continue;
    const raw = hasJson ? value[field.jsonName] : value[field.name];
    if (raw === null || raw === undefined) continue;

    if (field.oneof) {
      if (seenOneofs.has(field.oneof.name)) {
        throw new Error(`multiple oneof fields set for ${desc.typeName}.${field.oneof.name}`);
      }
      seenOneofs.add(field.oneof.name);
    }

    if (field.fieldKind === "message") {
      // Well-known wrappers/timestamps/durations serialize as primitives; only validate regular message descriptors.
      if (!field.message.typeName.startsWith("google.protobuf.")) {
        assertStrictProtoJSONObject(field.message, raw);
      }
    } else if (field.fieldKind === "list") {
      if (!Array.isArray(raw)) {
        throw new Error(`expected JSON array for ${desc.typeName}.${field.name}`);
      }
      if (field.listKind === "message" && !field.message.typeName.startsWith("google.protobuf.")) {
        for (const item of raw) {
          assertStrictProtoJSONObject(field.message, item);
        }
      }
    } else if (field.fieldKind === "map") {
      if (!isPlainObject(raw)) {
        throw new Error(`expected JSON object for map ${desc.typeName}.${field.name}`);
      }
      if (field.mapKind === "message" && !field.message.typeName.startsWith("google.protobuf.")) {
        for (const item of Object.values(raw)) {
          assertStrictProtoJSONObject(field.message, item);
        }
      }
    }
  }
}

export interface MandatoryConstraintJSON {
  kind: string;
  version: number;
  value?: string;
}

export interface SafetyProjectionJSON {
  texts?: string[];
  artifactRefs?: string[];
  externalUrls?: string[];
  recipient?: string;
  payloadSha256?: string;
}

export interface EffectIntentJSON {
  intentId: string;
  kind:
    | "EFFECT_KIND_CAPABILITY"
    | "EFFECT_KIND_OUTPUT"
    | "EFFECT_KIND_INTERACTION"
    | "EFFECT_KIND_SCHEDULE"
    | "EFFECT_KIND_CHILD_EXECUTION"
    | "EFFECT_KIND_CANCEL";
  capabilityId?: string;
  capabilityVersion?: string;
  recipient?: string;
  resource?: string;
  paramsJson?: string;
  safetyProjection?: SafetyProjectionJSON;
  compensationOf?: string;
  mandatory?: MandatoryConstraintJSON[];
  optionalMeta?: Record<string, string>;
  targetEffectId?: string;
  artifactRefs?: string[];
  dataLabels?: string[];
}

export interface WaitOrDoneJSON {
  kind:
    | "EXECUTION_CONTROL_KIND_CONTINUE"
    | "EXECUTION_CONTROL_KIND_WAIT_EFFECTS"
    | "EXECUTION_CONTROL_KIND_WAIT_TIMER"
    | "EXECUTION_CONTROL_KIND_DONE"
    | "EXECUTION_CONTROL_KIND_FAIL";
  effectIds?: string[];
  resumeAt?: string;
  failureCode?: string;
}

export interface ProposalJSON {
  proposalId: string;
  execId: string;
  execEpoch: string;
  expectedStateRev: string;
  consumedSeq: string;
  barrier: "COMMIT_BARRIER_STATE_ONLY" | "COMMIT_BARRIER_NO_UNCONSUMED_FACTS" | "COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS";
  newExactSnapshot?: string;
  newExactSnapshotArtifactRef?: string;
  bizStateVersion?: string;
  intents?: EffectIntentJSON[];
  control: WaitOrDoneJSON;
  mandatory?: MandatoryConstraintJSON[];
  optionalMeta?: Record<string, string>;
}

export interface DraftDeltaJSON {
  text?: string;
  reasoning?: string;
}

/** Computes the RFC 8785 JCS canonical SHA-256 hex digest of a JSON value. */
export async function jcsSha256(params: unknown): Promise<{ canonical: string; sha256: string }> {
  const canonical = canonicalizeJSON(JSON.stringify(params ?? {}));
  const sha256 = await sha256Hex(textEncoder.encode(canonical));
  return { canonical, sha256 };
}

/** Builds an EFFECT_KIND_OUTPUT intent with canonical RFC 8785 JCS payload_sha256. */
export async function outputIntent(intentId: string, recipient: string, text: string): Promise<EffectIntentJSON> {
  if (!intentId || !recipient || !text) {
    throw new Error("outputIntent requires intentId, recipient, and text");
  }
  const { canonical, sha256 } = await jcsSha256({ text });
  return {
    intentId,
    kind: "EFFECT_KIND_OUTPUT",
    capabilityId: "output",
    capabilityVersion: "v1",
    recipient,
    resource: `output://${recipient}/${intentId}`,
    paramsJson: bytesToBase64(textEncoder.encode(canonical)),
    safetyProjection: {
      recipient,
      payloadSha256: sha256,
      texts: [text],
    },
  };
}

/** Builds an EFFECT_KIND_CAPABILITY intent with canonical RFC 8785 JCS payload_sha256. */
export async function capabilityIntent(
  intentId: string,
  capabilityId: string,
  capabilityVersion: string,
  recipient: string,
  resource: string,
  params: Record<string, unknown>,
  projection?: Partial<SafetyProjectionJSON>,
): Promise<EffectIntentJSON> {
  if (!intentId || !capabilityId || !capabilityVersion) {
    throw new Error("capabilityIntent requires intentId, capabilityId, and capabilityVersion");
  }
  const { canonical, sha256 } = await jcsSha256(params);
  const safetyProjection: SafetyProjectionJSON = {
    recipient: projection?.recipient ?? recipient,
    payloadSha256: projection?.payloadSha256 ?? sha256,
  };
  if (projection?.texts !== undefined) safetyProjection.texts = projection.texts;
  if (projection?.artifactRefs !== undefined) safetyProjection.artifactRefs = projection.artifactRefs;
  if (projection?.externalUrls !== undefined) safetyProjection.externalUrls = projection.externalUrls;
  return {
    intentId,
    kind: "EFFECT_KIND_CAPABILITY",
    capabilityId,
    capabilityVersion,
    recipient,
    resource,
    paramsJson: bytesToBase64(textEncoder.encode(canonical)),
    safetyProjection,
  };
}

/** Builds an EFFECT_KIND_CANCEL intent targeting an existing effect. */
export function cancelIntent(intentId: string, targetEffectId: string): EffectIntentJSON {
  if (!intentId || !targetEffectId) {
    throw new Error("cancelIntent requires intentId and targetEffectId");
  }
  return {
    intentId,
    kind: "EFFECT_KIND_CANCEL",
    targetEffectId,
  };
}

/** Parsed, validated view of a Yanshi v1 DecideRequest. */
export class DecideContext {
  readonly raw: Record<string, unknown>;
  readonly proto: DecideRequest;
  readonly sessionId: string;
  readonly execId: string;
  readonly bizVersion: string;
  readonly execEpoch: number;
  readonly stateRev: number;
  readonly factsThrough: number;
  readonly consumedSeq: number;
  readonly execEpochBigInt: bigint;
  readonly stateRevBigInt: bigint;
  readonly factsThroughBigInt: bigint;
  readonly consumedSeqBigInt: bigint;
  readonly stepToken: string;
  readonly exactSnapshot: Uint8Array;
  readonly exactSnapshotArtifactRef: string;
  readonly bizStateVersion: string;
  readonly newFacts: Record<string, unknown>[];
  readonly effectResults: Record<string, unknown>[];
  readonly capabilities: Record<string, unknown>[];
  readonly activeDataLabels: string[];
  readonly supersededFacts: Record<string, unknown>[];
  readonly traceparent: string;

  private constructor(init: {
    raw: Record<string, unknown>;
    proto: DecideRequest;
    sessionId: string;
    execId: string;
    bizVersion: string;
    execEpoch: number;
    stateRev: number;
    factsThrough: number;
    consumedSeq: number;
    execEpochBigInt: bigint;
    stateRevBigInt: bigint;
    factsThroughBigInt: bigint;
    consumedSeqBigInt: bigint;
    stepToken: string;
    exactSnapshot: Uint8Array;
    exactSnapshotArtifactRef: string;
    bizStateVersion: string;
    newFacts: Record<string, unknown>[];
    effectResults: Record<string, unknown>[];
    capabilities: Record<string, unknown>[];
    activeDataLabels: string[];
    supersededFacts: Record<string, unknown>[];
    traceparent: string;
  }) {
    this.raw = init.raw;
    this.proto = init.proto;
    this.sessionId = init.sessionId;
    this.execId = init.execId;
    this.bizVersion = init.bizVersion;
    this.execEpoch = init.execEpoch;
    this.stateRev = init.stateRev;
    this.factsThrough = init.factsThrough;
    this.consumedSeq = init.consumedSeq;
    this.execEpochBigInt = init.execEpochBigInt;
    this.stateRevBigInt = init.stateRevBigInt;
    this.factsThroughBigInt = init.factsThroughBigInt;
    this.consumedSeqBigInt = init.consumedSeqBigInt;
    this.stepToken = init.stepToken;
    this.exactSnapshot = init.exactSnapshot;
    this.exactSnapshotArtifactRef = init.exactSnapshotArtifactRef;
    this.bizStateVersion = init.bizStateVersion;
    this.newFacts = init.newFacts;
    this.effectResults = init.effectResults;
    this.capabilities = init.capabilities;
    this.activeDataLabels = init.activeDataLabels;
    this.supersededFacts = init.supersededFacts;
    this.traceparent = init.traceparent;
  }

  static fromPayload(data: unknown, traceparent = ""): DecideContext {
    assertStrictProtoJSONObject(DecideRequestSchema, data);
    const msg = fromJson(DecideRequestSchema, data as JsonValue, { ignoreUnknownFields: false });

    const { sessionId, execId, bizVersion, execEpoch, stateRev, factsThrough, consumedSeq } = msg;
    const exactSnapshot = msg.exactSnapshot;
    const exactSnapshotArtifactRef = msg.exactSnapshotArtifactRef;

    if (
      !sessionId ||
      !execId ||
      !bizVersion ||
      execEpoch <= 0n ||
      consumedSeq > factsThrough ||
      (exactSnapshot.length > 0 && exactSnapshotArtifactRef !== "") ||
      exactSnapshot.length > MAX_EXACT_SNAPSHOT_BYTES
    ) {
      throw new Error("invalid decide envelope");
    }

    // Verify contiguous fact + superseded window from consumedSeq + 1 through factsThrough using exact uint64 bigint.
    let seq = consumedSeq;
    let fi = 0;
    let si = 0;
    while (fi < msg.newFacts.length || si < msg.supersededFacts.length) {
      if (seq >= factsThrough) throw new Error("decide facts exceed upper bound");
      const span = si < msg.supersededFacts.length ? msg.supersededFacts[si] : undefined;
      const fact = fi < msg.newFacts.length ? msg.newFacts[fi] : undefined;
      const next = seq + 1n;
      if (span && span.fromSeq === next) {
        if (!(seq < span.throughSeq && span.throughSeq <= factsThrough)) {
          throw new Error("invalid superseded fact range");
        }
        seq = span.throughSeq;
        si++;
      } else if (fact && fact.seq === next && fact.sessionId === sessionId) {
        seq = next;
        fi++;
      } else {
        throw new Error("invalid decide fact sequence");
      }
    }
    if (seq !== factsThrough) throw new Error("incomplete decide fact sequence");

    const normalized = toJson(DecideRequestSchema, msg) as Record<string, unknown>;
    return new DecideContext({
      raw: normalized,
      proto: msg,
      sessionId,
      execId,
      bizVersion,
      execEpoch: Number(execEpoch),
      stateRev: Number(stateRev),
      factsThrough: Number(factsThrough),
      consumedSeq: Number(consumedSeq),
      execEpochBigInt: execEpoch,
      stateRevBigInt: stateRev,
      factsThroughBigInt: factsThrough,
      consumedSeqBigInt: consumedSeq,
      stepToken: msg.stepToken,
      exactSnapshot,
      exactSnapshotArtifactRef,
      bizStateVersion: msg.bizStateVersion,
      newFacts: Array.isArray(normalized.newFacts) ? (normalized.newFacts as Record<string, unknown>[]) : [],
      effectResults: Array.isArray(normalized.effectResults) ? (normalized.effectResults as Record<string, unknown>[]) : [],
      capabilities: Array.isArray(normalized.capabilities) ? (normalized.capabilities as Record<string, unknown>[]) : [],
      activeDataLabels: [...msg.activeDataLabels],
      supersededFacts: Array.isArray(normalized.supersededFacts) ? (normalized.supersededFacts as Record<string, unknown>[]) : [],
      traceparent,
    });
  }

  /** Returns the complete body matching the latest evidence. Validate its business meaning separately. */
  successfulInlineResult(effectId: string): Record<string, unknown> | undefined {
    if (!effectId) return undefined;
    let latest: Record<string, unknown> | undefined;
    for (const fact of this.newFacts) {
      const event = fact?.effectEvidenceRecorded as Record<string, unknown> | undefined;
      if (event?.effectId === effectId) latest = event;
    }
    if (!latest || (latest.outcomeKnowledge !== "OUTCOME_KNOWLEDGE_SUCCEEDED" && latest.outcomeKnowledge !== OutcomeKnowledge.SUCCEEDED))
      return undefined;
    const { evidenceRef, evidenceSha256 } = latest;
    if (typeof evidenceRef !== "string" || !evidenceRef || typeof evidenceSha256 !== "string" || !evidenceSha256) return undefined;
    const matches = this.effectResults.filter(
      (view) => view?.effectId === effectId && view.evidenceRef === evidenceRef && view.evidenceSha256 === evidenceSha256,
    );
    const view = matches[0];
    if (matches.length !== 1 || !view || (view.inlineOmitted ?? false) !== false) return undefined;
    const body = view.inlineBody as Record<string, unknown> | undefined;
    if (
      !body ||
      typeof body !== "object" ||
      Array.isArray(body) ||
      (body.isError ?? false) !== false ||
      (body.truncated ?? false) !== false
    )
      return undefined;
    return body;
  }

  /** Extracts the latest plain-text user input from inputAccepted facts. */
  lastUserText(): string {
    for (let i = this.newFacts.length - 1; i >= 0; i--) {
      const accepted = this.newFacts[i]?.inputAccepted as Record<string, unknown> | undefined;
      if (!accepted || !Array.isArray(accepted.input)) continue;
      for (const block of accepted.input as Record<string, unknown>[]) {
        const textObj = block?.text as Record<string, unknown> | undefined;
        if (textObj && typeof textObj.text === "string" && textObj.text.length > 0) {
          return textObj.text;
        }
      }
    }
    return "";
  }
}

/** Chainable Proposal builder matching Go and Python Decider SDKs. */
export class ProposalBuilder {
  private readonly ctx: DecideContext;
  private proposalIdValue?: string;
  private barrierValue: ProposalJSON["barrier"] = "COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS";
  private snapshotBytes?: Uint8Array;
  private snapshotRef?: string;
  private bizStateVersionValue?: string;
  private readonly intentsList: EffectIntentJSON[] = [];
  private controlValue?: WaitOrDoneJSON;

  constructor(ctx: DecideContext) {
    this.ctx = ctx;
  }

  proposalId(id: string): this {
    this.proposalIdValue = id;
    return this;
  }

  barrier(b: ProposalJSON["barrier"]): this {
    this.barrierValue = b;
    return this;
  }

  snapshot(data: Uint8Array | string, bizStateVersion = "v1"): this {
    this.snapshotBytes = typeof data === "string" ? textEncoder.encode(data) : data;
    this.snapshotRef = undefined;
    this.bizStateVersionValue = bizStateVersion;
    return this;
  }

  snapshotArtifactRef(ref: string, bizStateVersion = "v1"): this {
    this.snapshotBytes = undefined;
    this.snapshotRef = ref;
    this.bizStateVersionValue = bizStateVersion;
    return this;
  }

  addIntent(intent: EffectIntentJSON): this {
    this.intentsList.push(intent);
    return this;
  }

  continueRun(): this {
    this.controlValue = { kind: "EXECUTION_CONTROL_KIND_CONTINUE" };
    return this;
  }

  waitEffects(effectIds?: string[]): this {
    this.controlValue = { kind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS", effectIds };
    return this;
  }

  waitTimer(resumeAt: Date | string): this {
    const iso = resumeAt instanceof Date ? resumeAt.toISOString() : resumeAt;
    this.controlValue = { kind: "EXECUTION_CONTROL_KIND_WAIT_TIMER", resumeAt: iso };
    return this;
  }

  done(): this {
    this.controlValue = { kind: "EXECUTION_CONTROL_KIND_DONE" };
    return this;
  }

  fail(failureCode: string): this {
    this.controlValue = { kind: "EXECUTION_CONTROL_KIND_FAIL", failureCode };
    return this;
  }

  async build(): Promise<ProposalJSON> {
    if (!this.controlValue) {
      throw new Error("ProposalBuilder requires control (call done, continueRun, waitEffects, waitTimer, or fail)");
    }
    const id =
      this.proposalIdValue ??
      "ts_" +
        (await sha256Hex(textEncoder.encode(`${this.ctx.execId}:${this.ctx.execEpochBigInt}:${this.ctx.stateRevBigInt}`))).slice(0, 24);
    const out: ProposalJSON = {
      proposalId: id,
      execId: this.ctx.execId,
      execEpoch: this.ctx.execEpochBigInt.toString(),
      expectedStateRev: this.ctx.stateRevBigInt.toString(),
      consumedSeq: this.ctx.factsThroughBigInt.toString(),
      barrier: this.barrierValue,
      control: this.controlValue,
    };
    if (this.snapshotBytes && this.snapshotBytes.length > 0) {
      out.newExactSnapshot = bytesToBase64(this.snapshotBytes);
    }
    if (this.snapshotRef) {
      out.newExactSnapshotArtifactRef = this.snapshotRef;
    }
    if (this.bizStateVersionValue) {
      out.bizStateVersion = this.bizStateVersionValue;
    }
    if (this.intentsList.length > 0) {
      out.intents = [...this.intentsList];
    }
    return out;
  }
}

export interface DraftStream {
  /** Emits an incremental draft delta frame when the kernel accepts application/x-ndjson. */
  sendDelta(text: string, reasoning?: string): void;
}

export type DecideHandler = (ctx: DecideContext, draft: DraftStream) => Promise<ProposalJSON | ProposalBuilder>;

export type MandatoryValidator = (kind: string, version: number, valueB64: string) => boolean | void | Promise<boolean | void>;

export interface DeciderAppOptions {
  decide: DecideHandler;
  guaranteeTier?: string;
  /** Supported semantics when supportedSemantics is omitted; otherwise required semantics subset. */
  requiredSemantics?: readonly string[];
  /** Explicit supported semantics set (defaults to requiredSemantics ?? STANDARD_SEMANTICS). */
  supportedSemantics?: readonly string[];
  supportedMandatoryKinds?: readonly string[];
  optionalMandatoryKinds?: readonly string[];
  validateMandatory?: MandatoryValidator;
}

function acceptsNDJSON(acceptHeader: string | null): boolean {
  if (!acceptHeader) return false;
  for (const rawPart of acceptHeader.split(",")) {
    const segments = rawPart
      .split(";")
      .map((s) => s.trim())
      .filter(Boolean);
    if (segments.length === 0) continue;
    if (segments[0]!.toLowerCase() !== CONTENT_TYPE_NDJSON) continue;
    let q = 1;
    let valid = true;
    for (let i = 1; i < segments.length; i++) {
      const seg = segments[i]!;
      const eq = seg.indexOf("=");
      if (eq <= 0) {
        valid = false;
        break;
      }
      const key = seg.slice(0, eq).trim().toLowerCase();
      const val = seg.slice(eq + 1).trim();
      if (key === "q") {
        if (!/^(?:0(?:\.\d{0,3})?|1(?:\.0{0,3})?)$/.test(val)) {
          valid = false;
          break;
        }
        q = Number(val);
      }
    }
    if (valid && q > 0) return true;
  }
  return false;
}

function isKnownCommitBarrier(b: CommitBarrier): boolean {
  return b === CommitBarrier.STATE_ONLY || b === CommitBarrier.NO_UNCONSUMED_FACTS || b === CommitBarrier.NO_UNCONSUMED_CONTROL_FACTS;
}

function isKnownControlKind(k: ExecutionControlKind): boolean {
  return (
    k === ExecutionControlKind.CONTINUE ||
    k === ExecutionControlKind.WAIT_EFFECTS ||
    k === ExecutionControlKind.WAIT_TIMER ||
    k === ExecutionControlKind.DONE ||
    k === ExecutionControlKind.FAIL
  );
}

function isKnownEffectKind(k: EffectKind): boolean {
  return (
    k === EffectKind.CAPABILITY ||
    k === EffectKind.OUTPUT ||
    k === EffectKind.INTERACTION ||
    k === EffectKind.SCHEDULE ||
    k === EffectKind.CHILD_EXECUTION ||
    k === EffectKind.CANCEL
  );
}

/**
 * Pure-L0 Yanshi v1 Decider server implementing POST /negotiate and POST /decide
 * via standard Fetch Request/Response.
 */
export class DeciderApp {
  private readonly decideFn: DecideHandler;
  private readonly guaranteeTier: string;
  private readonly supportedSemantics: readonly string[];
  private readonly requiredSemantics: readonly string[];
  private readonly supportedMandatoryKinds: readonly string[];
  private readonly optionalMandatoryKinds: readonly string[];
  private readonly validateMandatory?: MandatoryValidator;

  constructor(opts: DeciderAppOptions) {
    this.decideFn = opts.decide;
    this.guaranteeTier = opts.guaranteeTier ?? TIER_L0_MEDIATED;
    if (opts.supportedSemantics !== undefined) {
      this.supportedSemantics = [...opts.supportedSemantics];
      this.requiredSemantics = [...(opts.requiredSemantics ?? [])];
    } else {
      this.supportedSemantics = [...(opts.requiredSemantics ?? STANDARD_SEMANTICS)];
      this.requiredSemantics = [];
    }
    this.supportedMandatoryKinds = [...(opts.supportedMandatoryKinds ?? [])];
    this.optionalMandatoryKinds = [...(opts.optionalMandatoryKinds ?? [])];
    this.validateMandatory = opts.validateMandatory;
  }

  private hasDeclaredMandatory(): boolean {
    return this.supportedMandatoryKinds.length > 0 || this.optionalMandatoryKinds.length > 0;
  }

  private acceptedMandatory(): string[] | null {
    const out: string[] = [];
    const seen = new Set<string>();
    for (const list of [this.supportedMandatoryKinds, this.optionalMandatoryKinds]) {
      for (const k of list) {
        if (!k || seen.has(k)) return null;
        seen.add(k);
        out.push(k);
      }
    }
    return out;
  }

  private async allowsConstraints(constraints: readonly MandatoryConstraint[]): Promise<boolean> {
    if (constraints.length === 0) return true;
    if (!this.validateMandatory) return false;
    const allowed = this.acceptedMandatory();
    if (!allowed) return false;
    const allowedSet = new Set(allowed);
    for (const c of constraints) {
      if (!c.kind || !allowedSet.has(c.kind) || !Number.isInteger(c.version) || c.version <= 0 || c.version > 0xffffffff) {
        return false;
      }
      try {
        const res = await this.validateMandatory(c.kind, c.version, bytesToBase64(c.value));
        if (res !== undefined && res !== true) {
          return false;
        }
      } catch {
        return false;
      }
    }
    return true;
  }

  private async validateProposal(ctx: DecideContext, proposal: unknown): Promise<Proposal | null> {
    let parsed: Proposal;
    try {
      assertStrictProtoJSONObject(ProposalSchema, proposal);
      parsed = fromJson(ProposalSchema, proposal as JsonValue, { ignoreUnknownFields: false });
    } catch {
      return null;
    }

    if (
      !parsed.proposalId ||
      parsed.execId !== ctx.execId ||
      parsed.execEpoch !== ctx.execEpochBigInt ||
      parsed.expectedStateRev !== ctx.stateRevBigInt ||
      parsed.consumedSeq < ctx.consumedSeqBigInt ||
      parsed.consumedSeq > ctx.factsThroughBigInt ||
      !isKnownCommitBarrier(parsed.barrier) ||
      !parsed.control ||
      !isKnownControlKind(parsed.control.kind) ||
      (parsed.newExactSnapshot.length > 0 && parsed.newExactSnapshotArtifactRef !== "") ||
      parsed.newExactSnapshot.length > MAX_EXACT_SNAPSHOT_BYTES
    ) {
      return null;
    }

    if (!(await this.allowsConstraints(parsed.mandatory))) {
      return null;
    }

    for (const intent of parsed.intents) {
      if (!intent.intentId || !isKnownEffectKind(intent.kind)) {
        return null;
      }
      if (intent.kind === EffectKind.CAPABILITY && (!intent.capabilityId || !intent.capabilityVersion)) {
        return null;
      }
      if (intent.kind === EffectKind.CANCEL && !intent.targetEffectId) {
        return null;
      }
      if (!(await this.allowsConstraints(intent.mandatory))) {
        return null;
      }
    }
    return parsed;
  }

  /** Standard Fetch entrypoint compatible with Node, Deno, Bun, and Workers. */
  fetch = async (request: Request): Promise<Response> => {
    const url = new URL(request.url, "http://localhost");
    if (request.method !== "POST") {
      return new Response("method not allowed", { status: 405, headers: { Allow: "POST" } });
    }
    const pathname = url.pathname.length > 1 && url.pathname.endsWith("/") ? url.pathname.slice(0, -1) : url.pathname;
    if (pathname === "/negotiate" || pathname.endsWith("/negotiate")) {
      return this.handleNegotiate(request);
    }
    if (pathname === "/decide" || pathname.endsWith("/decide")) {
      return this.handleDecide(request);
    }
    return new Response("not found", { status: 404 });
  };

  private async handleNegotiate(request: Request): Promise<Response> {
    if (this.hasDeclaredMandatory() && !this.validateMandatory) {
      return new Response("mandatory validator required", { status: 503 });
    }
    const raw = await readBoundedText(request, MAX_NEGOTIATE_BYTES);
    if (raw === null) return new Response("request body too large", { status: 413 });
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return new Response("invalid negotiate JSON", { status: 400 });
    }

    let req: ReturnType<typeof fromJson<typeof NegotiateRequestSchema>>;
    try {
      assertStrictProtoJSONObject(NegotiateRequestSchema, parsed);
      req = fromJson(NegotiateRequestSchema, parsed as JsonValue, { ignoreUnknownFields: false });
    } catch {
      return new Response("invalid negotiate request", { status: 400 });
    }

    const reqTier = req.guaranteeTier;
    const reqSemantics = req.requiredSemantics;
    const reqMandatory = req.supportedMandatoryKinds;
    const allMandatory = this.acceptedMandatory();

    let rejectionCode = "";
    if (req.protocolMajor !== PROTOCOL_MAJOR) {
      rejectionCode = "unsupported_protocol";
    } else if (!knownTier(this.guaranteeTier) || (reqTier !== "" && reqTier !== this.guaranteeTier)) {
      rejectionCode = "unsupported_guarantee_tier";
    } else if (!supportsAll(this.supportedSemantics, reqSemantics) || !supportsAll(this.supportedSemantics, this.requiredSemantics)) {
      rejectionCode = "unsupported_required_semantics";
    } else if (!allMandatory || !supportsAll(reqMandatory, this.supportedMandatoryKinds) || !supportsAll(allMandatory, reqMandatory)) {
      rejectionCode = "unsupported_mandatory_kinds";
    }

    if (rejectionCode) {
      const resp: Record<string, unknown> = {
        protocolMajor: PROTOCOL_MAJOR,
        protocolMinor: PROTOCOL_MINOR,
        guaranteeTier: this.guaranteeTier,
        rejectionCode,
      };
      return new Response(JSON.stringify(resp), {
        status: 422,
        headers: { "Content-Type": CONTENT_TYPE_JSON },
      });
    }

    const peerMandatorySet = new Set(reqMandatory);
    const negotiatedMandatory = allMandatory!.filter((k) => peerMandatorySet.has(k));
    const negotiatedSemantics = [...reqSemantics];
    for (const s of this.requiredSemantics) {
      if (!negotiatedSemantics.includes(s)) negotiatedSemantics.push(s);
    }

    const resp: Record<string, unknown> = {
      protocolMajor: PROTOCOL_MAJOR,
      protocolMinor: Math.min(req.protocolMinor, PROTOCOL_MINOR),
      guaranteeTier: this.guaranteeTier,
    };
    if (negotiatedMandatory.length > 0) {
      resp.supportedMandatoryKinds = negotiatedMandatory;
    }
    if (negotiatedSemantics.length > 0) {
      resp.requiredSemantics = negotiatedSemantics;
    }
    return new Response(JSON.stringify(resp), {
      status: 200,
      headers: { "Content-Type": CONTENT_TYPE_JSON },
    });
  }

  private async handleDecide(request: Request): Promise<Response> {
    if (this.hasDeclaredMandatory() && !this.validateMandatory) {
      return new Response("mandatory validator required", { status: 503 });
    }
    const raw = await readBoundedText(request, MAX_DECIDE_BODY_BYTES);
    if (raw === null) return new Response("request body too large", { status: 413 });
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return new Response("invalid decide JSON", { status: 400 });
    }

    let ctx: DecideContext;
    try {
      ctx = DecideContext.fromPayload(parsed, request.headers.get("traceparent") ?? "");
    } catch (err) {
      return new Response(err instanceof Error ? err.message : "invalid decide request", { status: 400 });
    }

    // Fail-closed validation of mandatory constraints on incoming facts (typed ProtoJSON).
    for (const fact of ctx.proto.newFacts) {
      const mandatory = fact.envelope?.mandatory ?? [];
      if (!(await this.allowsConstraints(mandatory))) {
        return new Response("unsupported or invalid mandatory constraint", { status: 422 });
      }
    }

    const wantStream = acceptsNDJSON(request.headers.get("accept"));
    let streamBytes = 0;
    let sealed = false;
    let streamFailed = false;
    let streamStarted = false;
    let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;
    let resolveResponse!: (resp: Response) => void;
    const responsePromise = new Promise<Response>((resolve) => {
      resolveResponse = resolve;
    });
    let responseSettled = false;
    const settleResponse = (resp: Response) => {
      if (!responseSettled) {
        responseSettled = true;
        resolveResponse(resp);
      }
    };

    const ensureStream = () => {
      if (streamStarted) return;
      streamStarted = true;
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          streamController = controller;
        },
        cancel() {
          streamFailed = true;
        },
      });
      settleResponse(
        new Response(stream, {
          status: 200,
          headers: { "Content-Type": CONTENT_TYPE_NDJSON },
        }),
      );
    };

    const enqueueStream = (chunk: Uint8Array) => {
      if (!streamController) {
        throw new Error("draft stream is closed");
      }
      streamController.enqueue(chunk);
    };

    const closeStream = () => {
      if (!streamStarted || !streamController) return;
      try {
        streamController.close();
      } catch {
        // stream already closed or cancelled
      }
      streamController = null;
    };

    const draft: DraftStream = {
      sendDelta(text: string, reasoning = "") {
        if (sealed || streamFailed) {
          throw new Error("draft stream is closed");
        }
        if (!wantStream || (!text && !reasoning)) return;
        const frame: DraftDeltaJSON = {};
        if (text) frame.text = text;
        if (reasoning) frame.reasoning = reasoning;
        const encoded = textEncoder.encode(JSON.stringify({ delta: frame }) + "\n");
        if (streamBytes + encoded.byteLength > MAX_DECIDE_BODY_BYTES) {
          streamFailed = true;
          throw new RangeError("draft stream exceeds 8 MiB limit");
        }
        ensureStream();
        streamBytes += encoded.byteLength;
        try {
          enqueueStream(encoded);
        } catch {
          streamFailed = true;
          throw new Error("draft stream is closed");
        }
      },
    };

    void (async () => {
      let result: ProposalJSON | ProposalBuilder;
      try {
        result = await this.decideFn(ctx, draft);
      } catch {
        sealed = true;
        closeStream();
        settleResponse(new Response("decision failed", { status: 500 }));
        return;
      } finally {
        sealed = true;
      }

      let proposal: unknown;
      let proposalJSON: string;
      let proposalWire: unknown;
      try {
        proposal = result instanceof ProposalBuilder ? await result.build() : result;
        proposalJSON = JSON.stringify(proposal);
        if (typeof proposalJSON !== "string") {
          closeStream();
          settleResponse(new Response("invalid proposal", { status: 500 }));
          return;
        }
        proposalWire = JSON.parse(proposalJSON);
      } catch {
        closeStream();
        settleResponse(new Response("invalid proposal", { status: 500 }));
        return;
      }

      const validated = await this.validateProposal(ctx, proposalWire);
      if (!validated) {
        closeStream();
        settleResponse(new Response("invalid proposal", { status: 500 }));
        return;
      }

      if (streamStarted) {
        const terminalBytes = textEncoder.encode(`{"proposal":${proposalJSON}}\n`);
        if (!streamFailed && streamBytes + terminalBytes.byteLength <= MAX_DECIDE_BODY_BYTES) {
          try {
            enqueueStream(terminalBytes);
          } catch {
            // client cancelled stream
          }
        }
        closeStream();
        return;
      }

      if (textEncoder.encode(proposalJSON).byteLength > MAX_DECIDE_BODY_BYTES) {
        settleResponse(new Response("invalid proposal", { status: 500 }));
        return;
      }
      settleResponse(
        new Response(proposalJSON, {
          status: 200,
          headers: { "Content-Type": CONTENT_TYPE_JSON },
        }),
      );
    })();

    return responsePromise;
  }
}

async function readBoundedText(request: Request, maxBytes: number): Promise<string | null> {
  const cl = request.headers.get("content-length");
  if (cl !== null) {
    const n = Number(cl);
    if (Number.isFinite(n) && n > maxBytes) return null;
  }
  if (!request.body) {
    return "";
  }
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        return null;
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    merged.set(c, offset);
    offset += c.byteLength;
  }
  return textDecoder.decode(merged);
}
