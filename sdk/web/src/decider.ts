// Pure-L0 TypeScript DeciderApp implementing Yanshi v1 POST /negotiate and POST /decide
// (both unary application/json and streaming application/x-ndjson) using standard Fetch Request/Response.

import { OutcomeKnowledge } from "./gen/yanshi/v1/event_pb.js";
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

function base64ToBytes(raw: string): Uint8Array {
  if (!raw) return new Uint8Array(0);
  const bin = globalThis.atob(raw);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function toNonNegInt(value: unknown): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value === "string" && /^\d+$/.test(value)) {
    const n = Number(value);
    if (Number.isSafeInteger(n) && n >= 0) return n;
  }
  return -1;
}

function supportsAll(have: readonly string[], needed: readonly string[]): boolean {
  const available = new Set(have);
  const requested = new Set(needed);
  if (available.has("") || available.size !== have.length || requested.size !== needed.length) return false;
  for (const item of requested) {
    if (!available.has(item)) return false;
  }
  return true;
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
  return {
    intentId,
    kind: "EFFECT_KIND_CAPABILITY",
    capabilityId,
    capabilityVersion,
    recipient,
    resource,
    paramsJson: bytesToBase64(textEncoder.encode(canonical)),
    safetyProjection: {
      recipient: projection?.recipient ?? recipient,
      payloadSha256: projection?.payloadSha256 ?? sha256,
      texts: projection?.texts,
      artifactRefs: projection?.artifactRefs,
      externalUrls: projection?.externalUrls,
    },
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
  readonly sessionId: string;
  readonly execId: string;
  readonly bizVersion: string;
  readonly execEpoch: number;
  readonly stateRev: number;
  readonly factsThrough: number;
  readonly consumedSeq: number;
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
    sessionId: string;
    execId: string;
    bizVersion: string;
    execEpoch: number;
    stateRev: number;
    factsThrough: number;
    consumedSeq: number;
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
    this.sessionId = init.sessionId;
    this.execId = init.execId;
    this.bizVersion = init.bizVersion;
    this.execEpoch = init.execEpoch;
    this.stateRev = init.stateRev;
    this.factsThrough = init.factsThrough;
    this.consumedSeq = init.consumedSeq;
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
    if (!data || typeof data !== "object" || Array.isArray(data)) {
      throw new Error("invalid decide request object");
    }
    const req = data as Record<string, unknown>;
    const sessionId = typeof req.sessionId === "string" ? req.sessionId : "";
    const execId = typeof req.execId === "string" ? req.execId : "";
    const bizVersion = typeof req.bizVersion === "string" ? req.bizVersion : "";
    const execEpoch = toNonNegInt(req.execEpoch ?? 0);
    const stateRev = toNonNegInt(req.stateRev ?? 0);
    const factsThrough = toNonNegInt(req.factsThrough ?? 0);
    const consumedSeq = toNonNegInt(req.consumedSeq ?? 0);
    const snapB64 = typeof req.exactSnapshot === "string" ? req.exactSnapshot : "";
    const exactSnapshot = base64ToBytes(snapB64);
    const exactSnapshotArtifactRef = typeof req.exactSnapshotArtifactRef === "string" ? req.exactSnapshotArtifactRef : "";

    if (
      !sessionId ||
      !execId ||
      !bizVersion ||
      execEpoch <= 0 ||
      stateRev < 0 ||
      factsThrough < 0 ||
      consumedSeq < 0 ||
      consumedSeq > factsThrough ||
      (exactSnapshot.length > 0 && exactSnapshotArtifactRef !== "") ||
      exactSnapshot.length > MAX_EXACT_SNAPSHOT_BYTES
    ) {
      throw new Error("invalid decide envelope");
    }

    const newFacts = Array.isArray(req.newFacts) ? (req.newFacts as Record<string, unknown>[]) : [];
    const supersededFacts = Array.isArray(req.supersededFacts) ? (req.supersededFacts as Record<string, unknown>[]) : [];

    // Verify contiguous fact + superseded window from consumedSeq + 1 through factsThrough.
    let seq = consumedSeq;
    let fi = 0;
    let si = 0;
    while (fi < newFacts.length || si < supersededFacts.length) {
      if (seq >= factsThrough) throw new Error("decide facts exceed upper bound");
      const span = si < supersededFacts.length ? supersededFacts[si] : undefined;
      const fact = fi < newFacts.length ? newFacts[fi] : undefined;
      const spanFrom = span ? toNonNegInt(span.fromSeq ?? 0) : -1;
      if (span && spanFrom === seq + 1) {
        const spanEnd = toNonNegInt(span.throughSeq ?? 0);
        if (!(seq < spanEnd && spanEnd <= factsThrough)) throw new Error("invalid superseded fact range");
        seq = spanEnd;
        si++;
      } else if (fact && toNonNegInt(fact.seq ?? 0) === seq + 1 && fact.sessionId === sessionId) {
        seq++;
        fi++;
      } else {
        throw new Error("invalid decide fact sequence");
      }
    }
    if (seq !== factsThrough) throw new Error("incomplete decide fact sequence");

    return new DecideContext({
      raw: req,
      sessionId,
      execId,
      bizVersion,
      execEpoch,
      stateRev,
      factsThrough,
      consumedSeq,
      stepToken: typeof req.stepToken === "string" ? req.stepToken : "",
      exactSnapshot,
      exactSnapshotArtifactRef,
      bizStateVersion: typeof req.bizStateVersion === "string" ? req.bizStateVersion : "",
      newFacts,
      effectResults: Array.isArray(req.effectResults) ? (req.effectResults as Record<string, unknown>[]) : [],
      capabilities: Array.isArray(req.capabilities) ? (req.capabilities as Record<string, unknown>[]) : [],
      activeDataLabels: Array.isArray(req.activeDataLabels) ? (req.activeDataLabels as string[]) : [],
      supersededFacts,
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
      "ts_" + (await sha256Hex(textEncoder.encode(`${this.ctx.execId}:${this.ctx.execEpoch}:${this.ctx.stateRev}`))).slice(0, 24);
    const out: ProposalJSON = {
      proposalId: id,
      execId: this.ctx.execId,
      execEpoch: String(this.ctx.execEpoch),
      expectedStateRev: String(this.ctx.stateRev),
      consumedSeq: String(this.ctx.factsThrough),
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

export interface DeciderAppOptions {
  decide: DecideHandler;
  guaranteeTier?: string;
  requiredSemantics?: readonly string[];
  supportedMandatoryKinds?: readonly string[];
  validateMandatory?: (kind: string, version: number, valueB64: string) => void;
}

function acceptsNDJSON(acceptHeader: string | null): boolean {
  if (!acceptHeader) return false;
  return acceptHeader
    .split(",")
    .map((part) => part.split(";")[0]?.trim().toLowerCase())
    .includes(CONTENT_TYPE_NDJSON);
}

/**
 * Pure-L0 Yanshi v1 Decider server implementing POST /negotiate and POST /decide
 * via standard Fetch Request/Response.
 */
export class DeciderApp {
  private readonly decideFn: DecideHandler;
  private readonly guaranteeTier: string;
  private readonly requiredSemantics: readonly string[];
  private readonly supportedMandatoryKinds: readonly string[];
  private readonly validateMandatory?: (kind: string, version: number, valueB64: string) => void;

  constructor(opts: DeciderAppOptions) {
    this.decideFn = opts.decide;
    this.guaranteeTier = opts.guaranteeTier ?? TIER_L0_MEDIATED;
    this.requiredSemantics = opts.requiredSemantics ?? STANDARD_SEMANTICS;
    this.supportedMandatoryKinds = opts.supportedMandatoryKinds ?? [];
    this.validateMandatory = opts.validateMandatory;
  }

  /** Standard Fetch entrypoint compatible with Node, Deno, Bun, and Workers. */
  fetch = async (request: Request): Promise<Response> => {
    const url = new URL(request.url, "http://localhost");
    if (request.method !== "POST") {
      return new Response("method not allowed", { status: 405, headers: { Allow: "POST" } });
    }
    if (url.pathname.endsWith("/negotiate")) {
      return this.handleNegotiate(request);
    }
    if (url.pathname.endsWith("/decide")) {
      return this.handleDecide(request);
    }
    return new Response("not found", { status: 404 });
  };

  private async handleNegotiate(request: Request): Promise<Response> {
    const raw = await readBoundedText(request, MAX_NEGOTIATE_BYTES);
    if (raw === null) return new Response("request body too large", { status: 413 });
    let body: Record<string, unknown>;
    try {
      body = JSON.parse(raw) as Record<string, unknown>;
    } catch {
      return new Response("invalid negotiate JSON", { status: 400 });
    }
    const major = toNonNegInt(body.protocolMajor ?? 0);
    const reqTier = typeof body.guaranteeTier === "string" ? body.guaranteeTier : "";
    const reqSemantics = Array.isArray(body.requiredSemantics) ? (body.requiredSemantics as string[]) : [];
    const reqMandatory = Array.isArray(body.supportedMandatoryKinds) ? (body.supportedMandatoryKinds as string[]) : [];

    let rejectionCode = "";
    if (major !== PROTOCOL_MAJOR) {
      rejectionCode = "unsupported_protocol_major";
    } else if (reqTier && reqTier !== this.guaranteeTier) {
      rejectionCode = "unsupported_guarantee_tier";
    } else if (!supportsAll(this.requiredSemantics, reqSemantics)) {
      rejectionCode = "unsupported_semantics";
    } else if (!supportsAll(this.supportedMandatoryKinds, reqMandatory)) {
      rejectionCode = "unsupported_mandatory_kind";
    }

    const resp: Record<string, unknown> = {
      protocolMajor: PROTOCOL_MAJOR,
      protocolMinor: PROTOCOL_MINOR,
      supportedMandatoryKinds: [...this.supportedMandatoryKinds],
      guaranteeTier: this.guaranteeTier,
      requiredSemantics: [...this.requiredSemantics],
    };
    if (rejectionCode) {
      resp.rejectionCode = rejectionCode;
      return new Response(JSON.stringify(resp), {
        status: 422,
        headers: { "Content-Type": CONTENT_TYPE_JSON },
      });
    }
    return new Response(JSON.stringify(resp), {
      status: 200,
      headers: { "Content-Type": CONTENT_TYPE_JSON },
    });
  }

  private async handleDecide(request: Request): Promise<Response> {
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

    // Fail-closed validation of mandatory constraints on incoming facts.
    for (const fact of ctx.newFacts) {
      const env = fact?.envelope as Record<string, unknown> | undefined;
      const mandatory = Array.isArray(env?.mandatory) ? (env.mandatory as Record<string, unknown>[]) : [];
      for (const c of mandatory) {
        const kind = typeof c?.kind === "string" ? c.kind : "";
        if (!kind || !this.supportedMandatoryKinds.includes(kind)) {
          return new Response(`unsupported mandatory constraint: ${kind}`, { status: 422 });
        }
        if (this.validateMandatory) {
          try {
            this.validateMandatory(kind, toNonNegInt(c.version ?? 0), typeof c.value === "string" ? c.value : "");
          } catch {
            return new Response(`invalid mandatory constraint: ${kind}`, { status: 422 });
          }
        }
      }
    }

    const wantStream = acceptsNDJSON(request.headers.get("accept"));
    const deltas: DraftDeltaJSON[] = [];
    const draft: DraftStream = {
      sendDelta(text: string, reasoning = "") {
        if (!wantStream || (!text && !reasoning)) return;
        const frame: DraftDeltaJSON = {};
        if (text) frame.text = text;
        if (reasoning) frame.reasoning = reasoning;
        deltas.push(frame);
      },
    };

    let result: ProposalJSON | ProposalBuilder;
    try {
      result = await this.decideFn(ctx, draft);
    } catch {
      return new Response("decision failed", { status: 500 });
    }
    const proposal = result instanceof ProposalBuilder ? await result.build() : result;

    if (wantStream && deltas.length > 0) {
      const lines = deltas.map((d) => JSON.stringify({ delta: d }));
      lines.push(JSON.stringify({ proposal }));
      return new Response(lines.join("\n") + "\n", {
        status: 200,
        headers: { "Content-Type": CONTENT_TYPE_NDJSON },
      });
    }
    return new Response(JSON.stringify(proposal), {
      status: 200,
      headers: { "Content-Type": CONTENT_TYPE_JSON },
    });
  }
}

async function readBoundedText(request: Request, maxBytes: number): Promise<string | null> {
  const cl = request.headers.get("content-length");
  if (cl !== null) {
    const n = Number(cl);
    if (Number.isFinite(n) && n > maxBytes) return null;
  }
  const buf = new Uint8Array(await request.arrayBuffer());
  if (buf.byteLength > maxBytes) return null;
  return new TextDecoder().decode(buf);
}
