// Durable L2 Workflow orchestrator for Yanshi v1 (symmetric with Go sdk/go/orchestrator and Python yanshi.workflow).
//
// Translates deterministic multi-step TypeScript workflows into kernel-committed v1 Proposals with:
// - Automatic exact_snapshot checkpointing (inline <= 64 KiB, automatic SnapshotClient spillover > 64 KiB)
// - Strict fail-closed checkpoint JSON validation (duplicate keys, unknown fields, version & receipt checks)
// - Automatic intentId -> kernel effectId binding from ProposalAccepted receipts across crash recovery
// - First-class EffectOutcome helpers surfacing UNKNOWN and FAILED_CONFIRMED explicitly

import {
  DeciderApp,
  MAX_EXACT_SNAPSHOT_BYTES,
  jcsSha256,
  type DecideContext,
  type DeciderAppOptions,
  type DraftStream,
  type EffectIntentJSON,
  type EffectOutcome,
  type ProposalJSON,
  type SafetyProjectionJSON,
  type WaitOrDoneJSON,
} from "./decider.js";
import { type SnapshotClient } from "./snapshots.js";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

const CHECKPOINT_FIELDS = new Set(["cursor", "completed", "values", "effects", "pending", "proposal_id"]);

export interface EffectTarget {
  recipient: string;
  resource: string;
  texts?: string[];
  artifactRefs?: string[];
  externalUrls?: string[];
}

export type SnapshotUploader = (sessionId: string, proposalId: string, data: Uint8Array) => Promise<string> | string;
export type SnapshotReader = (sessionId: string, artifactRef: string) => Promise<Uint8Array> | Uint8Array;

export interface WorkflowRunnerOptions {
  snapshots?: SnapshotClient;
  uploader?: SnapshotUploader;
  reader?: SnapshotReader;
}

export type WorkflowAppOptions = WorkflowRunnerOptions & Omit<DeciderAppOptions, "decide">;
export type WorkflowStepFn = (ctx: StepContext) => Promise<void> | void;
export type BranchChooser = (ctx: StepContext) => Promise<string> | string;

interface StepDef {
  key: string;
  run: WorkflowStepFn;
}

interface Checkpoint {
  cursor: number;
  completed: Record<string, boolean>;
  values: Record<string, unknown>;
  effects: Record<string, string>;
  pending: string[];
  proposal_id: string;
}

function bytesToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return globalThis.btoa(bin);
}

function base64ToBytes(b64: string): Uint8Array {
  const bin = globalThis.atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const copy = new Uint8Array(new ArrayBuffer(bytes.byteLength));
  copy.set(bytes);
  const digest = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", copy));
  return Array.from(digest, (b) => b.toString(16).padStart(2, "0")).join("");
}

async function stableId(prefix: string, ctx: DecideContext, ...keys: string[]): Promise<string> {
  const parts = [prefix, ctx.execId, ctx.stateRevBigInt.toString(), ...keys];
  let total = 0;
  const encodedParts = parts.map((p) => {
    const body = textEncoder.encode(p);
    const lenPrefix = textEncoder.encode(`${body.byteLength}:`);
    total += lenPrefix.byteLength + body.byteLength;
    return { lenPrefix, body };
  });
  const buf = new Uint8Array(total);
  let offset = 0;
  for (const { lenPrefix, body } of encodedParts) {
    buf.set(lenPrefix, offset);
    offset += lenPrefix.byteLength;
    buf.set(body, offset);
    offset += body.byteLength;
  }
  return `${prefix}_${await sha256Hex(buf)}`;
}

// Strict JSON scanner rejecting duplicate keys in any nested object and trailing tokens.
function assertNoDuplicateJSONKeys(src: string): void {
  let i = 0;
  const n = src.length;
  const skipWS = (): void => {
    while (i < n && (src[i] === " " || src[i] === "\t" || src[i] === "\n" || src[i] === "\r")) i++;
  };
  const parseString = (): string => {
    if (src[i] !== '"') throw new Error("expected string");
    const start = i;
    i++;
    while (i < n) {
      const ch = src[i]!;
      if (ch === "\\") {
        i += 2;
        continue;
      }
      if (ch === '"') {
        i++;
        return JSON.parse(src.slice(start, i)) as string;
      }
      i++;
    }
    throw new Error("unterminated string");
  };
  const parseValue = (depth: number): void => {
    if (depth > 128) throw new Error("json depth limit exceeded");
    skipWS();
    if (i >= n) throw new Error("unexpected end of json");
    const ch = src[i]!;
    if (ch === "{") {
      i++;
      skipWS();
      const seen = new Set<string>();
      if (src[i] === "}") {
        i++;
        return;
      }
      while (true) {
        skipWS();
        const key = parseString();
        if (seen.has(key)) throw new Error(`duplicate json object key "${key}"`);
        seen.add(key);
        skipWS();
        if (src[i] !== ":") throw new Error("expected colon");
        i++;
        parseValue(depth + 1);
        skipWS();
        if (src[i] === ",") {
          i++;
          continue;
        }
        if (src[i] === "}") {
          i++;
          return;
        }
        throw new Error("unterminated json object");
      }
    } else if (ch === "[") {
      i++;
      skipWS();
      if (src[i] === "]") {
        i++;
        return;
      }
      while (true) {
        parseValue(depth + 1);
        skipWS();
        if (src[i] === ",") {
          i++;
          continue;
        }
        if (src[i] === "]") {
          i++;
          return;
        }
        throw new Error("unterminated json array");
      }
    } else if (ch === '"') {
      parseString();
    } else {
      const start = i;
      while (i < n && !",]} \t\n\r".includes(src[i]!)) i++;
      if (i === start) throw new Error("invalid json token");
    }
  };
  parseValue(0);
  skipWS();
  if (i !== n) throw new Error("unexpected trailing json token");
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

function encodeStrictValue(value: unknown): string {
  const json = JSON.stringify(value);
  if (json === undefined) throw new Error("invalid workflow value");
  return json;
}

function encodeCheckpoint(cp: Checkpoint): Uint8Array {
  const doc: Record<string, unknown> = {
    cursor: cp.cursor,
    completed: cp.completed,
    values: cp.values,
  };
  if (Object.keys(cp.effects).length > 0) doc.effects = cp.effects;
  if (cp.pending.length > 0) doc.pending = cp.pending;
  if (cp.proposal_id) doc.proposal_id = cp.proposal_id;
  return textEncoder.encode(JSON.stringify(doc));
}

function decodeStrictCheckpoint(raw: Uint8Array): Checkpoint {
  const text = textDecoder.decode(raw);
  assertNoDuplicateJSONKeys(text);
  const parsed: unknown = JSON.parse(text);
  if (!isPlainObject(parsed)) throw new Error("invalid checkpoint object");
  for (const key of Object.keys(parsed)) {
    if (!CHECKPOINT_FIELDS.has(key)) throw new Error(`unknown checkpoint field "${key}"`);
  }

  const rawCursor = parsed.cursor;
  if (typeof rawCursor !== "number" || !Number.isInteger(rawCursor)) {
    throw new Error("invalid workflow cursor");
  }
  const rawCompleted = parsed.completed;
  if (!isPlainObject(rawCompleted) || Object.keys(rawCompleted).length === 0) {
    throw new Error("invalid workflow snapshot");
  }
  const completed: Record<string, boolean> = {};
  for (const [k, v] of Object.entries(rawCompleted)) {
    if (typeof v !== "boolean") throw new Error("invalid completed workflow step");
    completed[k] = v;
  }

  const rawValues = parsed.values;
  if (!isPlainObject(rawValues)) throw new Error("invalid workflow snapshot");

  const effects: Record<string, string> = {};
  if (parsed.effects !== undefined && parsed.effects !== null) {
    if (!isPlainObject(parsed.effects)) throw new Error("invalid workflow effect mapping");
    for (const [k, v] of Object.entries(parsed.effects)) {
      if (typeof v !== "string") throw new Error("invalid workflow effect mapping");
      effects[k] = v;
    }
  }

  const pending: string[] = [];
  if (parsed.pending !== undefined && parsed.pending !== null) {
    if (!Array.isArray(parsed.pending) || !parsed.pending.every((x) => typeof x === "string")) {
      throw new Error("invalid workflow pending intents");
    }
    pending.push(...(parsed.pending as string[]));
  }

  const proposalId = parsed.proposal_id;
  if (typeof proposalId !== "string" || !proposalId) {
    throw new Error("invalid workflow snapshot");
  }

  return {
    cursor: rawCursor,
    completed,
    values: { ...rawValues },
    effects,
    pending,
    proposal_id: proposalId,
  };
}

function bindCheckpointEffects(cp: Checkpoint, ctx: DecideContext): void {
  let receipt: Record<string, unknown> | undefined;
  for (const fact of ctx.newFacts) {
    const p = fact?.proposalAccepted as Record<string, unknown> | undefined;
    if (!p || typeof p !== "object") continue;
    const rev = typeof p.stateRev === "string" ? BigInt(p.stateRev) : typeof p.stateRev === "number" ? BigInt(p.stateRev) : -1n;
    if (p.execId !== ctx.execId || rev !== ctx.stateRevBigInt) continue;
    if (receipt !== undefined || p.proposalId !== cp.proposal_id) {
      throw new Error("ambiguous or mismatched workflow receipt");
    }
    receipt = p;
  }
  const effectIds = Array.isArray(receipt?.effectIds) ? (receipt.effectIds as unknown[]) : [];
  if (!receipt || effectIds.length !== cp.pending.length) {
    throw new Error("missing workflow receipt or mismatched pending intents");
  }
  const seen = new Set<string>();
  for (const [k, id] of Object.entries(cp.effects)) {
    if (!k || !id || seen.has(id)) throw new Error("invalid workflow effect mapping");
    seen.add(id);
  }
  for (let i = 0; i < cp.pending.length; i++) {
    const key = cp.pending[i]!;
    const id = effectIds[i];
    if (!key || typeof id !== "string" || !id || cp.effects[key] || seen.has(id)) {
      throw new Error("invalid pending effect mapping");
    }
    cp.effects[key] = id;
    seen.add(id);
  }
  cp.pending = [];
}

function payloadBytes(payload: Record<string, unknown> | Uint8Array | string): Uint8Array {
  if (payload instanceof Uint8Array) return payload;
  if (typeof payload === "string") return textEncoder.encode(payload);
  return textEncoder.encode(encodeStrictValue(payload));
}

/** Binds raw paramsJson (base64) and SafetyProjection with RFC 8785 JCS SHA-256. */
export async function bindIntent(intent: EffectIntentJSON, target: EffectTarget): Promise<EffectIntentJSON> {
  if (!intent || !target.recipient || !target.resource) {
    throw new Error("intent recipient and resource are required");
  }
  const rawBytes = intent.paramsJson ? base64ToBytes(intent.paramsJson) : textEncoder.encode("{}");
  const parsed: unknown = JSON.parse(textDecoder.decode(rawBytes));
  if (!isPlainObject(parsed)) {
    throw new Error("Yanshi effect parameters must be a JSON object");
  }
  const { sha256 } = await jcsSha256(parsed);
  const projection: SafetyProjectionJSON = {
    recipient: target.recipient,
    payloadSha256: sha256,
  };
  if (target.texts && target.texts.length > 0) projection.texts = [...target.texts];
  if (target.artifactRefs && target.artifactRefs.length > 0) projection.artifactRefs = [...target.artifactRefs];
  if (target.externalUrls && target.externalUrls.length > 0) projection.externalUrls = [...target.externalUrls];

  const out: EffectIntentJSON = {
    ...structuredClone(intent),
    recipient: target.recipient,
    resource: target.resource,
    safetyProjection: projection,
  };
  if (target.artifactRefs && target.artifactRefs.length > 0) {
    out.artifactRefs = [...target.artifactRefs];
  }
  return out;
}

/** Execution context supplied to each durable workflow step. */
export class StepContext {
  readonly request: DecideContext;
  readonly #workflow: Workflow;
  readonly #state: Checkpoint;
  readonly #step: string;
  readonly #draft?: DraftStream;
  #branch = "";
  readonly #intents: EffectIntentJSON[] = [];
  #barrier: ProposalJSON["barrier"] = "COMMIT_BARRIER_STATE_ONLY";
  #control: WaitOrDoneJSON = { kind: "EXECUTION_CONTROL_KIND_CONTINUE" };
  #nextSet = false;

  constructor(init: { request: DecideContext; workflow: Workflow; state: Checkpoint; step: string; draft?: DraftStream }) {
    this.request = init.request;
    this.#workflow = init.workflow;
    this.#state = init.state;
    this.#step = init.step;
    this.#draft = init.draft;
  }

  /** Streams an incremental text or reasoning delta when NDJSON streaming is active. */
  sendDraft(text: string, reasoning?: string): void {
    this.#draft?.sendDelta(text, reasoning);
  }

  /** Persists a strict-JSON-serializable value in the workflow checkpoint. */
  set(key: string, value: unknown): void {
    if (!key) throw new Error("workflow value key is required");
    const serialized = encodeStrictValue(value);
    assertNoDuplicateJSONKeys(serialized);
    this.#state.values[key] = JSON.parse(serialized);
  }

  /** Reads a previously persisted workflow value (cloned to prevent accidental mutation). */
  get<T = unknown>(key: string): T | undefined {
    if (!Object.prototype.hasOwnProperty.call(this.#state.values, key)) return undefined;
    return structuredClone(this.#state.values[key]) as T;
  }

  has(key: string): boolean {
    return Object.prototype.hasOwnProperty.call(this.#state.values, key);
  }

  completed(key: string): boolean {
    return Boolean(this.#state.completed[key]);
  }

  /** Returns the kernel-assigned effectId bound to intentId, or empty string if absent. */
  effectId(intentId: string): string {
    return this.#state.effects[intentId] ?? "";
  }

  /** Returns the latest recorded EffectOutcome for a bound intentId or raw effectId. */
  effectOutcome(idOrIntentId: string): EffectOutcome | undefined {
    const eid = this.#state.effects[idOrIntentId] || idOrIntentId;
    return this.request.effectOutcome(eid);
  }

  /** Returns the verified complete inline result body for a bound intentId or raw effectId. */
  successfulInlineResult(idOrIntentId: string): Record<string, unknown> | undefined {
    const eid = this.#state.effects[idOrIntentId] || idOrIntentId;
    return this.request.successfulInlineResult(eid);
  }

  capabilityVersion(capabilityId: string): string {
    return this.request.capabilityVersion(capabilityId);
  }

  lastUserText(): string {
    return this.request.lastUserText();
  }

  goTo(key: string): void {
    const idx = this.#workflow._steps().findIndex((s) => s.key === key);
    if (idx < 0) throw new Error(`unknown workflow step "${key}"`);
    this.#state.cursor = idx;
    this.#nextSet = true;
  }

  #setControl(value: WaitOrDoneJSON): void {
    if (this.#control.kind !== "EXECUTION_CONTROL_KIND_CONTINUE") {
      throw new Error("workflow step has multiple control decisions");
    }
    this.#control = value;
    this.#barrier = "COMMIT_BARRIER_NO_UNCONSUMED_FACTS";
  }

  waitEffects(...effectIds: string[]): void {
    if (effectIds.length === 0 && this.#intents.length === 0) {
      throw new Error("wait requires effects");
    }
    this.#setControl(
      effectIds.length > 0
        ? { kind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS", effectIds: [...effectIds] }
        : { kind: "EXECUTION_CONTROL_KIND_WAIT_EFFECTS" },
    );
  }

  waitTimer(resumeAt: Date | string): void {
    const iso = resumeAt instanceof Date ? resumeAt.toISOString() : resumeAt.trim();
    if (!iso || Number.isNaN(Date.parse(iso))) {
      throw new Error("invalid resume time");
    }
    this.#setControl({ kind: "EXECUTION_CONTROL_KIND_WAIT_TIMER", resumeAt: iso });
  }

  done(): void {
    this.#setControl({ kind: "EXECUTION_CONTROL_KIND_DONE" });
  }

  fail(failureCode: string): void {
    this.#setControl(failureCode ? { kind: "EXECUTION_CONTROL_KIND_FAIL", failureCode } : { kind: "EXECUTION_CONTROL_KIND_FAIL" });
  }

  async emit(key: string, intent: Omit<EffectIntentJSON, "intentId"> & { intentId?: string }): Promise<string> {
    if (!key || !intent) throw new Error("intent key and effect are required");
    const cloned = structuredClone(intent) as EffectIntentJSON;
    const iid = await stableId("intent", this.request, this.#step, this.#branch, key);
    if (this.#intents.some((p) => p.intentId === iid)) {
      throw new Error(`duplicate intent key "${key}"`);
    }
    cloned.intentId = iid;
    this.#intents.push(cloned);
    if (this.#barrier === "COMMIT_BARRIER_STATE_ONLY") {
      this.#barrier = "COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS";
    }
    return iid;
  }

  async #emitBound(
    key: string,
    kind: EffectIntentJSON["kind"],
    target: EffectTarget,
    payload: Record<string, unknown> | Uint8Array | string,
    extra?: Partial<EffectIntentJSON>,
  ): Promise<string> {
    const raw = payloadBytes(payload);
    const bound = await bindIntent(
      {
        intentId: "",
        kind,
        paramsJson: bytesToBase64(raw),
        ...extra,
      },
      target,
    );
    return this.emit(key, bound);
  }

  capability(
    key: string,
    capabilityId: string,
    capabilityVersion: string,
    target: EffectTarget,
    payload: Record<string, unknown> | Uint8Array | string,
  ): Promise<string> {
    if (!capabilityId || !capabilityVersion) {
      throw new Error("capabilityId and capabilityVersion are required");
    }
    return this.#emitBound(key, "EFFECT_KIND_CAPABILITY", target, payload, { capabilityId, capabilityVersion });
  }

  output(key: string, target: EffectTarget, payload: Record<string, unknown> | Uint8Array | string): Promise<string> {
    return this.#emitBound(key, "EFFECT_KIND_OUTPUT", target, payload, { capabilityId: "output", capabilityVersion: "v1" });
  }

  reply(text: string, opts?: { key?: string; recipient?: string }): Promise<string> {
    if (!text) throw new Error("reply text is required");
    const key = opts?.key ?? "reply";
    const recipient = opts?.recipient ?? "end_user";
    return this.output(key, { recipient, resource: `output://${recipient}/${key}`, texts: [text] }, { text });
  }

  interaction(key: string, target: EffectTarget, payload: Record<string, unknown> | Uint8Array | string): Promise<string> {
    return this.#emitBound(key, "EFFECT_KIND_INTERACTION", target, payload, { capabilityId: "interaction", capabilityVersion: "v1" });
  }

  schedule(key: string, target: EffectTarget, payload: Record<string, unknown> | Uint8Array | string): Promise<string> {
    return this.#emitBound(key, "EFFECT_KIND_SCHEDULE", target, payload, { capabilityId: "schedule", capabilityVersion: "v1" });
  }

  spawnChild(key: string, target: EffectTarget, payload: Record<string, unknown> | Uint8Array | string): Promise<string> {
    return this.#emitBound(key, "EFFECT_KIND_CHILD_EXECUTION", target, payload, {
      capabilityId: "child_execution",
      capabilityVersion: "v1",
    });
  }

  cancel(key: string, effectId: string, target: EffectTarget): Promise<string> {
    if (!effectId) throw new Error("cancel requires target effectId");
    return this.#emitBound(key, "EFFECT_KIND_CANCEL", target, "{}", { targetEffectId: effectId });
  }

  compensate(key: string, effectId: string, intent: Omit<EffectIntentJSON, "intentId"> & { intentId?: string }): Promise<string> {
    if (!effectId || !intent) throw new Error("compensation requires an effect to compensate and a new intent");
    return this.emit(key, { ...structuredClone(intent), compensationOf: effectId });
  }

  /** @internal */
  _setBranch(name: string): void {
    this.#branch = name;
  }

  /** @internal */
  _hasControlOrJump(): boolean {
    return this.#nextSet || this.#control.kind !== "EXECUTION_CONTROL_KIND_CONTINUE";
  }

  /** @internal */
  _finalize(): {
    intents: EffectIntentJSON[];
    barrier: ProposalJSON["barrier"];
    control: WaitOrDoneJSON;
    nextSet: boolean;
  } {
    return {
      intents: [...this.#intents],
      barrier: this.#barrier,
      control: this.#control,
      nextSet: this.#nextSet,
    };
  }
}

/** Declarative durable multi-step workflow definition. */
export class Workflow {
  readonly bizVersion: string;
  readonly bizStateVersion: string;
  readonly #steps: StepDef[] = [];

  constructor(opts: { bizVersion: string; bizStateVersion: string }) {
    this.bizVersion = opts.bizVersion;
    this.bizStateVersion = opts.bizStateVersion;
  }

  step(key: string, run: WorkflowStepFn): this {
    this.#steps.push({ key, run });
    return this;
  }

  branch(key: string, choose: BranchChooser): this {
    if (!choose) throw new Error("branch requires a chooser function");
    return this.step(key, async (ctx) => {
      const next = await choose(ctx);
      ctx.goTo(next);
    });
  }

  parallel(key: string, branches: Record<string, WorkflowStepFn>): this {
    const names = Object.keys(branches).sort();
    if (names.length === 0 || names.some((name) => !name || !branches[name])) {
      throw new Error("parallel requires at least one valid named branch");
    }
    const copy = { ...branches };
    return this.step(key, async (ctx) => {
      for (const name of names) {
        ctx._setBranch(name);
        await copy[name]!(ctx);
        if (ctx._hasControlOrJump()) {
          throw new Error("parallel branches must emit intents without changing workflow control");
        }
      }
      ctx._setBranch("");
      ctx.waitEffects();
    });
  }

  runner(opts: WorkflowRunnerOptions = {}): WorkflowRunner {
    return new WorkflowRunner(this, opts);
  }

  deciderApp(opts: WorkflowAppOptions = {}): DeciderApp {
    const { snapshots, uploader, reader, ...deciderOpts } = opts;
    const runner = this.runner({ snapshots, uploader, reader });
    return new DeciderApp({
      ...deciderOpts,
      decide: (ctx, draft) => runner.handleDecide(ctx, draft),
    });
  }

  /** Standard Fetch entrypoint compatible with Node, Deno, Bun, and edge workers. */
  fetch(opts: WorkflowAppOptions = {}): (request: Request) => Promise<Response> {
    const app = this.deciderApp(opts);
    return (request: Request) => app.fetch(request);
  }

  /** @internal */
  _steps(): readonly StepDef[] {
    return this.#steps;
  }
}

/** Executes a Workflow for each Yanshi v1 DecideContext. */
export class WorkflowRunner {
  readonly workflow: Workflow;
  readonly #snapshots?: SnapshotClient;
  readonly #uploader?: SnapshotUploader;
  readonly #reader?: SnapshotReader;

  constructor(workflow: Workflow, opts: WorkflowRunnerOptions = {}) {
    this.workflow = workflow;
    this.#snapshots = opts.snapshots;
    this.#uploader = opts.uploader;
    this.#reader = opts.reader;
  }

  async handleDecide(ctx: DecideContext, draft?: DraftStream): Promise<ProposalJSON> {
    const w = this.workflow;
    const steps = w._steps();
    if (!w.bizVersion || !w.bizStateVersion || steps.length === 0) {
      throw new Error("workflow requires both versions and at least one step");
    }
    if (ctx.bizVersion !== w.bizVersion) {
      throw new Error("unsupported workflow version");
    }
    const keys = new Set<string>();
    for (const s of steps) {
      if (!s.key || !s.run || keys.has(s.key)) {
        throw new Error("invalid or duplicate workflow step");
      }
      keys.add(s.key);
    }

    const state = await this.#restore(ctx, keys);
    if (state.cursor < 0 || state.cursor >= steps.length) {
      throw new Error("invalid workflow cursor");
    }

    const current = steps[state.cursor]!;
    const proposalId = await stableId("proposal", ctx, current.key);
    const sc = new StepContext({ request: ctx, workflow: w, state, step: current.key, draft });
    await current.run(sc);

    state.completed[current.key] = true;
    const fin = sc._finalize();
    if (!fin.nextSet) {
      state.cursor++;
    }
    let control = fin.control;
    let barrier = fin.barrier;
    if (state.cursor === steps.length && control.kind === "EXECUTION_CONTROL_KIND_CONTINUE") {
      control = { kind: "EXECUTION_CONTROL_KIND_DONE" };
      barrier = "COMMIT_BARRIER_NO_UNCONSUMED_FACTS";
    }
    if (
      state.cursor === steps.length &&
      (control.kind === "EXECUTION_CONTROL_KIND_WAIT_TIMER" || control.kind === "EXECUTION_CONTROL_KIND_WAIT_EFFECTS")
    ) {
      throw new Error("waiting workflow needs a continuation step");
    }

    state.proposal_id = proposalId;
    state.pending = fin.intents.map((i) => i.intentId);
    const rawSnapshot = encodeCheckpoint(state);

    const proposal: ProposalJSON = {
      proposalId,
      execId: ctx.execId,
      execEpoch: ctx.execEpochBigInt.toString(),
      expectedStateRev: ctx.stateRevBigInt.toString(),
      consumedSeq: ctx.factsThroughBigInt.toString(),
      barrier,
      bizStateVersion: w.bizStateVersion,
      control,
    };
    if (fin.intents.length > 0) {
      proposal.intents = fin.intents;
    }
    if (rawSnapshot.byteLength <= MAX_EXACT_SNAPSHOT_BYTES) {
      proposal.newExactSnapshot = bytesToBase64(rawSnapshot);
      return proposal;
    }

    const ref = await this.#spillSnapshot(ctx, proposalId, rawSnapshot);
    if (!ref.startsWith("artifact://") || ref === "artifact://") {
      throw new Error("invalid snapshot artifact reference");
    }
    proposal.newExactSnapshotArtifactRef = ref;
    return proposal;
  }

  async #restore(ctx: DecideContext, keys: Set<string>): Promise<Checkpoint> {
    let raw = ctx.exactSnapshot;
    const ref = ctx.exactSnapshotArtifactRef;
    if (ctx.stateRevBigInt === 0n && raw.byteLength === 0 && !ref && !ctx.bizStateVersion) {
      return { cursor: 0, completed: {}, values: {}, effects: {}, pending: [], proposal_id: "" };
    }
    if (ctx.stateRevBigInt === 0n || ctx.bizStateVersion !== this.workflow.bizStateVersion || (raw.byteLength === 0) === !ref) {
      throw new Error("missing workflow snapshot or unsupported state version");
    }
    if (ref) {
      raw = await this.#readSnapshot(ctx, ref);
    }
    const state = decodeStrictCheckpoint(raw);
    for (const [k, done] of Object.entries(state.completed)) {
      if (!done || !keys.has(k)) throw new Error("invalid completed workflow step");
    }
    bindCheckpointEffects(state, ctx);
    return state;
  }

  async #spillSnapshot(ctx: DecideContext, proposalId: string, raw: Uint8Array): Promise<string> {
    if (this.#uploader) {
      return this.#uploader(ctx.sessionId, proposalId, raw);
    }
    if (this.#snapshots && ctx.stepToken) {
      return this.#snapshots.putSnapshot(ctx.stepToken, raw, { traceparent: ctx.traceparent || undefined });
    }
    throw new Error("workflow snapshot exceeds 64 KiB and no artifact uploader is configured");
  }

  async #readSnapshot(ctx: DecideContext, ref: string): Promise<Uint8Array> {
    if (this.#reader) {
      return this.#reader(ctx.sessionId, ref);
    }
    if (this.#snapshots && ctx.stepToken) {
      return this.#snapshots.getSnapshot(ctx.stepToken, ref, { traceparent: ctx.traceparent || undefined });
    }
    throw new Error("workflow snapshot artifact reader is unavailable");
  }
}
