// Pure yanshi.v1 session view helpers: live streaming drafts, pending approvals,
// pending interactions, and 3-state effect ledger projection.

import { textOf } from "./client.js";
import { EffectKind, ExecutionControlKind, OutcomeKnowledge, type Event } from "./gen/yanshi/v1/event_pb.js";
import type { LiveDelta, StreamCancelled } from "./gen/yanshi/v1/control_pb.js";

/** Extracts delivered UTF-8 text from an `effectDispatched` output disclosure payload. */
export function replyText(e: Event): string | undefined {
  const p = e.payload;
  if (p.case !== "effectDispatched" || p.value.disclosure.case !== "output") return undefined;
  try {
    const body = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(p.value.disclosure.value.paramsJson));
    if (typeof body?.text === "string") return body.text;
  } catch {
    return undefined;
  }
  return undefined;
}

/**
 * Maintains the live streaming draft for the active execution:
 * - `snapshot` replaces the draft (sent when subscribing mid-stream); ordinary deltas append.
 * - `end` deltas or committed output `effectDispatched` / output `effectCancelRequested` / `executionSuspended` events clear the draft.
 * - Terminal `proposalAccepted` (`DONE` / `FAIL`) or `executionInterrupted` marks the execution ended so late deltas are ignored.
 */
export class Draft {
  /** Accumulated visible draft text; empty when no draft is active. */
  text = "";
  /** Accumulated reasoning text; separate from visible draft text. */
  reasoning = "";
  /** Execution ID owning the active draft; empty when idle. */
  execId = "";
  #execEpoch = 0n;
  #streamId = "";
  #generation = 0n;
  readonly #streams = new Map<string, { generation: bigint; closed: boolean; chunk: bigint }>();
  #afterSeq = -1n;
  #committed = 0n;
  readonly #ended = new Set<string>();

  /** True when a draft is currently active. */
  get active(): boolean {
    return this.execId !== "";
  }

  /** Stable identifier for the current draft generation. */
  get key(): string {
    if (!this.active) return "";
    return this.#generation ? `${this.#streamId}/${this.#generation}` : `${this.execId}/${this.#execEpoch}/${this.#afterSeq}`;
  }

  /** Applies a live delta frame and returns whether the draft changed. */
  onDelta(d: LiveDelta): boolean {
    if (d.afterSeq < this.#committed || this.#ended.has(d.execId)) return false;
    const stream = d.streamId;
    const generation = d.generation;
    if (generation > 0n) {
      if (!stream || (stream === this.#streamId && generation < this.#generation)) return false;
      const p = this.#streams.get(stream);
      if (
        p &&
        (generation < p.generation ||
          (generation === p.generation && (p.closed || (!d.end && (d.chunkSeq < p.chunk || (!d.snapshot && d.chunkSeq === p.chunk))))))
      ) {
        return false;
      }
      this.#remember(stream, generation, d.end, p?.generation === generation && p.chunk > d.chunkSeq ? p.chunk : d.chunkSeq);
    }
    const same =
      generation > 0n
        ? stream === this.#streamId && generation === this.#generation
        : d.execId === this.execId && d.execEpoch === this.#execEpoch && d.afterSeq === this.#afterSeq;
    if (d.end) {
      if (!same && !(stream && stream === this.#streamId && generation > this.#generation)) return false;
      this.#clear();
      return true;
    }
    if (d.snapshot || !same) {
      this.execId = d.execId;
      this.#execEpoch = d.execEpoch;
      this.#streamId = stream;
      this.#generation = generation;
      this.#afterSeq = d.afterSeq;
      this.text = d.text;
      this.reasoning = d.reasoning;
      return true;
    }
    this.text += d.text;
    this.reasoning += d.reasoning;
    return d.text !== "" || d.reasoning !== "";
  }

  /** Clears the draft when a cancellation signal covers the active stream generation. */
  onStreamCancelled(cancel: StreamCancelled): boolean {
    const { streamId, generation } = cancel;
    const p = this.#streams.get(streamId);
    if (!streamId || generation === 0n || (p && generation < p.generation)) return false;
    this.#remember(streamId, generation, true, 0n);
    if (this.#streamId !== streamId || this.#generation > generation) return false;
    this.#clear();
    return true;
  }

  #remember(stream: string, generation: bigint, closed: boolean, chunk: bigint): void {
    this.#streams.delete(stream);
    this.#streams.set(stream, { generation, closed, chunk });
    if (this.#streams.size > 64) this.#streams.delete(this.#streams.keys().next().value!);
  }

  /** Applies a committed event and returns whether the draft changed. */
  onEvent(e: Event): boolean {
    const p = e.payload;
    if (p.case === "executionInterrupted") {
      return this.#markEnded(p.value.execId);
    }
    if (p.case === "proposalAccepted") {
      const k = p.value.controlKind;
      if (k === ExecutionControlKind.DONE || k === ExecutionControlKind.FAIL) {
        return this.#markEnded(p.value.execId);
      }
      return false;
    }
    const isOutput = p.case === "effectDispatched" && p.value.disclosure.case === "output";
    const isOutputBlocked = p.case === "effectCancelRequested" && p.value.kind === EffectKind.OUTPUT;
    if (!isOutput && !isOutputBlocked && p.case !== "executionSuspended") return false;
    if (e.seq > this.#committed) this.#committed = e.seq;
    if (!this.active || e.seq <= this.#afterSeq) return false;
    this.#clear();
    return true;
  }

  #markEnded(execId: string): boolean {
    if (!execId) return false;
    this.#streams.delete(execId);
    this.#ended.add(execId);
    if (this.#ended.size > 64) this.#ended.delete(this.#ended.values().next().value!);
    if (this.execId !== execId) return false;
    this.#clear();
    return true;
  }

  #clear(): void {
    this.text = "";
    this.reasoning = "";
    this.execId = "";
    this.#execEpoch = 0n;
    this.#streamId = "";
    this.#generation = 0n;
    this.#afterSeq = -1n;
  }
}

/** Pending human-in-the-loop interaction opened by a v1 execution. */
export interface PendingInteraction {
  kind: "interaction";
  sessionId: string;
  interactionId: string;
  execId: string;
  interactionKind: string;
  version: bigint;
  responderScope: string[];
  payloadRef: string;
  deadlineMs: number;
}

/** Pending effect approval requested by a v1 execution. */
export interface PendingApproval {
  kind: "approval";
  sessionId: string;
  effectId: string;
  execId: string;
  execEpoch: bigint;
  summary: string;
  deadlineMs: number;
}

export type PendingItem = PendingInteraction | PendingApproval;

/** Summary of a single effect in the 3-state effect ledger projection. */
export interface EffectView {
  effectId: string;
  adapterId: string;
  capabilityVersion: string;
  recipient: string;
  deliveryNo: bigint;
  dispatchEpoch: bigint;
  outcome: OutcomeKnowledge;
  cancelled: boolean;
  dispatched: boolean;
}

/** Tracks pending approvals and interactions within a single session log. */
export class PendingTracker {
  readonly #sessionId: string;
  readonly #approvals = new Map<string, PendingApproval>();
  readonly #interactions = new Map<string, PendingInteraction>();
  readonly #effects = new Map<string, EffectView>();
  readonly #onChange: ((items: PendingItem[]) => void) | undefined;

  constructor(sessionId: string, opts: { onChange?: (items: PendingItem[]) => void } = {}) {
    this.#sessionId = sessionId;
    this.#onChange = opts.onChange;
  }

  get sessionId(): string {
    return this.#sessionId;
  }

  /** All pending approvals followed by pending interactions. */
  get items(): PendingItem[] {
    return [...this.#approvals.values(), ...this.#interactions.values()];
  }

  /** Snapshot of all effects observed in this session ordered by insertion. */
  get effects(): EffectView[] {
    return [...this.#effects.values()];
  }

  /** Applies a committed event; returns true if pending items or effects changed. */
  onEvent(e: Event): boolean {
    if (e.sessionId !== this.#sessionId) return false;
    const p = e.payload;
    let changed = false;
    switch (p.case) {
      case "approvalRequested": {
        const v = p.value;
        this.#approvals.set(v.effectId, {
          kind: "approval",
          sessionId: this.#sessionId,
          effectId: v.effectId,
          execId: v.execId || e.envelope?.execId || "",
          execEpoch: v.execEpoch,
          summary: v.summary,
          deadlineMs: timestampMs(v.deadline),
        });
        changed = true;
        break;
      }
      case "approvalDecided":
        changed = this.#approvals.delete(p.value.effectId);
        break;
      case "effectDispatched": {
        const v = p.value;
        const cur = this.#effect(v.effectId);
        cur.adapterId = v.adapterId;
        cur.capabilityVersion = v.capabilityVersion;
        cur.recipient = v.recipient;
        cur.deliveryNo = v.deliveryNo;
        cur.dispatchEpoch = v.dispatchEpoch;
        cur.dispatched = true;
        if (v.disclosure.case === "interaction") {
          const inter = v.disclosure.value;
          this.#interactions.set(v.effectId, {
            kind: "interaction",
            sessionId: this.#sessionId,
            interactionId: v.effectId,
            execId: inter.execId || e.envelope?.execId || "",
            interactionKind: inter.kind,
            version: inter.version,
            responderScope: [...inter.responderScope],
            payloadRef: inter.payloadRef,
            deadlineMs: timestampMs(inter.deadline),
          });
        }
        changed = true;
        break;
      }
      case "effectCancelRequested": {
        const id = p.value.effectId;
        const cur = this.#effect(id);
        cur.cancelled = true;
        this.#approvals.delete(id);
        this.#interactions.delete(id);
        changed = true;
        break;
      }
      case "effectEvidenceRecorded": {
        const v = p.value;
        const cur = this.#effect(v.effectId);
        if (v.outcomeKnowledge !== OutcomeKnowledge.UNSPECIFIED) {
          cur.outcome = v.outcomeKnowledge;
        }
        if (v.kind === EffectKind.INTERACTION || v.outcomeKnowledge !== OutcomeKnowledge.PENDING) {
          this.#approvals.delete(v.effectId);
          this.#interactions.delete(v.effectId);
        }
        changed = true;
        break;
      }
      case "executionInterrupted": {
        changed = this.#clearPendingForExec(p.value.execId);
        break;
      }
      case "proposalAccepted": {
        if (p.value.controlKind === ExecutionControlKind.FAIL) {
          changed = this.#clearPendingForExec(p.value.execId);
        }
        break;
      }
      case "inputAccepted": {
        if (p.value.redoOf !== "") {
          changed = this.#clearPendingForExec(p.value.redoOf);
        }
        break;
      }
      case "sessionClosed": {
        if (this.#approvals.size > 0 || this.#interactions.size > 0) {
          this.#approvals.clear();
          this.#interactions.clear();
          changed = true;
        }
        break;
      }
    }
    if (changed) this.#onChange?.(this.items);
    return changed;
  }

  // The public interactions.v1 stream may strip InteractionDisclosure.execId for zero-sensitive disclosure;
  // since a session has at most one active execution at a time, pending items matching targetExecId or with
  // an empty execId are cleared on terminal or superseding events.
  #clearPendingForExec(targetExecId: string): boolean {
    if (!targetExecId) return false;
    let removed = false;
    for (const [id, item] of this.#approvals) {
      if (item.execId === "" || item.execId === targetExecId) {
        this.#approvals.delete(id);
        removed = true;
      }
    }
    for (const [id, item] of this.#interactions) {
      if (item.execId === "" || item.execId === targetExecId) {
        this.#interactions.delete(id);
        removed = true;
      }
    }
    return removed;
  }

  /** Clears all tracked state. */
  close(): void {
    this.#approvals.clear();
    this.#interactions.clear();
    this.#effects.clear();
  }

  #effect(effectId: string): EffectView {
    let cur = this.#effects.get(effectId);
    if (!cur) {
      cur = {
        effectId,
        adapterId: "",
        capabilityVersion: "",
        recipient: "",
        deliveryNo: 0n,
        dispatchEpoch: 0n,
        outcome: OutcomeKnowledge.PENDING,
        cancelled: false,
        dispatched: false,
      };
      this.#effects.set(effectId, cur);
    }
    return cur;
  }
}

/** Extracts plain text from an `inputAccepted` event, if present. */
export function inputText(e: Event): string | undefined {
  if (e.payload.case !== "inputAccepted") return undefined;
  return textOf(e.payload.value.input);
}

function timestampMs(ts?: { seconds: bigint; nanos: number }): number {
  return ts ? Number(ts.seconds) * 1000 + Math.floor(ts.nanos / 1e6) : 0;
}
