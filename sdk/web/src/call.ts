// Active full-duplex voice Call handling for the Yanshi v2 client SDK.

import { create } from "@bufbuild/protobuf";
import { timestampDate } from "@bufbuild/protobuf/wkt";
import {
  CallAction,
  NodeMessageSchema,
  type CallEvent,
  type CallOutputAudio,
  type CallReady,
  type CallResponseDone,
  type CallTask,
  type CallText,
  type NodeMessage,
  StreamCancelledSchema,
  StreamFeaturesSchema,
  type StreamCancelled,
  type StreamFeatures,
} from "./gen/yanshi/v2/node_pb.js";
import { Playback, PLAYBACK_ACK_INTERVAL_MS } from "./playback.js";
import { intersectStreamFeatures, newInputId, RequestError } from "./types.js";

/** Callbacks for a voice Call. Invoked serially in arrival order. */
export interface CallHandler {
  /** Assistant speech: 16-bit mono PCM at `Call.outputSampleRate` (24000 Hz by default). */
  onAudio(pcm: Int16Array, responseId: string, chunk?: CallOutputAudio, call?: Call): void;
  /** Invoked when CallReady arrives with negotiated rates and stream features. */
  onReady?(call: Call): void;
  /** Monotonic clock in milliseconds (e.g. `performance.now`); enables rendered sample acks. */
  playbackClock?: () => number;
  /** Stops and clears queued playback for the cancelled generation before calling `playbackStopped`. */
  onCancelled?(cancel: StreamCancelled, call: Call): void;
  /** User speech detected: stop any queued playback and discard late audio for the current reply. */
  onSpeech?(): void;
  /** Transcripts for user speech (interim full replacements) and assistant replies (incremental). */
  onText?(t: CallText): void;
  onResponseDone?(responseId: string, done?: CallResponseDone, call?: Call): void;
  /** Progress updates for background executions spawned during the call. */
  onTask?(t: CallTask): void;
  /** Call termination reason: "hangup", "disconnected", "provider", "replaced", "session_closed", "quota", or "error". */
  onEnded?(reason: string): void;
}

/** Active full-duplex Call. Send uplink audio as 16-bit mono PCM at 16000 Hz (recommended 20 ms / 320 samples per frame). */
export class Call {
  readonly inputSampleRate = 16000;
  outputSampleRate = 24000;
  model = "";
  #ended = false;
  #offer?: StreamFeatures;
  #features?: StreamFeatures;
  #streamId = "";
  #generation = 0n;
  #cancelledThrough = 0n;
  readonly #playbacks = new Map<bigint, Playback>();
  #ackTimer?: ReturnType<typeof setTimeout>;
  #resolve!: (c: Call) => void;
  #reject!: (e: unknown) => void;
  /** @internal */
  readonly _ready: Promise<Call>;
  /** @internal */
  _onEnd: () => void = () => {};

  constructor(
    readonly id: string,
    readonly sessionId: string,
    readonly handler: CallHandler,
    readonly send: (m: NodeMessage) => void,
    readonly invoke: (fn: () => void) => void = (fn) => fn(),
  ) {
    this._ready = new Promise((resolve, reject) => {
      this.#resolve = resolve;
      this.#reject = reject;
    });
    // Avoid unhandled rejection when aborted before callers await _ready.
    this._ready.catch(() => {});
  }

  get ended(): boolean {
    return this.#ended;
  }

  get streamId(): string {
    return this.#streamId;
  }

  get streamFeatures(): Readonly<StreamFeatures> | undefined {
    return this.#features;
  }

  /** @internal */
  _start(features?: StreamFeatures): void {
    this.#offer = intersectStreamFeatures(
      features,
      create(StreamFeaturesSchema, {
        version: 1,
        receivedAck: true,
        renderedSampleAck: !!this.handler.playbackClock && !!this.handler.onCancelled,
      }),
    );
    try {
      this.send(
        create(NodeMessageSchema, {
          msg: {
            case: "callStart",
            value: {
              callId: this.id,
              sessionId: this.sessionId,
              playerFeatures: this.#offer,
            },
          },
        }),
      );
    } catch (error) {
      this.#ended = true;
      this._onEnd();
      this.#reject(error);
    }
  }

  /** Sends microphone PCM audio upstream. */
  sendAudio(pcm: Int16Array | Uint8Array): void {
    if (this.#ended) return;
    const bytes = pcm instanceof Uint8Array ? pcm : new Uint8Array(pcm.buffer, pcm.byteOffset, pcm.byteLength);
    this.send(create(NodeMessageSchema, { msg: { case: "callAudio", value: { callId: this.id, pcm: bytes } } }));
  }

  /** Mutes or unmutes the microphone. */
  mute(muted: boolean): void {
    this.#control(muted ? CallAction.MUTE : CallAction.UNMUTE);
  }

  /** Manually interrupts assistant playback from the UI. */
  interrupt(): void {
    if (!this.#features) {
      this.#control(CallAction.INTERRUPT);
      return;
    }
    const p = this.#playbacks.get(this.#generation);
    if (!p || p.cancel || this.#ended) return;
    const cancel = create(StreamCancelledSchema, {
      streamId: this.#streamId,
      generation: p.generation,
      cancelId: newInputId(),
      reason: "interrupt",
    });
    if (!this.#beginCancel(cancel)) return;
    this.#control(CallAction.INTERRUPT, cancel);
    this.invoke(() => this.handler.onCancelled?.(cancel, this));
  }

  hangup(): void {
    this.#flushAcks();
    this.#control(CallAction.HANGUP);
  }

  #control(action: CallAction, cancel?: StreamCancelled): void {
    if (this.#ended) return;
    try {
      this.send(
        create(NodeMessageSchema, {
          msg: {
            case: "callControl",
            value: { callId: this.id, action, generation: cancel?.generation, cancelId: cancel?.cancelId, streamId: cancel?.streamId },
          },
        }),
      );
    } catch {
      // Connection already closed; call termination follows.
    }
  }

  /** @internal */
  _event(e: CallEvent): void {
    const h = this.handler;
    switch (e.kind.case) {
      case "ready":
        this.#onReady(e.kind.value);
        return;
      case "audio": {
        const audio = e.kind.value;
        if (!this.#features) {
          this.#audio(audio);
          return;
        }
        const p = this.#accept(audio.generation);
        const chunks = p?.accept(audio);
        if (!p || !chunks) return;
        this.#queueAck(p);
        for (const chunk of chunks) this.#audio(chunk, p);
        return;
      }
      case "speech":
        h.onSpeech?.();
        return;
      case "text": {
        const text = e.kind.value;
        if (this.#features && (text.role !== "user" || text.generation !== 0n)) {
          const p = this.#accept(text.generation);
          if (!p || text.chunkSeq <= p.textChunk) return;
          p.textChunk = text.chunkSeq;
        }
        h.onText?.(text);
        return;
      }
      case "responseDone": {
        const done = e.kind.value;
        if (!this.#features) {
          h.onResponseDone?.(done.responseId);
          return;
        }
        const p = this.#accept(done.generation);
        if (!p || p.done) return;
        const chunks = p.finish(done);
        this.#queueAck(p);
        for (const chunk of chunks) this.#audio(chunk, p);
        if (!p.cancel) h.onResponseDone?.(done.responseId, done, this);
        return;
      }
      case "task":
        h.onTask?.(e.kind.value);
        return;
      case "ended":
        this._ended(e.kind.value.reason);
        return;
      case "error": {
        const err = e.kind.value;
        this.#ended = true;
        this._onEnd();
        this.#reject(new RequestError(err.code, err.message, err.retryAt ? timestampDate(err.retryAt) : undefined));
        return;
      }
    }
  }

  #audio(audio: CallOutputAudio, p?: Playback): void {
    if (p?.cancel || this.#ended) return;
    const b = audio.pcm;
    // Protobuf byte slices may not be 2-byte aligned.
    const pcm = new Int16Array(b.byteLength >> 1);
    new Uint8Array(pcm.buffer).set(b.subarray(0, pcm.byteLength));
    this.invoke(() => {
      if (p) this.handler.onAudio(pcm, audio.responseId, audio, this);
      else this.handler.onAudio(pcm, audio.responseId);
    });
  }

  #accept(generation: bigint): Playback | undefined {
    if (generation <= this.#cancelledThrough || generation < this.#generation) return;
    if (generation > this.#generation) {
      this.#playbacks.get(this.#generation)?.releasePending();
      this.#generation = generation;
      this.#forgetSettled();
    }
    return this.#playback(generation);
  }

  #playback(generation: bigint): Playback {
    let p = this.#playbacks.get(generation);
    if (!p) {
      p = new Playback(generation);
      this.#playbacks.set(generation, p);
    }
    return p;
  }

  /** @internal */
  _cancel(cancel: StreamCancelled): void {
    if (this.#beginCancel(cancel)) this.invoke(() => this.handler.onCancelled?.(cancel, this));
  }

  #beginCancel(cancel: StreamCancelled): boolean {
    const g = cancel.generation;
    if (!this.#features || cancel.streamId !== this.#streamId || g === 0n) return false;
    const known = this.#playbacks.get(g);
    if (known?.cancel || (known?.settled && g <= this.#cancelledThrough)) return false;
    if (!known && (g <= this.#cancelledThrough || (g < this.#generation && !this.#hasUnsettledBefore(g)))) return false;
    if (g > this.#cancelledThrough) this.#cancelledThrough = g;
    // Keep existing terminal evidence while notifying the host to stop any earlier queued audio.
    if (known?.settled || (!known && g < this.#generation)) return true;
    const p = known ?? this.#playback(g);
    p.cancel = cancel;
    p.cancelAt = this.#playbackNow();
    p.releasePending();
    return true;
  }

  #hasUnsettledBefore(generation: bigint): boolean {
    for (const [g, p] of this.#playbacks) if (g < generation && !p.settled) return true;
    return false;
  }

  /** Reports the contiguous consumed source sample watermark (explicit 0 is valid). */
  reportConsumed(generation: bigint, through: bigint): boolean {
    const p = this.#playbacks.get(generation);
    if (this.#ended || !this.#features?.renderedSampleAck || !p || p.settled || through < (p.played ?? 0n) || through > p.received)
      return false;
    if (through !== p.played) {
      p.played = through;
      this.#queueAck(p);
    }
    return true;
  }

  /** Marks the generation drained once all scheduled audio has been consumed. */
  playbackDrained(generation: bigint): boolean {
    const p = this.#playbacks.get(generation);
    return !!p?.done && !p.cancel && this.#settle(p);
  }

  /** Marks the generation stopped after halting playback and reporting the final consumed watermark. */
  playbackStopped(generation: bigint): boolean {
    const p = this.#playbacks.get(generation);
    if (this.#ended || !p?.cancel || p.settled) return false;
    const now = this.#playbackNow();
    if (now !== undefined && p.cancelAt !== undefined && Number.isFinite(now - p.cancelAt) && now >= p.cancelAt) {
      p.stopElapsedUs = BigInt(Math.floor((now - p.cancelAt) * 1000));
    }
    return this.#settle(p);
  }

  #playbackNow(): number | undefined {
    return this.handler.playbackClock?.() ?? globalThis.performance?.now();
  }

  #settle(p: Playback): boolean {
    if (this.#ended || p.settled) return false;
    p.settled = true;
    if (this.#ackEnabled()) {
      p.dirty = true;
      // Interrupt control was already sent before notifying the host, so flush the final ack immediately.
      this.#sendAck(p);
    }
    this.#forgetSettled();
    return true;
  }

  #ackEnabled(): boolean {
    return !!(this.#features?.receivedAck || this.#features?.renderedSampleAck);
  }

  #queueAck(p: Playback): void {
    if (!this.#ackEnabled()) return;
    p.dirty = true;
    this.#ackTimer ??= setTimeout(() => this.#flushAcks(), PLAYBACK_ACK_INTERVAL_MS);
  }

  #flushAcks(): void {
    clearTimeout(this.#ackTimer);
    this.#ackTimer = undefined;
    for (const p of this.#playbacks.values()) if (p.dirty) this.#sendAck(p);
    this.#forgetSettled();
  }

  #sendAck(p: Playback): void {
    p.dirty = false;
    try {
      this.send(
        create(NodeMessageSchema, {
          msg: {
            case: "playbackAck",
            value: {
              streamId: this.#streamId,
              generation: p.generation,
              ackSeq: ++p.ackSeq,
              receivedThrough: this.#features?.receivedAck ? p.received : undefined,
              playedThrough: p.played,
              missingChunks: p.missing(),
              final: p.final,
              stopElapsedUs: p.stopElapsedUs,
              cancelId: p.settled ? p.cancel?.cancelId : undefined,
            },
          },
        }),
      );
    } catch {
      // Evidence is connection-scoped and must not be replayed across reconnects.
    }
  }

  #forgetSettled(): void {
    for (const [g, p] of this.#playbacks) {
      if (p.settled && !p.dirty && g < this.#generation) this.#playbacks.delete(g);
    }
  }

  #onReady(r: CallReady): void {
    this.#features = r.streamId ? intersectStreamFeatures(this.#offer, r.effectiveFeatures) : undefined;
    this.#streamId = this.#features ? r.streamId : "";
    this.outputSampleRate = r.outputSampleRate || 24000;
    this.model = r.model;
    this.#resolve(this);
    this.handler.onReady?.(this);
  }

  /** @internal */
  _ended(reason: string): void {
    if (this.#ended) return;
    this.#ended = true;
    clearTimeout(this.#ackTimer);
    this.#playbacks.clear();
    this._onEnd();
    this.#reject(new Error(`call ended: ${reason}`));
    this.handler.onEnded?.(reason);
  }
}
