import type { CallOutputAudio, CallResponseDone, StreamCancelled } from "./gen/yanshi/v2/node_pb.js";

/** Cumulative ACK interval; must stay shorter than the gateway's 300 ms aggregation window. */
export const PLAYBACK_ACK_INTERVAL_MS = 100;

// Keep bounds aligned with the Go SDK and gateway.
const MAX_PENDING_CHUNKS = 128;
const MAX_PENDING_BYTES = 1 << 20;
const MAX_PLAYBACK_GAPS = 128;
type Gap = { fromSeq: bigint; throughSeq: bigint };

/** Tracks per-generation audio chunk ordering, contiguous received prefix, and host playback evidence. */
export class Playback {
  nextChunk = 1n;
  received = 0n;
  played?: bigint;
  maxChunk = 0n;
  maxSample = 0n;
  textChunk = 0n;
  done?: CallResponseDone;
  settled = false;
  dirty = false;
  ackSeq = 0n;
  cancel?: StreamCancelled;
  cancelAt?: number;
  stopElapsedUs?: bigint;
  #continuous = true;
  readonly #pending = new Map<bigint, CallOutputAudio>();
  #gaps: Gap[] = [];
  #gapsIncomplete = false;
  #pendingBytes = 0;

  constructor(readonly generation: bigint) {}

  accept(audio: CallOutputAudio): CallOutputAudio[] | undefined {
    const { chunkSeq, startSample, endSample, pcm } = audio;
    if (
      this.done ||
      this.settled ||
      this.cancel ||
      chunkSeq < this.nextChunk ||
      this.#pending.has(chunkSeq) ||
      endSample <= startSample ||
      (endSample - startSample) * 2n !== BigInt(pcm.byteLength)
    )
      return;
    this.#pending.set(chunkSeq, audio);
    this.#pendingBytes += pcm.byteLength;
    if (chunkSeq > this.maxChunk) this.maxChunk = chunkSeq;
    if (endSample > this.maxSample) this.maxSample = endSample;
    const ready: CallOutputAudio[] = [];
    for (let chunk = this.#pending.get(this.nextChunk); chunk; chunk = this.#pending.get(this.nextChunk)) {
      this.#pending.delete(this.nextChunk++);
      this.#pendingBytes -= chunk.pcm.byteLength;
      this.#continuous &&= chunk.startSample === this.received;
      if (this.#continuous) this.received = chunk.endSample;
      ready.push(chunk);
    }
    if (this.#pending.size >= MAX_PENDING_CHUNKS || this.#pendingBytes >= MAX_PENDING_BYTES) ready.push(...this.releasePending());
    return ready;
  }

  finish(done: CallResponseDone): CallOutputAudio[] {
    this.done = done;
    return this.releasePending();
  }

  // Retain missing-chunk gap evidence after advancing past a hole; late chunks cannot back-fill and continuous watermark stops advancing.
  releasePending(): CallOutputAudio[] {
    if (!this.#pending.size) return [];
    const pending = this.#ordered();
    const snapshot = this.#snapshot(pending, this.maxChunk);
    this.#gaps = snapshot.gaps;
    this.#gapsIncomplete = snapshot.incomplete;
    this.#continuous = false;
    this.nextChunk = this.maxChunk + 1n;
    this.#pending.clear();
    this.#pendingBytes = 0;
    return pending;
  }

  get final(): boolean {
    const d = this.done;
    if (!this.settled || !d || d.totalChunks < this.maxChunk || d.totalSamples < this.maxSample) return false;
    const { gaps, incomplete } = this.#snapshot([], d.totalChunks);
    return !incomplete && (gaps.length > 0 || d.totalSamples === this.received);
  }

  missing(): Gap[] {
    return this.#snapshot(this.#ordered(), this.done?.totalChunks ?? this.maxChunk).gaps;
  }

  #snapshot(pending: CallOutputAudio[], total: bigint): { gaps: Gap[]; incomplete: boolean } {
    const gaps = this.#gaps.slice();
    if (this.#gapsIncomplete) return { gaps, incomplete: true };
    let next = this.nextChunk;
    for (const { chunkSeq } of pending) {
      if (next < chunkSeq) {
        if (gaps.length >= MAX_PLAYBACK_GAPS) return { gaps, incomplete: true };
        gaps.push({ fromSeq: next, throughSeq: chunkSeq - 1n });
      }
      next = chunkSeq + 1n;
    }
    if (next <= total) {
      if (gaps.length >= MAX_PLAYBACK_GAPS) return { gaps, incomplete: true };
      gaps.push({ fromSeq: next, throughSeq: total });
    }
    return { gaps, incomplete: false };
  }

  #ordered(): CallOutputAudio[] {
    return [...this.#pending.values()].sort((a, b) => (a.chunkSeq < b.chunkSeq ? -1 : 1));
  }
}
