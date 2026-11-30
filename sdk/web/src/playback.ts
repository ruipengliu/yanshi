import type { CallOutputAudio, CallResponseDone, StreamCancelled } from "./gen/yanshi/v1/node_pb.js";

/** ACK 是累计快照，周期须短于网关的默认 300 ms 聚合窗口。 */
export const PLAYBACK_ACK_INTERVAL_MS = 100;

/** 同一代次的音频片序、接收前缀和宿主消费证据。 */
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
  #gaps?: { fromSeq: bigint; throughSeq: bigint }[];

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
    if (chunkSeq > this.maxChunk) this.maxChunk = chunkSeq;
    if (endSample > this.maxSample) this.maxSample = endSample;
    const ready: CallOutputAudio[] = [];
    for (let chunk = this.#pending.get(this.nextChunk); chunk; chunk = this.#pending.get(this.nextChunk)) {
      this.#pending.delete(this.nextChunk++);
      this.#continuous &&= chunk.startSample === this.received;
      if (this.#continuous) this.received = chunk.endSample;
      ready.push(chunk);
    }
    return ready;
  }

  finish(done: CallResponseDone): CallOutputAudio[] {
    this.done = done;
    const pending = this.#ordered();
    this.abandonPending();
    return pending;
  }

  abandonPending(): void {
    this.#gaps ??= this.missing();
    this.#pending.clear();
  }

  get final(): boolean {
    const d = this.done;
    return (
      this.settled &&
      !!d &&
      d.totalChunks >= this.maxChunk &&
      d.totalSamples >= this.maxSample &&
      (this.missing().length > 0 || d.totalSamples === this.received)
    );
  }

  missing(): { fromSeq: bigint; throughSeq: bigint }[] {
    if (this.#gaps) return this.#gaps;
    const gaps = [];
    let next = this.nextChunk;
    for (const { chunkSeq } of this.#ordered()) {
      if (next < chunkSeq) gaps.push({ fromSeq: next, throughSeq: chunkSeq - 1n });
      next = chunkSeq + 1n;
    }
    const total = this.done?.totalChunks ?? this.maxChunk;
    if (next <= total) gaps.push({ fromSeq: next, throughSeq: total });
    return gaps;
  }

  #ordered(): CallOutputAudio[] {
    return [...this.#pending.values()].sort((a, b) => (a.chunkSeq < b.chunkSeq ? -1 : 1));
  }
}
