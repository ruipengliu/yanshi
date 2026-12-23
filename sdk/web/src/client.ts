// Session client for the Yanshi v2 WebSocket connection protocol (/v2/connect).
//
// Guarantees match sdk/nodesdk:
//   - Exponential-backoff reconnect with per-subscription seq resume (no gaps, no duplicates);
//   - Client-generated input_id retries automatically across disconnects;
//   - Callbacks fire serially in arrival order.

import { create, fromBinary, toBinary, type MessageInitShape } from "@bufbuild/protobuf";
import { timestampDate } from "@bufbuild/protobuf/wkt";
import type { ContentBlock, Event } from "./gen/yanshi/v2/event_pb.js";
import { ContentBlockSchema } from "./gen/yanshi/v2/event_pb.js";
import {
  CallAction,
  GatewayMessageSchema,
  NodeMessageSchema,
  type CallEvent,
  type CallOutputAudio,
  type CallResponseDone,
  type CallReady,
  type CallTask,
  type CallText,
  type ClientRequestSchema,
  type ClientResponse,
  type GatewayMessage,
  type LiveDelta,
  type NodeMessage,
  type Presence,
  StreamCancelledSchema,
  StreamFeaturesSchema,
  type StreamCancelled,
  type StreamFeatures,
} from "./gen/yanshi/v2/node_pb.js";

import { Playback, PLAYBACK_ACK_INTERVAL_MS } from "./playback.js";

export const VERSION = "0.2.0";

/** Minimal WebSocket subset supported by browsers and Node.js 22+. */
export interface WebSocketLike {
  binaryType: string;
  send(data: Uint8Array): void;
  close(code?: number, reason?: string): void;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onclose: ((ev: unknown) => void) | null;
  onerror: ((ev: unknown) => void) | null;
}

export type WebSocketFactory = (url: string) => WebSocketLike;

export interface ClientConfig {
  /** Gateway WebSocket URL, e.g. wss://example.com/v2/connect. */
  url: string;
  /** Persistent device ID (Hello.node_id) preserved across reloads for presence and notifications. */
  deviceId: string;
  /**
   * Returns a business-line-issued end-user token on each connect attempt.
   */
  tokenSource?: () => string | Promise<string>;
  /** Static token used only when tokenSource is omitted (development). */
  token?: string;
  businessLine?: string;
  endUser?: string;
  /** Human-readable device label, e.g. "Chrome on MacBook". */
  label?: string;
  /** Device kind, e.g. "browser". */
  kind?: string;
  hostApp?: string;
  /**
   * Push channel and device token (e.g. Web Push). When set, registers this device for notifications.
   * `pushToken` is invoked on each connect attempt; returning an empty string skips registration.
   */
  pushPlatform?: string;
  pushToken?: () => string | Promise<string>;
  /** Enable when the host player can report actual consumed source sample watermarks. */
  renderedSampleAck?: boolean;
  /** Custom WebSocket factory; defaults to the global WebSocket. */
  webSocket?: WebSocketFactory;
  /** Invoked after each successful handshake with the gateway-assigned label. */
  onConnected?: (label: string) => void;
  /** Invoked when the connection drops (reconnect runs automatically). */
  onDisconnected?: (reason: unknown) => void;
  /** Handles exceptions thrown by callbacks; defaults to rethrowing in a microtask. */
  onHandlerError?: (e: unknown) => void;
  /** Initial and maximum reconnect backoff in milliseconds (defaults: 500 and 30000). */
  minBackoffMs?: number;
  maxBackoffMs?: number;
}

/** Callbacks for a session subscription. Invoked serially in arrival order. */
export interface SessionHandler {
  onEvent(e: Event): void;
  /** Live streaming delta: `snapshot` replaces the draft; `end` clears the uncommitted draft (see Draft). */
  onDelta?(d: LiveDelta): void;
  /** Text stream cancellation signal; forwarded to Draft to clear matching generations. */
  onStreamCancelled?(cancel: StreamCancelled): void;
  /** Connected viewers for this session: emitted on subscribe and on every change. */
  onPresence?(p: Presence): void;
  /** Gateway closed the subscription: "not_found", "deleted", "limit", or "error". */
  onEnded?(reason: string): void;
}

/** Gateway rejected a request; `code` mirrors HTTP API status codes ("invalid", "not_found", "conflict", etc.). */
export class RequestError extends Error {
  constructor(
    readonly code: string,
    message: string,
    /** Reset timestamp when `code` is "quota_exceeded". */
    readonly retryAt?: Date,
  ) {
    super(`${code}: ${message}`);
    this.name = "RequestError";
  }
}

/**
 * Request was sent before the connection dropped, so its outcome is unknown.
 * Submissions with an input ID retry automatically across reconnects.
 */
export class DisconnectedError extends Error {
  constructor() {
    super("connection lost before response; outcome unknown");
    this.name = "DisconnectedError";
  }
}

/** Client has been stopped via `stop()`. */
export class StoppedError extends Error {
  constructor() {
    super("client stopped");
    this.name = "StoppedError";
  }
}

export interface RequestOptions {
  signal?: AbortSignal;
}

/** Outcome of submitting input to a session execution. */
export interface SubmitResult {
  execId: string;
  /** True when the input steered an active execution. */
  steered: boolean;
  /** True when an input with the same input ID was already accepted. */
  duplicate: boolean;
}

export type ContentBlockInit = MessageInitShape<typeof ContentBlockSchema>;
export type ClientRequestInit = MessageInitShape<typeof ClientRequestSchema>;

interface Subscriber {
  /** Last sequence number delivered to this subscriber so replays can be deduplicated. */
  after: bigint;
  handler: SessionHandler;
}

/**
 * Subscription state for a single session on this connection. At most one primary
 * subscriber (from `subscribe`) and any number of observers (from `_observe`) coexist;
 * the gateway holds a single subscription starting at the earliest `afterSeq`.
 */
interface Subscription {
  primary?: Subscriber;
  observers: Set<Subscriber>;
  /** Latest foreground focus flag reported by the primary subscriber (re-sent on reconnect; typing is transient). */
  focused: boolean;
}

function members(sub: Subscription): Subscriber[] {
  return sub.primary ? [sub.primary, ...sub.observers] : [...sub.observers];
}

function minAfter(sub: Subscription): bigint {
  let after: bigint | undefined;
  for (const s of members(sub)) if (after === undefined || s.after < after) after = s.after;
  return after ?? 0n;
}

interface Pending {
  resolve(r: ClientResponse): void;
  reject(e: unknown): void;
}

export class Client {
  readonly #cfg: ClientConfig;
  readonly #subs = new Map<string, Subscription>();
  readonly #pending = new Map<string, Pending>();
  // In-flight and active calls on this connection keyed by call_id.
  readonly #calls = new Map<string, Call>();
  // Requests awaiting connection readiness.
  #waiters: Array<{ resolve(): void; reject(e: unknown): void }> = [];
  #ws: WebSocketLike | null = null;
  // True after Welcome is received and requests/subscriptions may be sent.
  #ready = false;
  #features?: StreamFeatures;
  #started = false;
  #stopped = false;
  #nextId = 0;
  #wake: (() => void) | null = null;

  constructor(cfg: ClientConfig) {
    this.#cfg = cfg;
  }

  /** Starts connecting and reconnects automatically until `stop()` is called. */
  start(): void {
    if (this.#started) return;
    this.#started = true;
    void this.#loop();
  }

  /** Closes the connection and halts reconnects; pending requests reject with `StoppedError`. */
  stop(): void {
    this.#stopped = true;
    this.#ws?.close(1000, "client stopped");
    this.#wake?.();
    this.#failPending(new StoppedError());
    for (const w of this.#waiters) w.reject(new StoppedError());
    this.#waiters = [];
  }

  get connected(): boolean {
    return this.#ready;
  }

  async #loop(): Promise<void> {
    const min = this.#cfg.minBackoffMs ?? 500;
    const max = this.#cfg.maxBackoffMs ?? 30_000;
    let backoff = min;
    while (!this.#stopped) {
      let reason: unknown;
      try {
        if (await this.#connection()) backoff = min;
      } catch (e) {
        reason = e;
      }
      if (this.#stopped) return;
      this.#cfg.onDisconnected?.(reason);
      const delay = backoff + Math.random() * (backoff / 2);
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, delay);
        this.#wake = () => {
          clearTimeout(t);
          resolve();
        };
      });
      this.#wake = null;
      backoff = Math.min(backoff * 2, max);
    }
  }

  // Runs a single connection lifecycle until close; returns whether handshake succeeded.
  async #connection(): Promise<boolean> {
    const cfg = this.#cfg;
    const token = cfg.tokenSource ? await cfg.tokenSource() : (cfg.token ?? "");
    const pushToken = cfg.pushToken ? await cfg.pushToken() : "";
    if (this.#stopped) return false;
    const factory = cfg.webSocket ?? ((url: string) => new WebSocket(url) as unknown as WebSocketLike);
    const ws = factory(cfg.url);
    ws.binaryType = "arraybuffer";
    this.#ws = ws;
    let welcomed = false;
    const offer = create(StreamFeaturesSchema, { version: 1, receivedAck: true, renderedSampleAck: cfg.renderedSampleAck });
    try {
      await new Promise<void>((resolve, reject) => {
        ws.onopen = () => {
          const hello = create(NodeMessageSchema, {
            msg: {
              case: "hello",
              value: {
                nodeId: cfg.deviceId,
                token,
                businessLine: cfg.businessLine ?? "",
                endUser: cfg.endUser ?? "",
                label: cfg.label ?? "",
                kind: cfg.kind ?? "",
                hostApp: cfg.hostApp ?? "",
                sdkVersion: `web/${VERSION}`,
                clientOnly: true,
                pushPlatform: pushToken ? (cfg.pushPlatform ?? "") : "",
                pushToken,
                streamFeatures: offer,
              },
            },
          });
          try {
            ws.send(toBinary(NodeMessageSchema, hello));
          } catch (e) {
            reject(e);
          }
        };
        ws.onmessage = (ev) => {
          let m: GatewayMessage;
          try {
            m = decode(ev.data);
          } catch (e) {
            ws.close(1002, "bad frame");
            reject(e);
            return;
          }
          if (!welcomed) {
            if (m.msg.case !== "welcome") {
              ws.close(1002, "expected welcome");
              reject(new Error(`expected welcome, got ${m.msg.case}`));
              return;
            }
            welcomed = true;
            this.#features = intersectStreamFeatures(offer, m.msg.value.streamFeatures);
            try {
              this.#attach(ws);
            } catch (e) {
              ws.close(1011, "resubscribe failed");
              reject(e);
              return;
            }
            const label = m.msg.value.label;
            this.#call(() => cfg.onConnected?.(label));
            return;
          }
          this.#handle(m);
        };
        ws.onerror = () => {
          // Followed by onclose, which settles the promise.
        };
        ws.onclose = (ev) => {
          const code = (ev as { code?: number } | undefined)?.code;
          reject(new Error(`connection closed${code ? ` (${code})` : ""}`));
        };
      });
    } catch (e) {
      if (!welcomed) throw e;
    } finally {
      this.#detach(ws);
    }
    return welcomed;
  }

  // Invoked after Welcome: resubscribes all active sessions and releases queued requests.
  #attach(ws: WebSocketLike): void {
    for (const [sid, sub] of this.#subs) {
      ws.send(encode(subscribeMsg(sid, minAfter(sub))));
      if (sub.focused) ws.send(encode(activityMsg(sid, true, false)));
    }
    this.#ready = true;
    const waiters = this.#waiters;
    this.#waiters = [];
    for (const w of waiters) w.resolve();
  }

  // Invoked on disconnect: rejects pending requests with DisconnectedError and ends active calls.
  #detach(ws: WebSocketLike): void {
    if (this.#ws !== ws) return;
    ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
    this.#ws = null;
    this.#ready = false;
    this.#features = undefined;
    this.#failPending(new DisconnectedError());
    // Calls do not survive disconnects.
    for (const c of [...this.#calls.values()]) c._ended("disconnected");
  }

  #failPending(e: unknown): void {
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    for (const p of pending) p.reject(e);
  }

  #send(m: NodeMessage): void {
    if (this.#ready && this.#ws) this.#ws.send(encode(m));
  }

  // Invokes a user callback and routes thrown errors to onHandlerError without dropping the socket.
  #call(fn: () => void): void {
    try {
      fn();
    } catch (e) {
      const report = this.#cfg.onHandlerError;
      if (report) report(e);
      else
        queueMicrotask(() => {
          throw e;
        });
    }
  }

  #handle(m: GatewayMessage): void {
    switch (m.msg.case) {
      case "event": {
        const e = m.msg.value;
        // Deduplicate overlapping events from resubscriptions per subscriber.
        for (const s of this.#members(e.sessionId)) {
          if (e.seq <= s.after || !this.#has(e.sessionId, s)) continue;
          s.after = e.seq;
          this.#call(() => s.handler.onEvent(e));
        }
        return;
      }
      case "delta": {
        const d = m.msg.value;
        for (const s of this.#members(d.sessionId)) {
          if (s.handler.onDelta && this.#has(d.sessionId, s)) this.#call(() => s.handler.onDelta!(d));
        }
        return;
      }
      case "streamCancelled": {
        const cancel = m.msg.value;
        if (!this.#features || !cancel.streamId || cancel.generation === 0n) return;
        for (const c of this.#calls.values()) {
          if (c.streamId === cancel.streamId) {
            this.#call(() => c._cancel(cancel));
            return;
          }
        }
        for (const [id, sub] of [...this.#subs]) {
          for (const s of members(sub)) {
            if (this.#has(id, s)) this.#call(() => s.handler.onStreamCancelled?.(cancel));
          }
        }
        return;
      }
      case "presence": {
        const p = m.msg.value;
        for (const s of this.#members(p.sessionId)) {
          if (s.handler.onPresence && this.#has(p.sessionId, s)) this.#call(() => s.handler.onPresence!(p));
        }
        return;
      }
      case "subscriptionEnded": {
        const { sessionId, reason } = m.msg.value;
        const ended = this.#members(sessionId);
        this.#subs.delete(sessionId);
        for (const s of ended) if (s.handler.onEnded) this.#call(() => s.handler.onEnded!(reason));
        return;
      }
      case "callEvent": {
        const e = m.msg.value;
        const c = this.#calls.get(e.callId);
        if (c) this.#call(() => c._event(e));
        return;
      }
      case "response": {
        const r = m.msg.value;
        const p = this.#pending.get(r.requestId);
        this.#pending.delete(r.requestId);
        if (!p) return;
        if (r.error) {
          const at = r.error.retryAt ? timestampDate(r.error.retryAt) : undefined;
          p.reject(new RequestError(r.error.code, r.error.message, at));
        } else {
          p.resolve(r);
        }
        return;
      }
      default:
      // Node-role messages (Invoke, etc.) are never sent to client_only connections.
    }
  }

  /**
   * Subscribes to events with `seq > after` and subsequent live deltas for `sessionId`.
   * Automatically attaches once connected; calling again replaces the previous primary handler.
   */
  subscribe(sessionId: string, after: bigint, handler: SessionHandler): () => void {
    const s: Subscriber = { after, handler };
    const sub = this.#subscription(sessionId);
    sub.primary = s;
    this.#send(subscribeMsg(sessionId, minAfter(sub)));
    return () => {
      const cur = this.#subs.get(sessionId);
      if (cur?.primary !== s) return;
      cur.primary = undefined;
      this.#release(sessionId, cur);
    };
  }

  /**
   * @internal Registers an auxiliary observer subscription that coexists with the primary `subscribe` handler.
   */
  _observe(sessionId: string, after: bigint, handler: SessionHandler): () => void {
    const s: Subscriber = { after, handler };
    const sub = this.#subscription(sessionId);
    sub.observers.add(s);
    // Resubscribe from the minimum seq so the new observer catches up without dropping events.
    this.#send(subscribeMsg(sessionId, minAfter(sub)));
    return () => {
      const cur = this.#subs.get(sessionId);
      if (!cur?.observers.delete(s)) return;
      this.#release(sessionId, cur);
    };
  }

  #subscription(sessionId: string): Subscription {
    let sub = this.#subs.get(sessionId);
    if (!sub) {
      sub = { observers: new Set(), focused: false };
      this.#subs.set(sessionId, sub);
    }
    return sub;
  }

  #members(sessionId: string): Subscriber[] {
    const sub = this.#subs.get(sessionId);
    return sub ? members(sub) : [];
  }

  // Re-check membership because an earlier callback may have unsubscribed another listener.
  #has(sessionId: string, s: Subscriber): boolean {
    const sub = this.#subs.get(sessionId);
    return !!sub && (sub.primary === s || sub.observers.has(s));
  }

  // Unsubscribes when no listeners remain, or clears focus if only observers stay attached.
  #release(sessionId: string, sub: Subscription): void {
    if (!sub.primary && sub.observers.size === 0) {
      this.#subs.delete(sessionId);
      this.#send(create(NodeMessageSchema, { msg: { case: "unsubscribe", value: { sessionId } } }));
      return;
    }
    if (!sub.primary && sub.focused) {
      sub.focused = false;
      this.#send(activityMsg(sessionId, false, false));
    }
  }

  /**
   * Reports presence state for a subscribed session (`focused` suppresses push notifications;
   * `typing` expires server-side after 10 seconds). Ignored if not subscribed.
   */
  setActivity(sessionId: string, focused: boolean, typing = false): void {
    const sub = this.#subs.get(sessionId);
    if (!sub?.primary) return;
    sub.focused = focused;
    this.#send(activityMsg(sessionId, focused, typing));
  }

  /** Sends a client request and awaits its response, waiting for connection readiness if needed. */
  async request(req: ClientRequestInit, opts: RequestOptions = {}): Promise<ClientResponse> {
    const { signal } = opts;
    while (!this.#ready) {
      if (this.#stopped) throw new StoppedError();
      await abortable(new Promise<void>((resolve, reject) => this.#waiters.push({ resolve, reject })), signal);
    }
    // Do not send already-aborted requests so side-effecting ops (e.g. approvals) never fire.
    signal?.throwIfAborted();
    const requestId = `r${++this.#nextId}`;
    const msg = create(NodeMessageSchema, { msg: { case: "request", value: { ...req, requestId } } });
    const p = new Promise<ClientResponse>((resolve, reject) => this.#pending.set(requestId, { resolve, reject }));
    try {
      this.#ws!.send(encode(msg));
    } catch (e) {
      this.#pending.delete(requestId);
      throw e;
    }
    return abortable(p, signal, () => this.#pending.delete(requestId));
  }

  /**
   * Starts a full-duplex voice call inside `sessionId`, resolving once `CallReady` arrives.
   * Rejects with `RequestError` if the session is missing, unsupported, or over quota.
   */
  async startCall(sessionId: string, handler: CallHandler, opts: RequestOptions = {}): Promise<Call> {
    while (!this.#ready) {
      if (this.#stopped) throw new StoppedError();
      await abortable(new Promise<void>((resolve, reject) => this.#waiters.push({ resolve, reject })), opts.signal);
    }
    opts.signal?.throwIfAborted();
    const id = "call_" + newInputId().slice(3);
    const ws = this.#ws!;
    const c = new Call(
      id,
      sessionId,
      handler,
      (m) => {
        if (this.#ws === ws) ws.send(encode(m));
      },
      (fn) => this.#call(fn),
    );
    this.#calls.set(id, c);
    c._onEnd = () => this.#calls.delete(id);
    c._start(this.#features);
    return abortable(c._ready, opts.signal, () => c.hangup());
  }

  /**
   * Creates a session for the connected end user targeting `targetId`.
   * Leave `targetVersion` empty to follow the published rollout.
   * Uses a generated idempotency key by default so reconnects retry safely; pass `idempotencyKey: ""` to disable deduplication.
   */
  async createSession(targetId: string, targetVersion = "", opts?: RequestOptions & { idempotencyKey?: string }): Promise<string> {
    const idempotencyKey = opts?.idempotencyKey ?? newInputId();
    const r = await this.#requestWithRetry(
      { op: { case: "createSession", value: { targetId, targetVersion, idempotencyKey } } },
      idempotencyKey !== "",
      opts,
    );
    return r.sessionId;
  }

  /**
   * Submits input blocks to a session: steers the active execution if one is running, otherwise starts a new execution.
   * Generates a client-side `inputId` so reconnects retry idempotently.
   */
  submit(sessionId: string, input: ContentBlockInit[], opts?: RequestOptions): Promise<SubmitResult> {
    return this.submitInput(sessionId, input, newInputId(), opts);
  }

  /** Submits plain text with optional UI context metadata. */
  submitText(sessionId: string, s: string, opts?: RequestOptions & { uiContext?: UIContextInit }): Promise<SubmitResult> {
    const input: ContentBlockInit[] = [text(s)];
    if (opts?.uiContext) input.push(uiContext(opts.uiContext));
    return this.submit(sessionId, input, opts);
  }

  /**
   * Submits input blocks with a caller-supplied `inputId`.
   * Passing an empty `inputId` disables server-side deduplication and automatic reconnect retry.
   */
  async submitInput(sessionId: string, input: ContentBlockInit[], inputId: string, opts?: RequestOptions): Promise<SubmitResult> {
    const r = await this.#requestWithRetry({ op: { case: "submit", value: { sessionId, input, inputId } } }, inputId !== "", opts);
    return { execId: r.execId, steered: r.steered, duplicate: r.duplicate };
  }

  async #requestWithRetry(req: ClientRequestInit, idempotent: boolean, opts?: RequestOptions): Promise<ClientResponse> {
    for (;;) {
      try {
        return await this.request(req, opts);
      } catch (e) {
        if (e instanceof DisconnectedError && idempotent) continue;
        throw e;
      }
    }
  }

  /** Requests interruption of the active execution `execId`. */
  async interrupt(sessionId: string, execId: string, opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "interrupt", value: { sessionId, execId } } }, opts);
  }

  /** Approves or denies a pending effect approval request identified by `effectId`. */
  async decide(sessionId: string, effectId: string, approve: boolean, opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "decide", value: { sessionId, effectId, approve } } }, opts);
  }

  /**
   * Responds to an open opaque interaction identified by `interactionId`.
   * `payloadJson` may be UTF-8 JSON bytes or a JSON string.
   */
  async respondInteraction(
    sessionId: string,
    interactionId: string,
    responseId: string,
    payloadJson: Uint8Array | string = new Uint8Array(),
    opts?: RequestOptions,
  ): Promise<void> {
    const bytes = typeof payloadJson === "string" ? new TextEncoder().encode(payloadJson) : payloadJson;
    await this.request({ op: { case: "respondInteraction", value: { sessionId, interactionId, responseId, payloadJson: bytes } } }, opts);
  }

  /** Requests cancellation of an unsettled effect identified by `effectId`. */
  async cancelEffect(sessionId: string, effectId: string, opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "cancelEffect", value: { sessionId, effectId } } }, opts);
  }

  /** Closes the session with an optional reason. */
  async closeSession(sessionId: string, reason = "", opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "close", value: { sessionId, reason } } }, opts);
  }
}

export interface UIContextInit {
  /** Screen name in the host application (<= 100 chars). */
  screen?: string;
  /** Business object or URI associated with the screen (<= 500 chars). */
  ref?: string;
  /** Currently selected text (<= 2000 chars). */
  selection?: string;
  /** Relevant visible screen content (<= 8000 chars). */
  content?: string;
}

/** Creates a plain-text content block. */
export function text(s: string): ContentBlockInit {
  return { kind: { case: "text", value: { text: s } } };
}

/**
 * Creates a UI context content block submitted alongside user input.
 * At most one UI context block is allowed per input and cannot be the sole block.
 */
export function uiContext(c: UIContextInit): ContentBlockInit {
  return { kind: { case: "uiContext", value: c } };
}

/** Generates a random client-side input ID. */
export function newInputId(): string {
  const b = new Uint8Array(16);
  globalThis.crypto.getRandomValues(b);
  return "in_" + Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

/** Concatenates all plain text from a list of content blocks. */
export function textOf(blocks: readonly ContentBlock[]): string {
  return blocks.map((b) => (b.kind.case === "text" ? b.kind.value.text : "")).join("");
}

function subscribeMsg(sessionId: string, afterSeq: bigint): NodeMessage {
  return create(NodeMessageSchema, { msg: { case: "subscribe", value: { sessionId, afterSeq } } });
}

function activityMsg(sessionId: string, focused: boolean, typing: boolean): NodeMessage {
  return create(NodeMessageSchema, { msg: { case: "activity", value: { sessionId, focused, typing } } });
}

function encode(m: NodeMessage): Uint8Array {
  return toBinary(NodeMessageSchema, m);
}

function decode(data: unknown): GatewayMessage {
  if (data instanceof ArrayBuffer) return fromBinary(GatewayMessageSchema, new Uint8Array(data));
  if (data instanceof Uint8Array) return fromBinary(GatewayMessageSchema, data);
  throw new Error("unexpected frame type");
}

function abortable<T>(p: Promise<T>, signal: AbortSignal | undefined, onAbort?: () => void): Promise<T> {
  if (!signal) return p;
  if (signal.aborted) {
    onAbort?.();
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const abort = () => {
      onAbort?.();
      reject(signal.reason);
    };
    signal.addEventListener("abort", abort, { once: true });
    p.then(
      (v) => {
        signal.removeEventListener("abort", abort);
        resolve(v);
      },
      (e) => {
        signal.removeEventListener("abort", abort);
        reject(e);
      },
    );
  });
}

export function intersectStreamFeatures(offer?: StreamFeatures, accepted?: StreamFeatures): StreamFeatures | undefined {
  if (!offer?.version || !accepted?.version) return undefined;
  return create(StreamFeaturesSchema, {
    version: Math.min(offer.version, accepted.version),
    receivedAck: offer.receivedAck && accepted.receivedAck,
    renderedSampleAck: offer.renderedSampleAck && accepted.renderedSampleAck,
  });
}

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
