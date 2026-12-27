// Session client for the Yanshi v2 WebSocket connection protocol (/v2/connect).
//
// Guarantees match sdk/nodesdk:
//   - Exponential-backoff reconnect with per-subscription seq resume (no gaps, no duplicates);
//   - Client-generated input_id retries automatically across disconnects;
//   - Callbacks fire serially in arrival order.

import { create, toBinary } from "@bufbuild/protobuf";
import { timestampDate } from "@bufbuild/protobuf/wkt";
import type { Event } from "./gen/yanshi/v2/event_pb.js";
import {
  NodeMessageSchema,
  StreamFeaturesSchema,
  type ClientResponse,
  type GatewayMessage,
  type LiveDelta,
  type NodeMessage,
  type Presence,
  type StreamCancelled,
  type StreamFeatures,
} from "./gen/yanshi/v2/node_pb.js";

import { Call, type CallHandler } from "./call.js";
import {
  abortable,
  activityMsg,
  decode,
  encode,
  members,
  minAfter,
  subscribeMsg,
  type Pending,
  type Subscriber,
  type Subscription,
} from "./transport.js";
import {
  DisconnectedError,
  intersectStreamFeatures,
  newInputId,
  RequestError,
  StoppedError,
  text,
  uiContext,
  VERSION,
  type ClientConfig,
  type ClientRequestInit,
  type ContentBlockInit,
  type RequestOptions,
  type SessionHandler,
  type SubmitResult,
  type UIContextInit,
  type WebSocketFactory,
  type WebSocketLike,
} from "./types.js";

export * from "./types.js";
export * from "./call.js";

export class Client {
  readonly #cfg: ClientConfig;
  readonly #subs = new Map<string, Subscription>();
  readonly #pending = new Map<string, Pending>();
  // In-flight and active calls on this connection keyed by call_id.
  readonly #calls = new Map<string, Call>();
  // Requests awaiting connection readiness.
  readonly #waiters = new Set<{ resolve(): void; reject(e: unknown): void }>();
  #ws: WebSocketLike | null = null;
  // True after Welcome is received and requests/subscriptions may be sent.
  #ready = false;
  #features?: StreamFeatures;
  #started = false;
  #stopped = false;
  #nextId = 0;
  #wake: (() => void) | null = null;
  #abortConnection: (() => void) | null = null;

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
    if (this.#stopped) return;
    this.#stopped = true;
    this.#wake?.();
    this.#abortConnection?.();
    this.#failPending(new StoppedError());
    for (const w of this.#waiters) w.reject(new StoppedError());
    this.#waiters.clear();
    // 浏览器的关闭事件可能延后，先同步终止本地收发和通话。
    const ws = this.#ws;
    if (ws) {
      this.#detach(ws);
      ws.close(1000, "client stopped");
    }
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
      this.#call(() => this.#cfg.onDisconnected?.(reason));
      if (this.#stopped) return;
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
    let token = cfg.token ?? "";
    let pushToken = "";
    try {
      if (cfg.tokenSource) {
        token = await cfg.tokenSource();
        if (!token.trim()) throw new Error("missing credentials");
      }
      if (!this.#stopped && cfg.pushToken) pushToken = await cfg.pushToken();
    } catch {
      throw new Error("connection credentials unavailable");
    }
    if (this.#stopped) return false;
    const factory = cfg.webSocket ?? ((url: string) => new WebSocket(url) as unknown as WebSocketLike);
    const ws = factory(cfg.url);
    ws.binaryType = "arraybuffer";
    this.#ws = ws;
    let welcomed = false;
    const handshakeTimeoutMs = cfg.handshakeTimeoutMs ?? 10_000;
    let handshakeTimer: ReturnType<typeof setTimeout> | undefined;
    const clearHandshakeTimer = () => {
      if (handshakeTimer !== undefined) {
        clearTimeout(handshakeTimer);
        handshakeTimer = undefined;
      }
    };
    const offer = create(StreamFeaturesSchema, { version: 1, receivedAck: true, renderedSampleAck: cfg.renderedSampleAck });
    try {
      await new Promise<void>((_, reject) => {
        this.#abortConnection = () => reject(new StoppedError());
        const fail = (err: unknown) => {
          clearHandshakeTimer();
          reject(err);
          this.#detach(ws);
          // 浏览器发起的关闭只能使用 1000 或 3000 到 4999。
          ws.close(4002, "connection failed");
        };
        if (handshakeTimeoutMs > 0) {
          handshakeTimer = setTimeout(() => fail(new Error("handshake timeout")), handshakeTimeoutMs);
        }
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
            fail(e);
          }
        };
        ws.onmessage = (ev) => {
          let m: GatewayMessage;
          try {
            m = decode(ev.data);
          } catch {
            fail(new Error("invalid gateway frame"));
            return;
          }
          if (!welcomed) {
            clearHandshakeTimer();
            if (m.msg.case !== "welcome") {
              fail(new Error("expected welcome"));
              return;
            }
            welcomed = true;
            this.#features = intersectStreamFeatures(offer, m.msg.value.streamFeatures);
            try {
              this.#attach(ws);
            } catch (e) {
              fail(e);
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
          clearHandshakeTimer();
          const code = (ev as { code?: number } | undefined)?.code;
          reject(new Error(`connection closed${code ? ` (${code})` : ""}`));
        };
      });
    } catch (e) {
      if (!welcomed) throw e;
    } finally {
      clearHandshakeTimer();
      this.#abortConnection = null;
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
    for (const w of this.#waiters) w.resolve();
    this.#waiters.clear();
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

  #waitForConnection(signal?: AbortSignal): Promise<void> {
    if (this.#stopped) throw new StoppedError();
    signal?.throwIfAborted();
    return new Promise<void>((resolve, reject) => {
      const abort = () => {
        this.#waiters.delete(waiter);
        reject(signal?.reason);
      };
      const waiter = {
        resolve: () => {
          signal?.removeEventListener("abort", abort);
          resolve();
        },
        reject: (err: unknown) => {
          signal?.removeEventListener("abort", abort);
          reject(err);
        },
      };
      this.#waiters.add(waiter);
      signal?.addEventListener("abort", abort, { once: true });
    });
  }

  /** Sends a client request and awaits its response, waiting for connection readiness if needed. */
  async request(req: ClientRequestInit, opts: RequestOptions = {}): Promise<ClientResponse> {
    const { signal } = opts;
    while (!this.#ready) await this.#waitForConnection(signal);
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
    while (!this.#ready) await this.#waitForConnection(opts.signal);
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
