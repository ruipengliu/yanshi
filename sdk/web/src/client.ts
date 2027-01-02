// Session client for the Yanshi v1 WebSocket connection protocol (/v1/connect).

import { create, toBinary } from "@bufbuild/protobuf";
import { queryInputStatus } from "./input-status.js";
import type { InputStatusResponse } from "./gen/yanshi/v1/control_pb.js";
import { timestampDate } from "@bufbuild/protobuf/wkt";
import { NodeMessageSchema, type ClientResponse, type GatewayMessage, type NodeMessage } from "./gen/yanshi/v1/node_pb.js";

import {
  abortable,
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
  type WebSocketLike,
} from "./types.js";

export * from "./types.js";

export class Client {
  readonly #cfg: ClientConfig;
  readonly #subs = new Map<string, Subscription>();
  readonly #pending = new Map<string, Pending>();
  readonly #waiters = new Set<{ resolve(): void; reject(e: unknown): void }>();
  #ws: WebSocketLike | null = null;
  #ready = false;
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

  async #token(): Promise<string> {
    const cfg = this.#cfg;
    let token = cfg.token ?? "";
    try {
      if (cfg.tokenSource) {
        token = await cfg.tokenSource();
        if (!token.trim()) throw new Error("missing credentials");
      }
    } catch {
      throw new Error("connection credentials unavailable");
    }
    return token;
  }

  async #connection(): Promise<boolean> {
    const cfg = this.#cfg;
    const token = await this.#token();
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
    try {
      await new Promise<void>((_, reject) => {
        this.#abortConnection = () => reject(new StoppedError());
        const fail = (err: unknown) => {
          clearHandshakeTimer();
          reject(err);
          this.#detach(ws);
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
        ws.onerror = () => {};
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

  #attach(ws: WebSocketLike): void {
    for (const [sid, sub] of this.#subs) {
      ws.send(encode(subscribeMsg(sid, minAfter(sub))));
    }
    this.#ready = true;
    for (const w of this.#waiters) w.resolve();
    this.#waiters.clear();
  }

  #detach(ws: WebSocketLike): void {
    if (this.#ws !== ws) return;
    ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
    this.#ws = null;
    this.#ready = false;
    this.#failPending(new DisconnectedError());
  }

  #failPending(e: unknown): void {
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    for (const p of pending) p.reject(e);
  }

  #send(m: NodeMessage): void {
    if (this.#ready && this.#ws) this.#ws.send(encode(m));
  }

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
        if (!cancel.streamId || cancel.generation === 0n) return;
        for (const [id, sub] of [...this.#subs]) {
          for (const s of members(sub)) {
            if (this.#has(id, s)) this.#call(() => s.handler.onStreamCancelled?.(cancel));
          }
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
      case "response": {
        const r = m.msg.value;
        const p = this.#pending.get(r.requestId);
        this.#pending.delete(r.requestId);
        if (!p) return;
        if (r.error) {
          const at = r.error.retryAt ? timestampDate(r.error.retryAt) : undefined;
          p.reject(new RequestError(r.error.code, "gateway rejected request", at));
        } else {
          p.resolve(r);
        }
        return;
      }
      default:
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

  /** @internal Registers an auxiliary observer subscription that coexists with the primary `subscribe` handler. */
  _observe(sessionId: string, after: bigint, handler: SessionHandler): () => void {
    const s: Subscriber = { after, handler };
    const sub = this.#subscription(sessionId);
    sub.observers.add(s);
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
      sub = { observers: new Set() };
      this.#subs.set(sessionId, sub);
    }
    return sub;
  }

  #members(sessionId: string): Subscriber[] {
    const sub = this.#subs.get(sessionId);
    return sub ? members(sub) : [];
  }

  #has(sessionId: string, s: Subscriber): boolean {
    const sub = this.#subs.get(sessionId);
    return !!sub && (sub.primary === s || sub.observers.has(s));
  }

  #release(sessionId: string, sub: Subscription): void {
    if (!sub.primary && sub.observers.size === 0) {
      this.#subs.delete(sessionId);
      this.#send(create(NodeMessageSchema, { msg: { case: "unsubscribe", value: { sessionId } } }));
    }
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

  async createSession(targetId: string, targetVersion = "", opts?: RequestOptions & { idempotencyKey?: string }): Promise<string> {
    const idempotencyKey = opts?.idempotencyKey ?? newInputId();
    const r = await this.#requestWithRetry(
      { op: { case: "createSession", value: { targetId, targetVersion, idempotencyKey } } },
      idempotencyKey !== "",
      opts,
    );
    return r.sessionId;
  }

  /** Query HTTP acceptance evidence even while the socket is disconnected. A miss is scoped to asOfSeq. */
  async getInputStatus(sessionId: string, inputId: string, opts?: RequestOptions): Promise<InputStatusResponse> {
    opts?.signal?.throwIfAborted();
    return queryInputStatus(this.#cfg, sessionId, inputId, await this.#token(), opts?.signal);
  }

  /** Pass a saved inputId to recover across separate calls. Automatic retries reuse one key. */
  submit(sessionId: string, input: ContentBlockInit[], opts?: RequestOptions & { inputId?: string }): Promise<SubmitResult> {
    if (opts?.inputId === "") return Promise.reject(new Error("inputId is required"));
    return this.submitInput(sessionId, input, opts?.inputId ?? newInputId(), opts);
  }

  submitText(sessionId: string, s: string, opts?: RequestOptions & { uiContext?: UIContextInit; inputId?: string }): Promise<SubmitResult> {
    const input: ContentBlockInit[] = [text(s)];
    if (opts?.uiContext) input.push(uiContext(opts.uiContext));
    return this.submit(sessionId, input, opts);
  }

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

  async interrupt(sessionId: string, execId: string, opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "interrupt", value: { sessionId, execId } } }, opts);
  }

  async decide(sessionId: string, effectId: string, approve: boolean, opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "decide", value: { sessionId, effectId, approve } } }, opts);
  }

  /** Submit a JSON response. Pass the version from EffectDispatched.interaction for versioned interactions. */
  async respondInteraction(
    sessionId: string,
    interactionId: string,
    responseId: string,
    payloadJson: Uint8Array | string = "null",
    opts?: RequestOptions & { version?: bigint; dataLabels?: string[] },
  ): Promise<void> {
    const bytes = typeof payloadJson === "string" ? new TextEncoder().encode(payloadJson) : payloadJson;
    const value = {
      sessionId,
      interactionId,
      responseId,
      payloadJson: bytes,
      version: opts?.version ?? 1n,
      dataLabels: opts?.dataLabels ?? [],
    };
    await this.request({ op: { case: "respondInteraction", value } }, opts);
  }

  async cancelEffect(sessionId: string, effectId: string, opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "cancelEffect", value: { sessionId, effectId } } }, opts);
  }

  async closeSession(sessionId: string, reason = "", opts?: RequestOptions): Promise<void> {
    await this.request({ op: { case: "close", value: { sessionId, reason } } }, opts);
  }
}
