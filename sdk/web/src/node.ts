// TypeScript device node SDK for Yanshi v1 WebSocket (/v1/connect) protocol.
//
// Exposes local capabilities to a Yanshi gateway with:
// - call_id-deduplicated execution backed by a pluggable NodeLedger;
// - cooperative cancellation via AbortSignal on GatewayMessage.cancel;
// - ForgetSession / ForgetSessionAck compliance for session erasure;
// - optional Fail-Closed controlled dispatch verification using ProofGuard + WebSocket online execution check.

import { create, fromJson, toJson, type JsonValue } from "@bufbuild/protobuf";
import {
  AdapterCapabilitySpecSchema,
  ControlledDispatchSchema,
  ExecutionCheckRequestSchema,
  ExecutionCheckResponseSchema,
  IdempotencyMode,
  type AdapterCapabilitySpec,
  type ControlledDispatch,
  type ExecutionCheckResponse as ProtoExecutionCheckResponse,
} from "./gen/yanshi/v1/adapter_pb.js";
import { ContentBlockSchema, OutcomeKnowledge, TextSchema, type ContentBlock } from "./gen/yanshi/v1/event_pb.js";
import {
  CapabilitySpecSchema,
  DispatchFeaturesSchema,
  DispatchReceiptBindingSchema,
  ForgetSessionAckSchema,
  HelloSchema,
  InvokeResultSchema,
  NodeMessageSchema,
  Risk,
  type CapabilitySpec,
  type DispatchInvoke,
  type ForgetSession,
  type GatewayMessage,
  type InvokeResult,
  type NodeMessage,
} from "./gen/yanshi/v1/node_pb.js";
import {
  normalizeExecutionCheckResponse,
  type ExecutionCheckRequest,
  type ExecutionCheckResponse,
  type ExecutionChecker,
  type JwksDocument,
  type ReceiptDeduper,
} from "./adapter_common.js";
import { computeDigestBinding } from "./adapter_digest.js";
import { JwksVerifier } from "./adapter_jwks.js";
import { ProofGuard } from "./adapter_proof.js";
import { decode, encode } from "./transport.js";

export const NODE_SDK_VERSION = "0.2.0";
export const DEFAULT_NODE_LEDGER_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;

/** Sentinel error indicating the capability failed before causing external side effects. */
export class NodeFailedConfirmedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NodeFailedConfirmedError";
  }
}

export interface NodeInvocationContext {
  callId: string;
  sessionId: string;
  execId: string;
  capability: string;
  deadlineMs?: number;
  signal: AbortSignal;
}

export interface NodeHandlerResult {
  content: ContentBlock[];
  isError?: boolean;
  outcomeKnowledge?: OutcomeKnowledge;
}

export type NodeCapabilityHandler = (
  paramsJson: string,
  ctx: NodeInvocationContext,
) => Promise<NodeHandlerResult | string> | NodeHandlerResult | string;

export interface NodeCapabilityInput {
  name: string;
  description?: string;
  paramsSchemaJson?: Uint8Array | string;
  idempotent?: boolean;
  risk?: Risk;
  timeoutSeconds?: number;
  effectSpec?: AdapterCapabilitySpec;
  approvalParams?: string[];
  optionalApprovalParams?: string[];
  readOnly?: boolean;
  handler: NodeCapabilityHandler;
}

export type NodeLedgerState = "new" | "started" | "done";

export interface NodeLedgerRecord {
  state: NodeLedgerState;
  sessionId: string;
  updatedAtMs: number;
  firstStartedAtMs?: number;
  effectId?: string;
  dispatchEpoch?: bigint;
  deliveryNo?: bigint;
  executionJti?: string;
  approvalJti?: string;
  commandBindingSha256?: string;
  result?: InvokeResult;
}

/** Durable per-call_id execution ledger preventing duplicate side effects across reconnects. */
export interface NodeLedger {
  get(callId: string): Promise<NodeLedgerRecord | undefined> | NodeLedgerRecord | undefined;
  claimStarted(
    callId: string,
    record: NodeLedgerRecord,
  ): Promise<{ claimed: boolean; existing?: NodeLedgerRecord }> | { claimed: boolean; existing?: NodeLedgerRecord };
  completeStarted(callId: string, record: NodeLedgerRecord): Promise<void> | void;
  put(callId: string, record: NodeLedgerRecord): Promise<void> | void;
  forget(sessionId: string): Promise<void> | void;
  prune(beforeMs: number): Promise<void> | void;
}

/** In-memory NodeLedger suitable for development, tests, and ephemeral workers. */
export class MemoryNodeLedger implements NodeLedger {
  readonly #records = new Map<string, NodeLedgerRecord>();

  get(callId: string): NodeLedgerRecord | undefined {
    const rec = this.#records.get(callId);
    return rec ? { ...rec } : undefined;
  }

  claimStarted(callId: string, record: NodeLedgerRecord): { claimed: boolean; existing?: NodeLedgerRecord } {
    const existing = this.#records.get(callId);
    if (existing) {
      if (existing.state === "done") {
        return { claimed: false, existing: { ...existing } };
      }
      if (existing.state === "started") {
        const sameBinding =
          existing.sessionId === record.sessionId &&
          (existing.effectId ?? "") === (record.effectId ?? "") &&
          (existing.commandBindingSha256 ?? "") === (record.commandBindingSha256 ?? "");
        const prevEpoch = existing.dispatchEpoch ?? 0n;
        const nextEpoch = record.dispatchEpoch ?? 0n;
        const prevDelivery = existing.deliveryNo ?? 0n;
        const nextDelivery = record.deliveryNo ?? 0n;
        const monotonic =
          nextEpoch > prevEpoch || (nextEpoch === prevEpoch && nextDelivery > prevDelivery) || (prevEpoch === 0n && nextEpoch === 0n);
        if (!sameBinding || !monotonic) {
          return { claimed: false, existing: { ...existing } };
        }
        const next: NodeLedgerRecord = { ...record, firstStartedAtMs: existing.firstStartedAtMs ?? record.firstStartedAtMs };
        this.#records.set(callId, next);
        return { claimed: true, existing: { ...existing } };
      }
    }
    this.#records.set(callId, { ...record });
    return { claimed: true };
  }

  completeStarted(callId: string, record: NodeLedgerRecord): void {
    const existing = this.#records.get(callId);
    if (existing && existing.state === "started") {
      const sameOwner =
        existing.sessionId === record.sessionId &&
        (existing.effectId ?? "") === (record.effectId ?? "") &&
        (existing.dispatchEpoch ?? 0n) === (record.dispatchEpoch ?? 0n) &&
        (existing.deliveryNo ?? 0n) === (record.deliveryNo ?? 0n) &&
        (existing.commandBindingSha256 ?? "") === (record.commandBindingSha256 ?? "");
      if (!sameOwner) {
        throw new Error("node ledger claim lost");
      }
    } else if (existing && existing.state === "done") {
      throw new Error("node ledger claim lost");
    }
    this.#records.set(callId, { ...record });
  }

  put(callId: string, record: NodeLedgerRecord): void {
    this.#records.set(callId, { ...record });
  }

  forget(sessionId: string): void {
    for (const [callId, rec] of this.#records) {
      if (rec.sessionId === sessionId) this.#records.delete(callId);
    }
  }

  prune(beforeMs: number): void {
    for (const [callId, rec] of this.#records) {
      if (rec.updatedAtMs < beforeMs) this.#records.delete(callId);
    }
  }
}

export interface NodeControlledOptions {
  /** Trust domain; defaults to the configured businessLine. */
  domain?: string;
  /** Expected proof audience; defaults to "node". */
  audience?: string;
  /** Expected receiver node ID; defaults to the configured nodeId. */
  nodeId?: string;
  policyVersion?: string;
  /** Pre-built JWKS verifier. Mutually exclusive with jwks / jwksUrl. */
  verifier?: JwksVerifier;
  /** Static JWKS document. */
  jwks?: JwksDocument;
  /** Remote JWKS URL (e.g. https://gateway/.well-known/yanshi-jwks.json). */
  jwksUrl?: string;
  fetch?: typeof globalThis.fetch;
  maxCheckWindowMs?: number;
  deduper?: ReceiptDeduper;
}

export interface NodeAgentOptions {
  /** Gateway WebSocket URL, e.g. ws://127.0.0.1:8080/v1/connect. */
  url: string;
  /** Stable device node identifier persisted across restarts. */
  nodeId: string;
  /** Static token or async provider invoked on each connection attempt. */
  token?: string | (() => Promise<string> | string);
  businessLine?: string;
  endUser?: string;
  label?: string;
  kind?: string;
  hostApp?: string;
  ledger?: NodeLedger;
  controlled?: NodeControlledOptions;
  capabilities?: NodeCapabilityInput[];
  /** Optional custom WebSocket constructor (defaults to globalThis.WebSocket). */
  webSocket?: typeof WebSocket;
  /** Clock override for deterministic testing. */
  nowMs?: () => number;
  /** Initial reconnect delay in milliseconds (default 500ms). */
  reconnectBaseMs?: number;
  /** Maximum reconnect delay in milliseconds (default 30000ms). */
  reconnectMaxMs?: number;
  onConnected?: (label: string) => void;
  onError?: (err: unknown) => void;
}

interface RegisteredCapability {
  spec: CapabilitySpec;
  handler: NodeCapabilityHandler;
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function toCapabilitySpec(cap: NodeCapabilityInput): CapabilitySpec {
  const schemaBytes =
    typeof cap.paramsSchemaJson === "string" ? textEncoder.encode(cap.paramsSchemaJson) : (cap.paramsSchemaJson ?? new Uint8Array());
  return create(CapabilitySpecSchema, {
    name: cap.name,
    description: cap.description ?? "",
    paramsSchemaJson: schemaBytes,
    idempotent: cap.idempotent ?? false,
    risk: cap.risk ?? Risk.LOW,
    timeoutSeconds: cap.timeoutSeconds ?? 0,
    effectSpec: cap.effectSpec,
    approvalParams: cap.approvalParams ?? [],
    optionalApprovalParams: cap.optionalApprovalParams ?? [],
    readOnly: cap.readOnly,
  });
}

function textResult(callId: string, text: string, isError: boolean, outcome?: OutcomeKnowledge): InvokeResult {
  return create(InvokeResultSchema, {
    callId,
    isError,
    outcomeKnowledge: outcome,
    content: [create(ContentBlockSchema, { kind: { case: "text", value: create(TextSchema, { text }) } })],
  });
}

async function sha256Hex(data: Uint8Array): Promise<string> {
  const copy = new Uint8Array(data.byteLength);
  copy.set(data);
  const digest = await globalThis.crypto.subtle.digest("SHA-256", copy);
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

async function controlledBindingSha256(d: ControlledDispatch): Promise<string> {
  const r = d.request;
  const c = d.command;
  const payload = JSON.stringify([
    r?.effectId ?? "",
    r?.paramsSha256 ?? "",
    c?.projectionSha256 ?? "",
    r?.capabilityId ?? "",
    r?.capabilityVersion ?? "",
    c?.operation ?? "",
    c?.recipient ?? "",
    c?.resource ?? "",
    c?.sessionId ?? "",
    c?.businessLine ?? "",
    c?.endUser ?? "",
    c?.execId ?? "",
    c?.adapterId ?? "",
    c?.receiverId ?? "",
    c?.canonicalizerVersion ?? "",
    c?.policyVersion ?? "",
  ]);
  return sha256Hex(textEncoder.encode(payload));
}

function timestampToMs(ts?: { seconds: bigint; nanos: number }): number | undefined {
  if (!ts) return undefined;
  return Number(ts.seconds) * 1000 + Math.floor(ts.nanos / 1_000_000);
}

/** Device node agent maintaining a persistent /v1/connect WebSocket session to a Yanshi gateway. */
export class NodeAgent {
  readonly #opts: NodeAgentOptions;
  readonly #ledger: NodeLedger;
  readonly #caps = new Map<string, RegisteredCapability>();
  readonly #inflight = new Map<string, { controller: AbortController; sessionId: string }>();
  readonly #forgotten = new Set<string>();
  readonly #nowMs: () => number;
  #ws?: WebSocket;
  #closed = false;
  #started = false;
  #reconnectTimer?: ReturnType<typeof setTimeout>;
  #connectedResolve?: () => void;
  #connectedPromise: Promise<void>;
  #checkWaiters = new Map<string, { resolve: (r: ExecutionCheckResponse) => void; reject: (e: unknown) => void }>();

  constructor(opts: NodeAgentOptions) {
    if (!opts.url) throw new Error("NodeAgent requires url");
    if (!opts.nodeId) throw new Error("NodeAgent requires nodeId");
    this.#opts = opts;
    this.#ledger = opts.ledger ?? new MemoryNodeLedger();
    this.#nowMs = opts.nowMs ?? (() => Date.now());
    this.#connectedPromise = new Promise<void>((resolve) => {
      this.#connectedResolve = resolve;
    });
    for (const cap of opts.capabilities ?? []) {
      this.register(cap);
    }
  }

  /** Registers a capability handler exposed by this device node. */
  register(cap: NodeCapabilityInput): this {
    if (!cap.name) throw new Error("capability name is required");
    this.#caps.set(cap.name, { spec: toCapabilitySpec(cap), handler: cap.handler });
    return this;
  }

  /** Starts the background connection loop. */
  start(): this {
    if (this.#started) return this;
    this.#started = true;
    this.#closed = false;
    void this.#connectLoop();
    return this;
  }

  /** Resolves once the node completes the Hello/Welcome handshake with the gateway. */
  waitConnected(): Promise<void> {
    return this.#connectedPromise;
  }

  /** Closes the active connection and cancels all in-flight invocations. */
  close(): void {
    this.#closed = true;
    if (this.#reconnectTimer !== undefined) {
      clearTimeout(this.#reconnectTimer);
      this.#reconnectTimer = undefined;
    }
    for (const entry of this.#inflight.values()) {
      entry.controller.abort(new Error("node agent closed"));
    }
    this.#inflight.clear();
    for (const waiter of this.#checkWaiters.values()) {
      waiter.reject(new Error("node agent closed"));
    }
    this.#checkWaiters.clear();
    const ws = this.#ws;
    this.#ws = undefined;
    if (ws && (ws.readyState === ws.OPEN || ws.readyState === ws.CONNECTING)) {
      ws.close();
    }
  }

  async #resolveToken(): Promise<string> {
    const t = this.#opts.token;
    if (typeof t === "function") return await t();
    return t ?? "";
  }

  async #resolveVerifier(expectedKeysetSha256?: string): Promise<JwksVerifier | undefined> {
    const ctrl = this.#opts.controlled;
    if (!ctrl) return undefined;
    let verifier: JwksVerifier;
    if (ctrl.verifier) {
      verifier = ctrl.verifier;
    } else if (ctrl.jwks) {
      verifier = await JwksVerifier.fromJwks(ctrl.jwks, this.#nowMs);
    } else if (ctrl.jwksUrl) {
      const fetchFn = ctrl.fetch ?? globalThis.fetch.bind(globalThis);
      const resp = await fetchFn(ctrl.jwksUrl, { method: "GET", redirect: "error" });
      if (!resp.ok) throw new Error(`JWKS fetch failed with HTTP ${resp.status}`);
      const raw = new Uint8Array(await resp.arrayBuffer());
      const doc = JSON.parse(textDecoder.decode(raw)) as JwksDocument;
      verifier = await JwksVerifier.fromJwks(doc, this.#nowMs);
    } else {
      throw new Error("controlled mode requires verifier, jwks, or jwksUrl");
    }
    if (expectedKeysetSha256 && verifier.keysetSha256 !== expectedKeysetSha256) {
      throw new Error("JWKS keyset_sha256 mismatch");
    }
    return verifier;
  }

  async #connectLoop(): Promise<void> {
    let backoff = this.#opts.reconnectBaseMs ?? 500;
    const maxBackoff = this.#opts.reconnectMaxMs ?? 30_000;
    while (!this.#closed) {
      let connected = false;
      try {
        connected = await this.#runSession();
      } catch (err) {
        if (!this.#closed) this.#opts.onError?.(err);
      }
      if (this.#closed) return;
      if (connected) backoff = this.#opts.reconnectBaseMs ?? 500;
      const jitter = Math.floor(Math.random() * Math.max(1, Math.floor(backoff / 2)));
      const waitMs = backoff + jitter;
      await new Promise<void>((resolve) => {
        this.#reconnectTimer = setTimeout(() => {
          this.#reconnectTimer = undefined;
          resolve();
        }, waitMs);
      });
      backoff = Math.min(backoff * 2, maxBackoff);
    }
  }

  async #runSession(): Promise<boolean> {
    const token = await this.#resolveToken();
    const WS = this.#opts.webSocket ?? globalThis.WebSocket;
    if (!WS) throw new Error("WebSocket is not available in this runtime");

    const ws = new WS(this.#opts.url);
    ws.binaryType = "arraybuffer";
    this.#ws = ws;

    await new Promise<void>((resolve, reject) => {
      const onOpen = () => {
        ws.removeEventListener("error", onErr);
        resolve();
      };
      const onErr = () => {
        ws.removeEventListener("open", onOpen);
        reject(new Error("websocket connection failed"));
      };
      ws.addEventListener("open", onOpen, { once: true });
      ws.addEventListener("error", onErr, { once: true });
    });

    const send = (msg: NodeMessage): void => {
      if (ws.readyState !== ws.OPEN) throw new Error("websocket not open");
      const raw = encode(msg);
      ws.send(new Uint8Array(raw));
    };

    const specs = Array.from(this.#caps.values(), (c) => c.spec);
    const controlledEnabled = this.#opts.controlled !== undefined;
    const hello = create(HelloSchema, {
      nodeId: this.#opts.nodeId,
      token,
      businessLine: this.#opts.businessLine ?? "",
      endUser: this.#opts.endUser ?? "",
      label: this.#opts.label ?? "",
      kind: this.#opts.kind ?? "web",
      hostApp: this.#opts.hostApp ?? "",
      sdkVersion: NODE_SDK_VERSION,
      capabilities: specs,
      dispatchFeatures: controlledEnabled
        ? create(DispatchFeaturesSchema, {
            supportedVersions: [1],
            approvalProof: true,
            executionProof: true,
            onlineExecutionCheck: true,
          })
        : undefined,
    });
    send(create(NodeMessageSchema, { msg: { case: "hello", value: hello } }));

    let welcomed = false;
    let proofGuard: ProofGuard | undefined;
    const checker: ExecutionChecker = {
      checkExecution: (req: ExecutionCheckRequest) => this.#sendExecutionCheck(send, req),
    };

    return await new Promise<boolean>((resolve, reject) => {
      const cleanup = () => {
        for (const waiter of this.#checkWaiters.values()) {
          waiter.reject(new Error("websocket disconnected"));
        }
        this.#checkWaiters.clear();
        if (this.#ws === ws) this.#ws = undefined;
      };

      ws.addEventListener("message", (ev: MessageEvent) => {
        void (async () => {
          let gm: GatewayMessage;
          try {
            const payload = ev.data instanceof Blob ? await ev.data.arrayBuffer() : ev.data;
            gm = decode(payload);
          } catch (err) {
            this.#opts.onError?.(err);
            ws.close();
            return;
          }

          if (!welcomed) {
            if (gm.msg.case !== "welcome") {
              ws.close();
              reject(new Error(`expected welcome message, got ${gm.msg.case ?? "empty"}`));
              return;
            }
            const welcome = gm.msg.value;
            if (controlledEnabled) {
              const sel = welcome.dispatchSelection;
              if (!sel || sel.version !== 1 || !sel.approvalProof || !sel.executionProof || !sel.onlineExecutionCheck) {
                ws.close();
                reject(new Error("gateway did not negotiate controlled dispatch v1"));
                return;
              }
              try {
                const verifier = await this.#resolveVerifier(sel.keysetSha256);
                if (!verifier) throw new Error("missing verifier");
                proofGuard = new ProofGuard(
                  verifier,
                  checker,
                  this.#nowMs,
                  this.#opts.controlled?.maxCheckWindowMs,
                  this.#opts.controlled?.deduper,
                );
              } catch (err) {
                ws.close();
                reject(err);
                return;
              }
            }
            welcomed = true;
            this.#opts.onConnected?.(welcome.label);
            this.#connectedResolve?.();
            return;
          }

          this.#handleGatewayMessage(gm, send, proofGuard);
        })();
      });

      ws.addEventListener("close", () => {
        cleanup();
        resolve(welcomed);
      });
      ws.addEventListener("error", () => {
        cleanup();
        if (!welcomed) reject(new Error("websocket error"));
        else resolve(true);
      });
    });
  }

  #sendExecutionCheck(send: (msg: NodeMessage) => void, req: ExecutionCheckRequest): Promise<ExecutionCheckResponse> {
    return new Promise<ExecutionCheckResponse>((resolve, reject) => {
      const protoReq = fromJson(ExecutionCheckRequestSchema, req as unknown as JsonValue, { ignoreUnknownFields: false });
      this.#checkWaiters.set(req.requestId, { resolve, reject });
      try {
        send(create(NodeMessageSchema, { msg: { case: "executionCheck", value: protoReq } }));
      } catch (err) {
        this.#checkWaiters.delete(req.requestId);
        reject(err);
      }
    });
  }

  #handleGatewayMessage(gm: GatewayMessage, send: (msg: NodeMessage) => void, proofGuard?: ProofGuard): void {
    switch (gm.msg.case) {
      case "executionChecked": {
        this.#resolveExecutionCheck(gm.msg.value);
        break;
      }
      case "cancel": {
        const entry = this.#inflight.get(gm.msg.value.callId);
        entry?.controller.abort(new Error("cancelled by gateway"));
        break;
      }
      case "forgetSession": {
        void this.#handleForgetSession(gm.msg.value, send);
        break;
      }
      case "invoke": {
        void this.#handleInvoke(gm.msg.value, send, proofGuard);
        break;
      }
      case "resultAck":
        break;
      default:
        break;
    }
  }

  #resolveExecutionCheck(resp: ProtoExecutionCheckResponse): void {
    const waiter = this.#checkWaiters.get(resp.requestId);
    if (!waiter) return;
    this.#checkWaiters.delete(resp.requestId);
    try {
      const obj = toJson(ExecutionCheckResponseSchema, resp);
      waiter.resolve(normalizeExecutionCheckResponse(obj));
    } catch (err) {
      waiter.reject(err);
    }
  }

  async #handleForgetSession(fs: ForgetSession, send: (msg: NodeMessage) => void): Promise<void> {
    if (!fs.callId || !fs.sessionId) return;
    this.#forgotten.add(fs.sessionId);
    for (const entry of this.#inflight.values()) {
      if (entry.sessionId === fs.sessionId) {
        entry.controller.abort(new Error("session forgotten"));
      }
    }
    try {
      await this.#ledger.forget(fs.sessionId);
      send(create(NodeMessageSchema, { msg: { case: "forgetAck", value: create(ForgetSessionAckSchema, { callId: fs.callId }) } }));
    } catch (err) {
      this.#opts.onError?.(err);
    }
  }

  async #handleInvoke(inv: DispatchInvoke, send: (msg: NodeMessage) => void, proofGuard?: ProofGuard): Promise<void> {
    if (!inv.callId) return;
    if (inv.dispatch) {
      if (!proofGuard) return;
      try {
        const res = await this.#executeControlled(inv, proofGuard);
        if (res) send(create(NodeMessageSchema, { msg: { case: "result", value: res } }));
      } catch (err) {
        this.#opts.onError?.(err);
      }
      return;
    }
    // Fail-Closed: controlled nodes reject unsigned legacy invocations.
    if (this.#opts.controlled) return;
    try {
      const res = await this.#executeUncontrolled(inv);
      if (res) send(create(NodeMessageSchema, { msg: { case: "result", value: res } }));
    } catch (err) {
      this.#opts.onError?.(err);
    }
  }

  async #executeUncontrolled(inv: DispatchInvoke): Promise<InvokeResult | undefined> {
    const callId = inv.callId;
    if (this.#forgotten.has(inv.sessionId)) {
      return textResult(callId, "the session has been deleted; the call was not executed", true, OutcomeKnowledge.FAILED_CONFIRMED);
    }
    if (this.#inflight.has(callId)) return undefined;

    const controller = new AbortController();
    this.#inflight.set(callId, { controller, sessionId: inv.sessionId });
    try {
      const existing = await this.#ledger.get(callId);
      if (existing?.state === "done" && existing.result) {
        return existing.result;
      }
      const cap = this.#caps.get(inv.capability);
      if (!cap) {
        const res = textResult(callId, `unknown capability: ${inv.capability}`, true, OutcomeKnowledge.FAILED_CONFIRMED);
        await this.#ledger.put(callId, { state: "done", sessionId: inv.sessionId, updatedAtMs: this.#nowMs(), result: res });
        return res;
      }
      const now = this.#nowMs();
      const deadlineMs = timestampToMs(inv.deadline);
      if (deadlineMs !== undefined && now >= deadlineMs) {
        const res = textResult(
          callId,
          existing?.state === "started"
            ? "outcome unknown: deadline exceeded after execution started; it was not retried"
            : "deadline exceeded before execution; the call was not executed",
          true,
          existing?.state === "started" ? OutcomeKnowledge.UNKNOWN : OutcomeKnowledge.FAILED_CONFIRMED,
        );
        await this.#ledger.put(callId, { state: "done", sessionId: inv.sessionId, updatedAtMs: now, result: res });
        return res;
      }
      if (existing?.state === "started" && !cap.spec.idempotent) {
        const res = textResult(callId, "outcome unknown: unsafe to retry a started call", true, OutcomeKnowledge.UNKNOWN);
        await this.#ledger.put(callId, { state: "done", sessionId: inv.sessionId, updatedAtMs: now, result: res });
        return res;
      }
      await this.#ledger.put(callId, {
        state: "started",
        sessionId: inv.sessionId,
        updatedAtMs: now,
        firstStartedAtMs: existing?.firstStartedAtMs ?? now,
      });
      const res = await this.#runHandler(cap.handler, inv, textDecoder.decode(inv.paramsJson), deadlineMs, controller.signal);
      if (res) {
        await this.#ledger.put(callId, { state: "done", sessionId: inv.sessionId, updatedAtMs: this.#nowMs(), result: res });
      }
      if (this.#forgotten.has(inv.sessionId)) {
        await this.#ledger.forget(inv.sessionId);
      }
      return res;
    } finally {
      this.#inflight.delete(callId);
    }
  }

  async #executeControlled(inv: DispatchInvoke, proofGuard: ProofGuard): Promise<InvokeResult | undefined> {
    const callId = inv.callId;
    const d = inv.dispatch;
    if (!d?.request || !d.command || !d.authorization) return undefined;
    const req = d.request;
    const cmd = d.command;
    if (this.#forgotten.has(cmd.sessionId)) return undefined;
    if (this.#inflight.has(callId)) return undefined;

    const controller = new AbortController();
    this.#inflight.set(callId, { controller, sessionId: cmd.sessionId });
    try {
      const binding = await controlledBindingSha256(d);
      const existing = await this.#ledger.get(callId);
      if (existing?.state === "done" && existing.result) {
        if (existing.sessionId !== cmd.sessionId || existing.effectId !== req.effectId || existing.commandBindingSha256 !== binding) {
          return undefined;
        }
        const dispatchObj = toJson(ControlledDispatchSchema, d) as Record<string, unknown>;
        const digests = await computeDigestBinding(dispatchObj.command as Record<string, unknown>, false, {
          sessionId: cmd.sessionId,
          effectId: req.effectId,
          capabilityId: req.capabilityId,
          recipient: cmd.recipient,
        });
        if (digests.paramsSha256 !== req.paramsSha256 || digests.projectionSha256 !== cmd.projectionSha256) {
          return undefined;
        }
        return existing.result;
      }

      const cap = this.#caps.get(cmd.operation);
      if (!cap || cmd.payload.case !== "json") return undefined;

      const ctrl = this.#opts.controlled!;
      const audience = ctrl.audience || "node";
      const adapterId = "node";
      const receiverId = ctrl.nodeId || this.#opts.nodeId;
      const domain = ctrl.domain || this.#opts.businessLine || "";
      const effSpec =
        cap.spec.effectSpec ??
        create(AdapterCapabilitySpecSchema, {
          capabilityId: req.capabilityId,
          capabilityVersion: req.capabilityVersion,
          canonicalizerVersion: cmd.canonicalizerVersion,
          idempotencyMode: cap.spec.idempotent ? IdempotencyMode.KEYED_RETRY : IdempotencyMode.NONE,
          idempotencyWindowSeconds: cap.spec.idempotent ? Math.floor(DEFAULT_NODE_LEDGER_RETENTION_MS / 1000) : 0,
        });

      const dispatchJson = toJson(ControlledDispatchSchema, d) as Record<string, unknown>;
      const decision = await proofGuard.authorizeControlled(dispatchJson, {
        domain,
        audience,
        adapterId,
        receiverId,
        expectedOperation: cap.spec.name,
        policyVersion: ctrl.policyVersion,
        requireApproval: cap.spec.risk !== Risk.LOW,
        requestId: globalThis.crypto.randomUUID(),
        spec: {
          capabilityId: effSpec.capabilityId,
          capabilityVersion: effSpec.capabilityVersion,
          canonicalizerVersion: effSpec.canonicalizerVersion,
          requiresPrepare: effSpec.requiresPrepare,
          idempotencyMode: effSpec.idempotencyMode,
        },
      });

      const now = this.#nowMs();
      const firstStartedAtMs = existing?.state === "started" ? (existing.firstStartedAtMs ?? now) : now;
      const startedRecord: NodeLedgerRecord = {
        state: "started",
        sessionId: cmd.sessionId,
        updatedAtMs: now,
        firstStartedAtMs,
        effectId: req.effectId,
        dispatchEpoch: req.dispatchEpoch,
        deliveryNo: req.deliveryNo,
        executionJti: decision.executionJti,
        approvalJti: decision.approvalJti,
        commandBindingSha256: binding,
      };
      const claim = await this.#ledger.claimStarted(callId, startedRecord);
      if (!claim.claimed) {
        return claim.existing?.state === "done" ? claim.existing.result : undefined;
      }

      const finish = async (res: InvokeResult): Promise<InvokeResult> => {
        res.dispatchBinding = create(DispatchReceiptBindingSchema, {
          effectId: req.effectId,
          dispatchEpoch: req.dispatchEpoch,
          deliveryNo: req.deliveryNo,
          paramsSha256: req.paramsSha256,
          executionJti: decision.executionJti,
        });
        await this.#ledger.completeStarted(callId, { ...startedRecord, state: "done", updatedAtMs: this.#nowMs(), result: res });
        if (this.#forgotten.has(cmd.sessionId)) {
          await this.#ledger.forget(cmd.sessionId);
        }
        return res;
      };

      const isRestart = existing?.state === "started" || claim.existing?.state === "started";
      const deadlineMs = timestampToMs(req.deadline);
      if (isRestart) {
        if (!cap.spec.idempotent || effSpec.idempotencyMode !== IdempotencyMode.KEYED_RETRY) {
          return finish(textResult(callId, "outcome unknown: unsafe to retry a started call", true, OutcomeKnowledge.UNKNOWN));
        }
        const retryUntil = firstStartedAtMs + effSpec.idempotencyWindowSeconds * 1000;
        if (now >= retryUntil || now >= decision.validUntilMs || (deadlineMs !== undefined && now >= deadlineMs)) {
          return finish(
            textResult(
              callId,
              "outcome unknown: deadline exceeded after execution started; it was not retried",
              true,
              OutcomeKnowledge.UNKNOWN,
            ),
          );
        }
      }

      if (this.#nowMs() >= decision.validUntilMs || (deadlineMs !== undefined && this.#nowMs() >= deadlineMs)) {
        return finish(
          textResult(callId, "deadline exceeded before execution; the call was not executed", true, OutcomeKnowledge.FAILED_CONFIRMED),
        );
      }

      const paramsJson = textDecoder.decode(cmd.payload.value.paramsJson);
      const res = await this.#runHandler(cap.handler, inv, paramsJson, deadlineMs, controller.signal);
      if (!res) return undefined;
      return finish(res);
    } finally {
      this.#inflight.delete(callId);
    }
  }

  async #runHandler(
    handler: NodeCapabilityHandler,
    inv: DispatchInvoke,
    paramsJson: string,
    deadlineMs: number | undefined,
    signal: AbortSignal,
  ): Promise<InvokeResult | undefined> {
    const ctx: NodeInvocationContext = {
      callId: inv.callId,
      sessionId: inv.dispatch?.command?.sessionId ?? inv.sessionId,
      execId: inv.dispatch?.command?.execId ?? inv.execId,
      capability: inv.dispatch?.command?.operation ?? inv.capability,
      deadlineMs,
      signal,
    };
    try {
      const out = await handler(paramsJson, ctx);
      if (signal.aborted) return undefined;
      if (typeof out === "string") {
        return textResult(inv.callId, out, false, OutcomeKnowledge.SUCCEEDED);
      }
      return create(InvokeResultSchema, {
        callId: inv.callId,
        content: out.content,
        isError: out.isError ?? false,
        outcomeKnowledge: out.outcomeKnowledge ?? (out.isError ? OutcomeKnowledge.FAILED_CONFIRMED : OutcomeKnowledge.SUCCEEDED),
      });
    } catch (err) {
      if (signal.aborted) return undefined;
      const msg = err instanceof Error ? err.message : String(err);
      if (err instanceof NodeFailedConfirmedError) {
        return textResult(inv.callId, msg, true, OutcomeKnowledge.FAILED_CONFIRMED);
      }
      return textResult(inv.callId, msg, true, OutcomeKnowledge.UNKNOWN);
    }
  }
}

export { NodeAgent as NodeClient };
export type { NodeAgentOptions as NodeClientOptions };
