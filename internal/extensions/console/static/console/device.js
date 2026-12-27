// Pure yanshi.v2 WebSocket (protojson) simulated device and session view model.
// Drives both the /console L0 Inspector UI and Node.js automated scenarios (scenarios.js).

import { authorizeControlled, fetchJWKS } from "./controlled.js";

export class DisconnectedError extends Error {
  constructor() {
    super("connection lost before response; outcome unknown");
    this.name = "DisconnectedError";
  }
}

export class RequestError extends Error {
  constructor(code, message, retryAt) {
    super(`${code}: ${message}`);
    this.name = "RequestError";
    this.code = code;
    this.retryAt = retryAt;
  }
}

export function newInputId() {
  const b = new Uint8Array(16);
  globalThis.crypto.getRandomValues(b);
  return "in_" + Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

export function b64(bytes) {
  let s = "";
  for (let i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
  return globalThis.btoa(s);
}

export function fromB64(str) {
  if (!str) return new Uint8Array();
  const bin = globalThis.atob(str);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

const ENVELOPE_KEYS = new Set(["id", "sessionId", "seq", "time", "envelope"]);

export function payloadOf(e) {
  if (!e || typeof e !== "object") return ["unknown", {}];
  for (const [k, v] of Object.entries(e)) {
    if (!ENVELOPE_KEYS.has(k) && v && typeof v === "object") return [k, v];
  }
  return ["unknown", {}];
}

export function textOf(blocks) {
  return (blocks ?? []).map((b) => b?.text?.text ?? "").join("");
}

export function deliveredText(output) {
  if (!output?.paramsJson) return undefined;
  try {
    const raw = typeof output.paramsJson === "string" ? fromB64(output.paramsJson) : output.paramsJson;
    const obj = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(raw));
    return typeof obj?.text === "string" ? obj.text : undefined;
  } catch {
    return undefined;
  }
}

export function intersectFeatures(offer, accepted) {
  if (!offer?.version || !accepted?.version) return undefined;
  return {
    version: Math.min(offer.version, accepted.version),
    receivedAck: !!(offer.receivedAck && accepted.receivedAck),
    renderedSampleAck: !!(offer.renderedSampleAck && accepted.renderedSampleAck),
  };
}

export const MODES = ["auto", "manual", "error", "hang", "crash", "unknown"];

export class SimDevice {
  constructor(cfg) {
    this.url = cfg.url;
    this.httpBase = cfg.httpBase ?? "";
    this.jwksUrl = cfg.jwksUrl ?? (this.httpBase ? `${this.httpBase.replace(/\/$/, "")}/.well-known/yanshi-jwks.json` : "");
    this.deviceId = cfg.deviceId;
    this.token = cfg.token ?? "";
    this.businessLine = cfg.businessLine ?? "";
    this.endUser = cfg.endUser ?? "";
    this.label = cfg.label ?? cfg.deviceId;
    this.kind = cfg.kind ?? "browser";
    this.clientOnly = !!cfg.clientOnly;
    this.autoReconnect = cfg.autoReconnect ?? true;
    this.capabilities = (cfg.capabilities ?? []).map((c) => ({ ...c }));
    this.mode = cfg.mode ?? "auto";
    this.ws = null;
    this.online = false;
    this.stopped = false;
    this.features = undefined;
    this.dispatchSelection = undefined;
    this.jwks = cfg.jwks ?? null;
    this.nextReq = 0;
    this.pending = new Map();
    this.pendingChecks = new Map();
    this.subs = new Map();
    this.listeners = new Set();
    this.calls = new Map();
    this.invocations = [];
    this.frames = [];
    this.onInvoke = cfg.onInvoke ?? null;
    this.offerFeatures = { version: 1, receivedAck: true, renderedSampleAck: false };
    this._reconnectTimer = null;
    this._attempt = 0;
  }

  on(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  _emit(ev) {
    for (const fn of [...this.listeners]) {
      try {
        fn(ev);
      } catch {
        // Keep device event loop resilient against UI errors.
      }
    }
  }

  _record(dir, frame) {
    this.frames.push({ dir, at: Date.now(), frame });
    if (this.frames.length > 300) this.frames.shift();
  }

  connect() {
    this.stopped = false;
    this._open();
  }

  disconnect() {
    this.stopped = true;
    clearTimeout(this._reconnectTimer);
    this._reconnectTimer = null;
    const ws = this.ws;
    this.ws = null;
    this.online = false;
    if (ws) {
      try {
        ws.close(1000, "disconnect");
      } catch {
        // Ignore close errors.
      }
    }
    this._failPending(new DisconnectedError());
    this._emit({ type: "status", online: false });
  }

  async _ensureJWKS(force = false) {
    if (!this.jwksUrl) return this.jwks;
    if (this.jwks && !force) return this.jwks;
    try {
      this.jwks = await fetchJWKS(this.jwksUrl);
    } catch {
      if (force) this.jwks = null;
    }
    return this.jwks;
  }

  async _open() {
    if (this.stopped) return;
    if (!this.clientOnly && this.jwksUrl) {
      await this._ensureJWKS(false);
      if (this.stopped) return;
    }
    const ws = new WebSocket(this.url);
    this.ws = ws;
    let welcomed = false;
    ws.onopen = () => {
      const hello = {
        nodeId: this.deviceId,
        token: this.token,
        businessLine: this.businessLine,
        endUser: this.endUser,
        label: this.label,
        kind: this.kind,
        sdkVersion: "console/0.2.0",
        clientOnly: this.clientOnly,
        capabilities: this.clientOnly ? [] : this.capabilities,
        streamFeatures: this.offerFeatures,
      };
      if (!this.clientOnly && this.jwks?.hasExecutionKeys) {
        hello.dispatchFeatures = {
          supportedVersions: [1],
          approvalProof: true,
          executionProof: true,
          onlineExecutionCheck: true,
        };
      }
      this._sendRaw(ws, { hello });
    };
    ws.onmessage = (ev) => {
      let msg;
      try {
        msg = JSON.parse(typeof ev.data === "string" ? ev.data : new TextDecoder().decode(ev.data));
      } catch {
        ws.close(1002, "bad json");
        return;
      }
      this._record("in", msg);
      if (!welcomed && msg.welcome) {
        welcomed = true;
        this._attempt = 0;
        this.online = true;
        this.features = intersectFeatures(this.offerFeatures, msg.welcome.streamFeatures);
        this.dispatchSelection = msg.welcome.dispatchSelection;
        for (const [sid, sub] of this.subs) {
          this._sendRaw(ws, { subscribe: { sessionId: sid, afterSeq: String(sub.after) } });
          if (sub.focused) this._sendRaw(ws, { activity: { sessionId: sid, focused: true, typing: false } });
        }
        this._emit({ type: "welcome", welcome: msg.welcome });
        this._emit({ type: "status", online: true });
        return;
      }
      this._handle(msg);
    };
    ws.onclose = (ev) => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.online = false;
      this._failPending(new DisconnectedError());
      this._emit({ type: "status", online: false, code: ev?.code });
      if (!this.stopped && this.autoReconnect) {
        const delay = Math.min(200 * 2 ** this._attempt++, 5000);
        this._reconnectTimer = setTimeout(() => this._open(), delay);
      }
    };
  }

  _sendRaw(ws, frame) {
    this._record("out", frame);
    ws.send(JSON.stringify(frame));
  }

  _send(frame) {
    if (!this.ws || !this.online) throw new DisconnectedError();
    this._sendRaw(this.ws, frame);
  }

  _failPending(err) {
    for (const p of this.pending.values()) p.reject(err);
    this.pending.clear();
    for (const p of this.pendingChecks.values()) p.reject(err);
    this.pendingChecks.clear();
  }

  _handle(msg) {
    if (msg.event) {
      const e = msg.event;
      const sid = e.sessionId;
      const seq = BigInt(e.seq ?? 0);
      const sub = this.subs.get(sid);
      if (sub) {
        if (seq <= sub.after) return;
        sub.after = seq;
      }
      this._emit({ type: "event", sessionId: sid, event: e });
      return;
    }
    if (msg.delta) {
      this._emit({ type: "delta", sessionId: msg.delta.sessionId, delta: msg.delta });
      return;
    }
    if (msg.presence) {
      this._emit({ type: "presence", sessionId: msg.presence.sessionId, presence: msg.presence });
      return;
    }
    if (msg.subscriptionEnded) {
      const { sessionId: sid, reason } = msg.subscriptionEnded;
      this.subs.delete(sid);
      this._emit({ type: "ended", sessionId: sid, reason });
      return;
    }
    if (msg.response) {
      const r = msg.response;
      const p = this.pending.get(r.requestId);
      if (!p) return;
      this.pending.delete(r.requestId);
      if (r.error) p.reject(new RequestError(r.error.code, r.error.message, r.error.retryAt));
      else p.resolve(r);
      return;
    }
    if (msg.executionChecked) {
      const r = msg.executionChecked;
      const p = this.pendingChecks.get(r.requestId);
      if (!p) return;
      this.pendingChecks.delete(r.requestId);
      p.resolve(r);
      return;
    }
    if (msg.controlledInvoke) {
      void this._handleControlledInvoke(msg.controlledInvoke);
      return;
    }
    if (msg.forgetSession) {
      const { callId, sessionId } = msg.forgetSession;
      this.invocations = this.invocations.filter((x) => (x.sessionId ?? x.session_id) !== sessionId);
      if (callId) this._send({ forgetAck: { callId } });
      this._emit({ type: "forget_session", callId, sessionId });
      return;
    }
    if (msg.invoke) {
      if (this.dispatchSelection?.version === 1 || this.jwks?.hasExecutionKeys) {
        this._emit({ type: "controlled_rejected", callId: msg.invoke.callId ?? "", error: "direct invoke rejected under controlled dispatch" });
        return;
      }
      this._handleInvoke({
        callId: msg.invoke.callId,
        sessionId: msg.invoke.sessionId,
        execId: msg.invoke.execId,
        capability: msg.invoke.capability,
        argumentsJson: msg.invoke.argumentsJson,
        deadline: msg.invoke.deadline,
      });
      return;
    }
    if (msg.cancel) {
      this._emit({ type: "cancel", callId: msg.cancel.callId });
      return;
    }
    if (msg.resultAck) {
      this._emit({ type: "result_ack", callId: msg.resultAck.callId });
    }
  }

  _checkExecution(req) {
    return new Promise((resolve, reject) => {
      if (!this.online) {
        reject(new DisconnectedError());
        return;
      }
      this.pendingChecks.set(req.requestId, { resolve, reject });
      try {
        this._send({ executionCheck: req });
      } catch (err) {
        this.pendingChecks.delete(req.requestId);
        reject(err);
      }
    });
  }

  async _handleControlledInvoke(ci) {
    try {
      const expectedFp = this.dispatchSelection?.keysetSha256;
      if (!this.jwks || (expectedFp && this.jwks.fingerprint !== expectedFp)) {
        await this._ensureJWKS(true);
      }
      if (!this.jwks || (expectedFp && this.jwks.fingerprint !== expectedFp)) {
        throw new Error("jwks fingerprint mismatch");
      }
      const authz = await authorizeControlled({
        dispatch: ci.dispatch,
        capabilities: this.capabilities,
        deviceId: this.deviceId,
        businessLine: this.businessLine,
        jwks: this.jwks,
        checkExecution: (req) => this._checkExecution(req),
      });
      const cmd = ci.dispatch.command;
      const req = ci.dispatch.request;
      await this._handleInvoke(
        {
          callId: ci.callId,
          sessionId: cmd.sessionId,
          execId: cmd.execId,
          capability: cmd.operation,
          argumentsJson: authz.paramsText,
          deadline: req.deadline,
          controlled: true,
        },
        authz.binding,
      );
    } catch (err) {
      this._emit({ type: "controlled_rejected", callId: ci?.callId ?? "", error: err?.message ?? String(err) });
    }
  }

  async _handleInvoke(inv, dispatchBinding = undefined) {
    this.invocations.push({ ...inv, dispatchBinding, state: "started", at: Date.now() });
    this._emit({ type: "invoke", invoke: inv });
    if (this.onInvoke) {
      const custom = await this.onInvoke(inv, this);
      if (custom) {
        this.sendResult(inv.callId, { ...custom, dispatchBinding: custom.dispatchBinding ?? dispatchBinding });
      }
      return;
    }
    if (this.mode === "manual" || this.mode === "hang") return;
    if (this.mode === "crash") {
      this.disconnect();
      return;
    }
    if (this.mode === "error") {
      this.sendResult(inv.callId, { text: `simulated error on ${inv.capability}`, isError: true, dispatchBinding });
      return;
    }
    if (this.mode === "unknown") {
      this.sendResult(inv.callId, {
        text: `outcome unknown on ${inv.capability}`,
        isError: true,
        outcomeKnowledge: "OUTCOME_KNOWLEDGE_UNKNOWN",
        dispatchBinding,
      });
      return;
    }
    this.sendResult(inv.callId, {
      text: `node(${this.deviceId}): ${inv.capability} ok ${inv.argumentsJson ?? "{}"}`,
      dispatchBinding,
    });
  }

  sendResult(callId, { text = "", isError = false, outcomeKnowledge, dispatchBinding } = {}) {
    const rec = this.invocations.find((x) => x.callId === callId);
    const binding = dispatchBinding ?? rec?.dispatchBinding;
    const result = {
      callId,
      content: text ? [{ text: { text } }] : [],
      isError,
    };
    if (outcomeKnowledge) result.outcomeKnowledge = outcomeKnowledge;
    if (binding) result.dispatchBinding = binding;
    this._send({ result });
    if (rec) rec.state = isError ? "error" : "done";
    this._emit({ type: "result_sent", callId, isError });
  }

  subscribe(sessionId, afterSeq = 0n) {
    const sub = this.subs.get(sessionId) ?? { after: BigInt(afterSeq), focused: false };
    if (BigInt(afterSeq) < sub.after) sub.after = BigInt(afterSeq);
    this.subs.set(sessionId, sub);
    if (this.online) this._send({ subscribe: { sessionId, afterSeq: String(sub.after) } });
  }

  unsubscribe(sessionId) {
    this.subs.delete(sessionId);
    if (this.online) this._send({ unsubscribe: { sessionId } });
  }

  setActivity(sessionId, focused, typing = false) {
    const sub = this.subs.get(sessionId);
    if (!sub) return;
    sub.focused = !!focused;
    if (this.online) this._send({ activity: { sessionId, focused: !!focused, typing: !!typing } });
  }

  request(op) {
    return new Promise((resolve, reject) => {
      if (!this.online) {
        reject(new DisconnectedError());
        return;
      }
      const requestId = `c${++this.nextReq}`;
      this.pending.set(requestId, { resolve, reject });
      try {
        this._send({ request: { requestId, ...op } });
      } catch (err) {
        this.pending.delete(requestId);
        reject(err);
      }
    });
  }

  async createSession(targetId, targetVersion = "", opts = {}) {
    const idempotencyKey = opts.idempotencyKey ?? newInputId();
    const r = await this.request({
      createSession: { targetId, targetVersion, idempotencyKey },
    });
    return r.sessionId;
  }

  async submitText(sessionId, s, opts = {}) {
    return this.submitInput(sessionId, [{ text: { text: s } }], opts.inputId ?? newInputId());
  }

  async submitInput(sessionId, input, inputId = newInputId()) {
    const r = await this.request({ submit: { sessionId, input, inputId } });
    return { execId: r.execId ?? "", steered: !!r.steered, duplicate: !!r.duplicate };
  }

  async interrupt(sessionId, execId) {
    await this.request({ interrupt: { sessionId, execId } });
  }

  async decide(sessionId, effectId, approve) {
    await this.request({ decide: { sessionId, effectId, approve: !!approve } });
  }

  async respondInteraction(sessionId, interactionId, responseId, payloadObj = {}) {
    const bytes =
      payloadObj instanceof Uint8Array
        ? payloadObj
        : new TextEncoder().encode(typeof payloadObj === "string" ? payloadObj : JSON.stringify(payloadObj));
    await this.request({
      respondInteraction: {
        sessionId,
        interactionId,
        responseId,
        payloadJson: b64(bytes),
      },
    });
  }

  async cancelEffect(sessionId, effectId) {
    await this.request({ cancelEffect: { sessionId, effectId } });
  }

  async closeSession(sessionId, reason = "") {
    await this.request({ close: { sessionId, reason } });
  }
}

/** Pure-v2 session projection mirroring Execution epochs, immutable facts, and the 3-state Effect Ledger. */
export class SessionView {
  constructor(device, sessionId) {
    this.device = device;
    this.sessionId = sessionId;
    this.events = [];
    this.executions = new Map();
    this.effects = new Map();
    this.approvals = new Map();
    this.interactions = new Map();
    this.replies = new Map();
    this.presence = { viewers: [] };
    this.draft = { active: false, execId: "", text: "", reasoning: "", afterSeq: -1n };
    this.endedReason = "";
    this.listeners = new Set();
    this._unsub = device.on((ev) => this.onNotice(ev));
  }

  on(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  dispose() {
    this._unsub?.();
    this.listeners.clear();
  }

  _notify() {
    for (const fn of [...this.listeners]) fn(this);
  }

  onNotice(ev) {
    if (ev.sessionId && ev.sessionId !== this.sessionId) return;
    if (ev.type === "event") this.onEvent(ev.event);
    else if (ev.type === "delta") this.onDelta(ev.delta);
    else if (ev.type === "presence") {
      this.presence = ev.presence;
      this._notify();
    } else if (ev.type === "ended") {
      this.endedReason = ev.reason;
      this._notify();
    }
  }

  onDelta(d) {
    const afterSeq = BigInt(d.afterSeq ?? 0);
    if (d.end) {
      this.draft = { active: false, execId: "", text: "", reasoning: "", afterSeq: -1n };
    } else if (d.snapshot || !this.draft.active || d.execId !== this.draft.execId || afterSeq !== this.draft.afterSeq) {
      this.draft = {
        active: true,
        execId: d.execId ?? "",
        text: d.text ?? "",
        reasoning: d.reasoning ?? "",
        afterSeq,
      };
    } else {
      this.draft.text += d.text ?? "";
      this.draft.reasoning += d.reasoning ?? "";
    }
    this._notify();
  }

  onEvent(e) {
    this.events.push(e);
    const [kind, p] = payloadOf(e);
    const seq = BigInt(e.seq ?? 0);

    switch (kind) {
      case "executionStarted":
        this.executions.set(p.execId, {
          execId: p.execId,
          epoch: p.execEpoch ?? 0,
          stateRev: p.stateRev ?? 0,
          status: "RUNNING",
        });
        break;
      case "executionSuspended":
        this._clearDraftIfAfter(seq);
        if (this.executions.has(p.execId)) this.executions.get(p.execId).status = "SUSPENDED";
        break;
      case "executionInterrupted":
        this._clearDraftIfAfter(seq);
        if (this.executions.has(p.execId)) this.executions.get(p.execId).status = "INTERRUPTED";
        break;
      case "proposalAccepted": {
        const cur = this.executions.get(p.execId) ?? { execId: p.execId, epoch: 0, stateRev: 0, status: "RUNNING" };
        cur.stateRev = p.stateRev ?? cur.stateRev;
        if (p.controlKind === "EXECUTION_CONTROL_KIND_DONE") cur.status = "DONE";
        else if (p.controlKind === "EXECUTION_CONTROL_KIND_FAIL") cur.status = "FAILED";
        this.executions.set(p.execId, cur);
        break;
      }
      case "outputDelivered": {
        this._clearDraftIfAfter(seq);
        const txt = deliveredText(p);
        if (txt !== undefined && p.execId) this.replies.set(p.execId, txt);
        if (this.executions.has(p.execId) && this.executions.get(p.execId).status === "RUNNING") {
          this.executions.get(p.execId).status = "DONE";
        }
        break;
      }
      case "outputBlocked":
        this._clearDraftIfAfter(seq);
        break;
      case "approvalRequested":
        this.approvals.set(p.effectId, {
          effectId: p.effectId,
          execId: p.execId,
          execEpoch: p.execEpoch ?? 0,
          summary: p.summary ?? "",
          deadline: p.deadline,
        });
        break;
      case "approvalDecided":
        this.approvals.delete(p.effectId);
        break;
      case "interactionOpened":
        this.interactions.set(p.interactionId, {
          interactionId: p.interactionId,
          version: p.version ?? 1,
          deadline: p.deadline,
        });
        break;
      case "interactionResponded":
        this.interactions.delete(p.interactionId);
        break;
      case "effectDispatched": {
        const cur = this._effect(p.effectId);
        cur.adapterId = p.adapterId ?? "";
        cur.capabilityVersion = p.capabilityVersion ?? "";
        cur.recipient = p.recipient ?? "";
        cur.deliveryNo = p.deliveryNo ?? 0;
        cur.dispatchEpoch = p.dispatchEpoch ?? 0;
        cur.dispatched = true;
        break;
      }
      case "effectCancelRequested": {
        const cur = this._effect(p.effectId);
        cur.cancelled = true;
        this.approvals.delete(p.effectId);
        break;
      }
      case "effectEvidenceRecorded": {
        const cur = this._effect(p.effectId);
        const k = String(p.outcomeKnowledge ?? "").replace(/^OUTCOME_KNOWLEDGE_/, "");
        if (k && k !== "UNSPECIFIED") cur.outcome = k;
        if (k && k !== "PENDING") this.approvals.delete(p.effectId);
        break;
      }
    }
    this._notify();
  }

  _clearDraftIfAfter(seq) {
    if (this.draft.active && seq > this.draft.afterSeq) {
      this.draft = { active: false, execId: "", text: "", reasoning: "", afterSeq: -1n };
    }
  }

  _effect(id) {
    let cur = this.effects.get(id);
    if (!cur) {
      cur = {
        effectId: id,
        adapterId: "",
        capabilityVersion: "",
        recipient: "",
        deliveryNo: 0,
        dispatchEpoch: 0,
        outcome: "PENDING",
        dispatched: false,
        cancelled: false,
      };
      this.effects.set(id, cur);
    }
    return cur;
  }

  payloads(kind) {
    const out = [];
    for (const e of this.events) {
      const [k, p] = payloadOf(e);
      if (k === kind) out.push(p);
    }
    return out;
  }

  reply(execId) {
    return this.replies.get(execId) ?? "";
  }

  lastReply() {
    let last = "";
    for (const v of this.replies.values()) last = v;
    return last;
  }

  activeExecution() {
    for (const ex of [...this.executions.values()].reverse()) {
      if (ex.status === "RUNNING" || ex.status === "SUSPENDED") return ex;
    }
    return undefined;
  }
}

export function waitUntil(what, pred, timeoutMs = 15_000, subscribe, signal) {
  return new Promise((resolve, reject) => {
    const done = () => {
      try {
        return !!pred();
      } catch {
        return false;
      }
    };
    if (done()) {
      resolve();
      return;
    }
    let off = () => {};
    const cleanup = () => {
      clearTimeout(timer);
      clearInterval(poll);
      off();
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      cleanup();
      reject(signal.reason ?? new Error(`aborted waiting for ${what}`));
    };
    const check = () => {
      if (done()) {
        cleanup();
        resolve();
      }
    };
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error(`timed out waiting for: ${what}`));
    }, timeoutMs);
    const poll = setInterval(check, 25);
    if (subscribe) off = subscribe(check);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
