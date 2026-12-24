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

const ENVELOPE_KEYS = new Set(["id", "session_id", "seq", "time", "envelope"]);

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
  if (!output?.params_json) return undefined;
  try {
    const raw = typeof output.params_json === "string" ? fromB64(output.params_json) : output.params_json;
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
    receivedAck: !!(offer.received_ack && accepted.received_ack),
    renderedSampleAck: !!(offer.rendered_sample_ack && accepted.rendered_sample_ack),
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
    this.offerFeatures = { version: 1, received_ack: true, rendered_sample_ack: false };
    this._reconnectTimer = null;
    this._attempt = 0;
    this._legacyFallback = false;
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
        node_id: this.deviceId,
        token: this.token,
        business_line: this.businessLine,
        end_user: this.endUser,
        label: this.label,
        kind: this.kind,
        sdk_version: "console/0.2.0",
        client_only: this.clientOnly,
        capabilities: this.clientOnly ? [] : this.capabilities,
      };
      if (!this._legacyFallback) {
        hello.stream_features = this.offerFeatures;
        if (!this.clientOnly && this.jwks?.hasExecutionKeys) {
          hello.dispatch_features = {
            supported_versions: [1],
            approval_proof: true,
            execution_proof: true,
            online_execution_check: true,
          };
        }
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
        this.features = intersectFeatures(this._legacyFallback ? undefined : this.offerFeatures, msg.welcome.stream_features);
        this.dispatchSelection = msg.welcome.dispatch_selection;
        for (const [sid, sub] of this.subs) {
          this._sendRaw(ws, { subscribe: { session_id: sid, after_seq: String(sub.after) } });
          if (sub.focused) this._sendRaw(ws, { activity: { session_id: sid, focused: true, typing: false } });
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
      if (!welcomed && ev?.code === 1008 && !this._legacyFallback) {
        this._legacyFallback = true;
        this._open();
        return;
      }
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
      const sid = e.session_id;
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
      this._emit({ type: "delta", sessionId: msg.delta.session_id, delta: msg.delta });
      return;
    }
    if (msg.presence) {
      this._emit({ type: "presence", sessionId: msg.presence.session_id, presence: msg.presence });
      return;
    }
    if (msg.subscription_ended) {
      const { session_id: sid, reason } = msg.subscription_ended;
      this.subs.delete(sid);
      this._emit({ type: "ended", sessionId: sid, reason });
      return;
    }
    if (msg.response) {
      const r = msg.response;
      const p = this.pending.get(r.request_id);
      if (!p) return;
      this.pending.delete(r.request_id);
      if (r.error) p.reject(new RequestError(r.error.code, r.error.message, r.error.retry_at));
      else p.resolve(r);
      return;
    }
    if (msg.execution_checked) {
      const r = msg.execution_checked;
      const p = this.pendingChecks.get(r.request_id);
      if (!p) return;
      this.pendingChecks.delete(r.request_id);
      p.resolve(r);
      return;
    }
    if (msg.controlled_invoke) {
      void this._handleControlledInvoke(msg.controlled_invoke);
      return;
    }
    if (msg.invoke) {
      const cap = this.capabilities.find((c) => c.name === msg.invoke.capability);
      if (this.dispatchSelection?.version === 1 || (this.jwks?.hasExecutionKeys && (!cap || cap.risk !== "RISK_LOW" || !cap.read_only))) {
        this._emit({ type: "controlled_rejected", callId: msg.invoke.call_id ?? "", error: "legacy invoke rejected under controlled dispatch" });
        return;
      }
      this._handleInvoke(msg.invoke);
      return;
    }
    if (msg.cancel) {
      this._emit({ type: "cancel", callId: msg.cancel.call_id });
      return;
    }
    if (msg.result_ack) {
      this._emit({ type: "result_ack", callId: msg.result_ack.call_id });
    }
  }

  _checkExecution(req) {
    return new Promise((resolve, reject) => {
      if (!this.online) {
        reject(new DisconnectedError());
        return;
      }
      this.pendingChecks.set(req.request_id, { resolve, reject });
      try {
        this._send({ execution_check: req });
      } catch (err) {
        this.pendingChecks.delete(req.request_id);
        reject(err);
      }
    });
  }

  async _handleControlledInvoke(ci) {
    try {
      const expectedFp = this.dispatchSelection?.keyset_sha256;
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
          call_id: ci.call_id,
          session_id: cmd.session_id,
          exec_id: cmd.exec_id,
          capability: cmd.operation,
          arguments_json: authz.paramsText,
          deadline: req.deadline,
          controlled: true,
        },
        authz.binding,
      );
    } catch (err) {
      this._emit({ type: "controlled_rejected", callId: ci?.call_id ?? "", error: err?.message ?? String(err) });
    }
  }

  async _handleInvoke(inv, dispatchBinding = undefined) {
    this.invocations.push({ ...inv, dispatchBinding, state: "started", at: Date.now() });
    this._emit({ type: "invoke", invoke: inv });
    if (this.onInvoke) {
      const custom = await this.onInvoke(inv, this);
      if (custom) {
        this.sendResult(inv.call_id, { ...custom, dispatchBinding: custom.dispatchBinding ?? dispatchBinding });
      }
      return;
    }
    if (this.mode === "manual" || this.mode === "hang") return;
    if (this.mode === "crash") {
      this.disconnect();
      return;
    }
    if (this.mode === "error") {
      this.sendResult(inv.call_id, { text: `simulated error on ${inv.capability}`, isError: true, dispatchBinding });
      return;
    }
    if (this.mode === "unknown") {
      this.sendResult(inv.call_id, {
        text: `outcome unknown on ${inv.capability}`,
        isError: true,
        outcomeKnowledge: "OUTCOME_KNOWLEDGE_UNKNOWN",
        dispatchBinding,
      });
      return;
    }
    this.sendResult(inv.call_id, {
      text: `node(${this.deviceId}): ${inv.capability} ok ${inv.arguments_json ?? "{}"}`,
      dispatchBinding,
    });
  }

  sendResult(callId, { text = "", isError = false, outcomeKnowledge, dispatchBinding } = {}) {
    const rec = this.invocations.find((x) => x.call_id === callId);
    const binding = dispatchBinding ?? rec?.dispatchBinding;
    const result = {
      call_id: callId,
      content: text ? [{ text: { text } }] : [],
      is_error: isError,
    };
    if (outcomeKnowledge) result.outcome_knowledge = outcomeKnowledge;
    if (binding) result.dispatch_binding = binding;
    this._send({ result });
    if (rec) rec.state = isError ? "error" : "done";
    this._emit({ type: "result_sent", callId, isError });
  }

  subscribe(sessionId, afterSeq = 0n) {
    const sub = this.subs.get(sessionId) ?? { after: BigInt(afterSeq), focused: false };
    if (BigInt(afterSeq) < sub.after) sub.after = BigInt(afterSeq);
    this.subs.set(sessionId, sub);
    if (this.online) this._send({ subscribe: { session_id: sessionId, after_seq: String(sub.after) } });
  }

  unsubscribe(sessionId) {
    this.subs.delete(sessionId);
    if (this.online) this._send({ unsubscribe: { session_id: sessionId } });
  }

  setActivity(sessionId, focused, typing = false) {
    const sub = this.subs.get(sessionId);
    if (!sub) return;
    sub.focused = !!focused;
    if (this.online) this._send({ activity: { session_id: sessionId, focused: !!focused, typing: !!typing } });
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
        this._send({ request: { request_id: requestId, ...op } });
      } catch (err) {
        this.pending.delete(requestId);
        reject(err);
      }
    });
  }

  async createSession(targetId, targetVersion = "", opts = {}) {
    const idempotencyKey = opts.idempotencyKey ?? newInputId();
    const r = await this.request({
      create_session: { target_id: targetId, target_version: targetVersion, idempotency_key: idempotencyKey },
    });
    return r.session_id;
  }

  async submitText(sessionId, s, opts = {}) {
    return this.submitInput(sessionId, [{ text: { text: s } }], opts.inputId ?? newInputId());
  }

  async submitInput(sessionId, input, inputId = newInputId()) {
    const r = await this.request({ submit: { session_id: sessionId, input, input_id: inputId } });
    return { execId: r.exec_id ?? "", steered: !!r.steered, duplicate: !!r.duplicate };
  }

  async interrupt(sessionId, execId) {
    await this.request({ interrupt: { session_id: sessionId, exec_id: execId } });
  }

  async decide(sessionId, effectId, approve) {
    await this.request({ decide: { session_id: sessionId, effect_id: effectId, approve: !!approve } });
  }

  async respondInteraction(sessionId, interactionId, responseId, payloadObj = {}) {
    const bytes =
      payloadObj instanceof Uint8Array
        ? payloadObj
        : new TextEncoder().encode(typeof payloadObj === "string" ? payloadObj : JSON.stringify(payloadObj));
    await this.request({
      respond_interaction: {
        session_id: sessionId,
        interaction_id: interactionId,
        response_id: responseId,
        payload_json: b64(bytes),
      },
    });
  }

  async cancelEffect(sessionId, effectId) {
    await this.request({ cancel_effect: { session_id: sessionId, effect_id: effectId } });
  }

  async closeSession(sessionId, reason = "") {
    await this.request({ close: { session_id: sessionId, reason } });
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
    const afterSeq = BigInt(d.after_seq ?? 0);
    if (d.end) {
      this.draft = { active: false, execId: "", text: "", reasoning: "", afterSeq: -1n };
    } else if (d.snapshot || !this.draft.active || d.exec_id !== this.draft.execId || afterSeq !== this.draft.afterSeq) {
      this.draft = {
        active: true,
        execId: d.exec_id ?? "",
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
      case "execution_started":
        this.executions.set(p.exec_id, {
          execId: p.exec_id,
          epoch: p.exec_epoch ?? 0,
          stateRev: p.state_rev ?? 0,
          status: "RUNNING",
        });
        break;
      case "execution_suspended":
        this._clearDraftIfAfter(seq);
        if (this.executions.has(p.exec_id)) this.executions.get(p.exec_id).status = "SUSPENDED";
        break;
      case "execution_interrupted":
        this._clearDraftIfAfter(seq);
        if (this.executions.has(p.exec_id)) this.executions.get(p.exec_id).status = "INTERRUPTED";
        break;
      case "proposal_accepted": {
        const cur = this.executions.get(p.exec_id) ?? { execId: p.exec_id, epoch: 0, stateRev: 0, status: "RUNNING" };
        cur.stateRev = p.state_rev ?? cur.stateRev;
        if (p.control_kind === "EXECUTION_CONTROL_KIND_DONE") cur.status = "DONE";
        else if (p.control_kind === "EXECUTION_CONTROL_KIND_FAIL") cur.status = "FAILED";
        this.executions.set(p.exec_id, cur);
        break;
      }
      case "output_delivered": {
        this._clearDraftIfAfter(seq);
        const txt = deliveredText(p);
        if (txt !== undefined && p.exec_id) this.replies.set(p.exec_id, txt);
        if (this.executions.has(p.exec_id) && this.executions.get(p.exec_id).status === "RUNNING") {
          this.executions.get(p.exec_id).status = "DONE";
        }
        break;
      }
      case "output_blocked":
        this._clearDraftIfAfter(seq);
        break;
      case "approval_requested":
        this.approvals.set(p.effect_id, {
          effectId: p.effect_id,
          execId: p.exec_id,
          execEpoch: p.exec_epoch ?? 0,
          summary: p.summary ?? "",
          deadline: p.deadline,
        });
        break;
      case "approval_decided":
        this.approvals.delete(p.effect_id);
        break;
      case "interaction_opened":
        this.interactions.set(p.interaction_id, {
          interactionId: p.interaction_id,
          version: p.version ?? 1,
          deadline: p.deadline,
        });
        break;
      case "interaction_responded":
        this.interactions.delete(p.interaction_id);
        break;
      case "effect_dispatched": {
        const cur = this._effect(p.effect_id);
        cur.adapterId = p.adapter_id ?? "";
        cur.capabilityVersion = p.capability_version ?? "";
        cur.recipient = p.recipient ?? "";
        cur.deliveryNo = p.delivery_no ?? 0;
        cur.dispatchEpoch = p.dispatch_epoch ?? 0;
        cur.dispatched = true;
        break;
      }
      case "effect_cancel_requested": {
        const cur = this._effect(p.effect_id);
        cur.cancelled = true;
        this.approvals.delete(p.effect_id);
        break;
      }
      case "effect_evidence_recorded": {
        const cur = this._effect(p.effect_id);
        const k = String(p.outcome_knowledge ?? "").replace(/^OUTCOME_KNOWLEDGE_/, "");
        if (k && k !== "UNSPECIFIED") cur.outcome = k;
        if (k && k !== "PENDING") this.approvals.delete(p.effect_id);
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
