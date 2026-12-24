// Pure yanshi.v2 multi-device verification scenarios.
// Executed both inside the /console UI (Chaos tab) and headlessly via internal/testkit/e2e TestConsoleScenarios.

import { RequestError, SessionView, SimDevice, b64, newInputId, payloadOf, waitUntil } from "./device.js";

class SkipError extends Error {
  constructor(msg) {
    super(msg);
    this.name = "SkipError";
  }
}

export class Context {
  constructor(env, log) {
    this.env = env;
    this.log = log;
    this.devices = [];
    this.views = [];
  }

  check(cond, msg) {
    if (!cond) throw new Error(`check failed: ${msg}`);
    this.log(`ok: ${msg}`);
  }

  skip(reason) {
    throw new SkipError(reason);
  }

  async device(name, opts = {}) {
    const user = this.env.users[opts.user ?? 0] ?? {};
    const d = new SimDevice({
      url: this.env.wsUrl,
      httpBase: this.env.httpBase ?? "",
      deviceId: opts.deviceId ?? `${name}-${newInputId().slice(3, 11)}`,
      token: user.token ?? "",
      businessLine: this.env.businessLine ?? "",
      endUser: user.endUser ?? "",
      label: name,
      kind: opts.kind ?? "browser",
      clientOnly: opts.clientOnly ?? false,
      capabilities: opts.capabilities ?? [],
      mode: opts.mode ?? "auto",
      autoReconnect: opts.autoReconnect ?? true,
      onInvoke: opts.onInvoke,
    });
    this.devices.push(d);
    d.connect();
    await waitUntil(`${name} online`, () => d.online, 10_000, (fn) => d.on(fn));
    return d;
  }

  view(device, sid, afterSeq = 0n) {
    const v = new SessionView(device, sid);
    this.views.push(v);
    device.subscribe(sid, afterSeq);
    return v;
  }

  async http(method, path, { user = 0, body } = {}) {
    const u = this.env.users[user] ?? {};
    const headers = {};
    if (u.token) headers.Authorization = `Bearer ${u.token}`;
    if (body !== undefined) headers["Content-Type"] = "application/json";
    const res = await fetch(`${this.env.httpBase}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let json;
    try {
      json = JSON.parse(text);
    } catch {
      json = undefined;
    }
    return { status: res.status, text, json };
  }

  async cleanup() {
    for (const v of this.views) v.dispose();
    for (const d of this.devices) d.disconnect();
  }
}

export const SCENARIOS = [
  {
    id: "multi-device-stream",
    title: "Multi-device live streaming and late-joiner snapshot",
    async run(c) {
      const a = await c.device("web-a", { clientOnly: true });
      const b = await c.device("web-b", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      await a.submitText(sid, "stream 20");
      await waitUntil("web-a sees draft", () => va.draft.text.length > 10, 10_000, (fn) => va.on(fn));
      const vb = c.view(b, sid);
      await waitUntil("both delivered", () => va.replies.size === 1 && vb.replies.size === 1, 15_000, (fn) => va.on(fn));
      const seqA = va.events.map((e) => e.seq);
      const seqB = vb.events.map((e) => e.seq);
      c.check(JSON.stringify(seqA) === JSON.stringify(seqB), "both devices observe identical event sequences");
      c.check(!va.draft.active && !vb.draft.active, "drafts clear on committed output_delivered");
    },
  },
  {
    id: "reconnect-resume",
    title: "Disconnect and resume from last committed seq",
    async run(c) {
      const a = await c.device("resumer", { clientOnly: true, autoReconnect: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      await a.submitText(sid, "hello before drop");
      await waitUntil("first reply", () => va.replies.size === 1, 10_000, (fn) => va.on(fn));
      const before = va.events.length;
      const prev = a.ws;
      a.ws.close(4000, "simulated drop");
      await waitUntil("reconnected", () => a.online && a.ws !== prev, 10_000, (fn) => a.on(fn));
      await a.submitText(sid, "hello after drop");
      await waitUntil("second reply", () => va.replies.size === 2, 10_000, (fn) => va.on(fn));
      const seqs = va.events.map((e) => BigInt(e.seq));
      c.check(va.events.length > before, "new events received after reconnect");
      c.check(seqs.every((s, i) => i === 0 || s > seqs[i - 1]), "strictly increasing seq without duplicates");
    },
  },
  {
    id: "input-dedup",
    title: "Cross-device idempotent input deduplication",
    async run(c) {
      const a = await c.device("dedup-a", { clientOnly: true });
      const b = await c.device("dedup-b", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      const id = newInputId();
      const first = await a.submitInput(sid, [{ text: { text: "once only" } }], id);
      const again = await b.submitInput(sid, [{ text: { text: "once only" } }], id);
      c.check(again.duplicate === true, "second submission returns duplicate=true");
      c.check(again.execId === first.execId, "duplicate returns original exec_id");
      await waitUntil("single reply", () => va.replies.size === 1, 10_000, (fn) => va.on(fn));
      c.check(va.payloads("input_accepted").length === 1, "exactly one input_accepted committed");
    },
  },
  {
    id: "device-capability",
    title: "Device capability routing via Node WebSocket",
    async run(c) {
      const node = await c.device("edge-node", {
        capabilities: [{ name: "echo_hw", description: "Echo hardware info", input_schema_json: '{"type":"object"}', idempotent: true, risk: "RISK_LOW" }],
      });
      const sid = await node.createSession(c.env.target);
      const v = c.view(node, sid);
      await node.submitText(sid, 'call echo_hw {"k":"v"}');
      await waitUntil("node invoked", () => node.invocations.length === 1, 10_000, (fn) => node.on(fn));
      await waitUntil("reply delivered", () => v.replies.size === 1, 10_000, (fn) => v.on(fn));
      c.check(node.invocations[0]?.controlled === true, "low-risk write capability executed via controlled dispatch");
      c.check(v.lastReply().includes("echo_hw ok"), "execution incorporates node capability result");
    },
  },
  {
    id: "high-risk-approval",
    title: "High-risk capability gated by cross-device approval",
    async run(c) {
      const node = await c.device("vault-node", {
        capabilities: [{ name: "wipe_cache", description: "High risk op", input_schema_json: '{"type":"object"}', idempotent: true, risk: "RISK_HIGH" }],
      });
      const approver = await c.device("approver", { clientOnly: true });
      const sid = await node.createSession(c.env.target);
      const va = c.view(approver, sid);
      await node.submitText(sid, "call wipe_cache {}");
      await waitUntil("approval requested", () => va.approvals.size === 1, 10_000, (fn) => va.on(fn));
      c.check(node.invocations.length === 0, "device not invoked before approval");
      const [approval] = [...va.approvals.values()];
      await approver.decide(sid, approval.effectId, true);
      await waitUntil("node invoked after approve", () => node.invocations.length === 1, 10_000, (fn) => node.on(fn));
      await waitUntil("reply delivered", () => va.replies.size === 1, 10_000, (fn) => va.on(fn));
      c.check(node.invocations[0]?.controlled === true, "high-risk capability executed via controlled dispatch");
      c.check(va.approvals.size === 0, "pending approval cleared after decision");
    },
  },
  {
    id: "interaction-roundtrip",
    title: "Opaque interaction open, cross-device respond, and conflict check",
    async run(c) {
      const a = await c.device("int-a", { clientOnly: true });
      const b = await c.device("int-b", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      const vb = c.view(b, sid);
      await a.submitText(sid, "ask Confirm action?");
      await waitUntil("interaction opened on both", () => va.interactions.size === 1 && vb.interactions.size === 1, 10_000);
      const [it] = [...vb.interactions.values()];
      await b.respondInteraction(sid, it.interactionId, "r-ok", { choice: "yes" });
      await waitUntil("interaction closed", () => va.interactions.size === 0 && vb.interactions.size === 0, 10_000);
      await waitUntil("reply delivered", () => va.replies.size === 1, 10_000, (fn) => va.on(fn));
      c.check(/done: (ok|answered r-ok)/.test(va.lastReply()), "execution resumed after interaction response");
      let rejected = false;
      try {
        await b.respondInteraction(sid, it.interactionId, "r-dup", { choice: "no" });
      } catch (err) {
        rejected = err instanceof RequestError && (err.code === "conflict" || err.code === "invalid");
      }
      c.check(rejected, "duplicate interaction response rejected");
    },
  },
  {
    id: "interrupt-execution",
    title: "Interrupt active streaming execution",
    async run(c) {
      const a = await c.device("int-exec", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      const sub = await a.submitText(sid, "stream 100");
      await waitUntil("streaming started", () => va.draft.text.length > 0, 10_000, (fn) => va.on(fn));
      await a.interrupt(sid, sub.execId);
      await waitUntil("execution interrupted", () => va.payloads("execution_interrupted").length === 1, 10_000, (fn) => va.on(fn));
      c.check(!va.draft.active, "draft cleared after interrupt");
    },
  },
  {
    id: "presence-sync",
    title: "Foreground focus presence sync across devices",
    async run(c) {
      const a = await c.device("pres-a", { clientOnly: true });
      const b = await c.device("pres-b", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      c.view(a, sid);
      const vb = c.view(b, sid);
      a.setActivity(sid, true, false);
      await waitUntil("b sees a focused", () => (vb.presence.viewers ?? []).some((v) => v.device_id === a.deviceId && v.focused), 10_000, (fn) =>
        vb.on(fn),
      );
      c.check(true, "presence reflects focused viewer");
    },
  },
  {
    id: "tenant-isolation",
    title: "Cross-user isolation on WebSocket and HTTP /v2/sessions",
    async run(c) {
      const a = await c.device("owner", { clientOnly: true, user: 0 });
      const b = await c.device("stranger", { clientOnly: true, user: 1 });
      const sid = await a.createSession(c.env.target);
      const vb = c.view(b, sid);
      await waitUntil("foreign sub ended", () => vb.endedReason !== "", 10_000, (fn) => vb.on(fn));
      c.check(vb.endedReason === "not_found", "stranger subscription ends with not_found");
      const res = await c.http("GET", `/v2/sessions/${sid}`, { user: 1 });
      c.check(res.status === 404, `stranger GET /v2/sessions returned ${res.status}`);
    },
  },
  {
    id: "child-delegation",
    title: "Child execution delegation completes parent",
    async run(c) {
      const a = await c.device("parent", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      await a.submitText(sid, `call agent__${c.env.helper} {"task":"ping"}`);
      await waitUntil("delegation reply delivered", () => va.replies.size === 1, 15_000, (fn) => va.on(fn));
      c.check(va.lastReply().includes("done:"), "parent execution completed after child execution");
    },
  },
  {
    id: "fault-injection",
    title: "Chaos fault injection probe (/v2/debug/faults)",
    async run(c) {
      const probe = await c.http("GET", "/v2/debug/faults");
      if (probe.status !== 200) c.skip(`server fault injection disabled (GET /v2/debug/faults -> ${probe.status})`);
      const a = await c.device("chaos", { clientOnly: true });
      const sid = await a.createSession(c.env.target);
      const va = c.view(a, sid);
      const add = await c.http("POST", "/v2/debug/faults", { body: { kind: "worker_crash", session_id: sid, count: 1 } });
      c.check(add.status === 200 || add.status === 201, "fault rule registered");
      await a.submitText(sid, "recover after crash");
      await waitUntil("recovered reply", () => va.replies.size === 1, 20_000, (fn) => va.on(fn));
      c.check(va.lastReply().includes("recover after crash"), "worker recovered transparently from injected crash");
    },
  },
  {
    id: "delivery-replay",
    title: "Pure-v2 draft clearing on output_delivered, output_blocked, and execution_suspended",
    async run(c) {
      const v = new SessionView({ on: () => () => {} }, "s");
      const send = (seq, kind, fields) =>
        v.onNotice({ type: "event", sessionId: "s", event: { session_id: "s", seq: String(seq), [kind]: { exec_id: "e1", ...fields } } });
      send(1, "output_delivered", { params_json: b64(new TextEncoder().encode('{"text":"first"}')) });
      c.check(v.reply("e1") === "first", "initial output_delivered recorded");
      for (const [i, kind] of ["execution_suspended", "output_blocked", "output_delivered"].entries()) {
        v.onDelta({ exec_id: "e1", after_seq: String(i + 1), text: "draft" });
        c.check(v.draft.active === true, `draft active before ${kind}`);
        send(i + 2, kind, kind === "output_delivered" ? { params_json: b64(new TextEncoder().encode('{"text":"second"}')) } : {});
        c.check(v.draft.active === false, `draft cleared on ${kind}`);
        c.check(v.reply("e1") === (i === 2 ? "second" : "first"), `reply state right after ${kind}`);
      }
    },
  },
];

export async function runScenario(s, env, log = () => {}, timeoutMs = 60_000) {
  const start = Date.now();
  const c = new Context(env, log);
  let timer;
  try {
    await Promise.race([
      s.run(c),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`scenario ${s.id} timed out after ${timeoutMs}ms`)), timeoutMs);
      }),
    ]);
    return { ok: true, ms: Date.now() - start };
  } catch (err) {
    if (err instanceof SkipError) return { ok: true, skipped: true, reason: err.message, ms: Date.now() - start };
    return { ok: false, error: err?.message ?? String(err), ms: Date.now() - start };
  } finally {
    clearTimeout(timer);
    await c.cleanup();
  }
}
