// Yanshi Pure-L0 Inspector & Chaos Console entrypoint (/console).

import { MODES, SessionView, SimDevice, payloadOf } from "./device.js";
import { renderLedger } from "./ledger.js";
import { SCENARIOS, runScenario } from "./scenarios.js";
import { $, fill, h, jsonView, short, toast } from "./ui.js";

const wsProto = location.protocol === "https:" ? "wss:" : "ws:";
const defaultWs = `${wsProto}//${location.host}/v2/connect`;

const state = {
  tab: "sessions",
  wsUrl: defaultWs,
  httpBase: location.origin,
  targetId: "dev",
  targetVersion: "",
  token: "",
  businessLine: "",
  endUser: "console-user",
  device: null,
  sessions: [],
  activeSession: "",
  views: new Map(),
  selectedFact: null,
  nodes: [],
  faults: [],
  faultsEnabled: false,
  scenarioLogs: [],
  scenarioResults: new Map(),
};

function currentView() {
  return state.activeSession ? state.views.get(state.activeSession) : undefined;
}

function authHeaders() {
  const hdrs = { "Content-Type": "application/json" };
  if (state.token) hdrs.Authorization = `Bearer ${state.token}`;
  return hdrs;
}

function connectMain() {
  if (state.device) state.device.disconnect();
  const d = new SimDevice({
    url: state.wsUrl,
    deviceId: "inspector-ui",
    token: state.token,
    businessLine: state.businessLine,
    endUser: state.endUser,
    label: "L0 Inspector UI",
    kind: "browser",
    clientOnly: true,
  });
  d.on((ev) => {
    if (ev.type === "status") {
      renderTop();
      if (ev.online) void refreshMeta();
    }
  });
  state.device = d;
  d.connect();
  renderTop();
}

async function refreshMeta() {
  try {
    const r = await fetch(`${state.httpBase}/v2/targets`, { headers: authHeaders() });
    if (r.ok) {
      const data = await r.json();
      const list = Array.isArray(data) ? data : (data.targets ?? []);
      if (list.length && !list.some((t) => (t.id ?? t.target_id) === state.targetId)) {
        state.targetId = list[0].id ?? list[0].target_id ?? "dev";
      }
    }
  } catch {
    // Ignore probe errors when running offline.
  }
  try {
    const r = await fetch(`${state.httpBase}/v2/debug/faults`, { headers: authHeaders() });
    state.faultsEnabled = r.ok;
    if (r.ok) {
      const data = await r.json();
      state.faults = Array.isArray(data) ? data : (data.faults ?? []);
    }
  } catch {
    state.faultsEnabled = false;
  }
  render();
}

async function createNewSession() {
  if (!state.device?.online) {
    toast("Connect WebSocket first", "error");
    return;
  }
  try {
    const sid = await state.device.createSession(state.targetId, state.targetVersion);
    openSession(sid);
    toast(`Created session ${short(sid)}`, "ok");
  } catch (err) {
    toast(err.message, "error");
  }
}

function openSession(sid) {
  if (!state.sessions.includes(sid)) state.sessions.unshift(sid);
  state.activeSession = sid;
  if (!state.views.has(sid)) {
    const v = new SessionView(state.device, sid);
    v.on(() => {
      if (state.activeSession === sid) render();
    });
    state.views.set(sid, v);
    state.device.subscribe(sid, 0n);
  }
  state.device.setActivity(sid, true, false);
  render();
}

function renderTop() {
  const online = !!state.device?.online;
  const tabs = [
    ["sessions", "Sessions & Facts"],
    ["ledger", "Effect Ledger"],
    ["nodes", "Node Mesh"],
    ["chaos", "Chaos & Scenarios"],
  ];
  fill(
    $("top"),
    h("div", { class: "brand" }, "Yanshi", h("span", {}, "L0 v2")),
    h(
      "nav",
      { class: "tabs" },
      ...tabs.map(([id, label]) =>
        h(
          "button",
          {
            class: `tab ${state.tab === id ? "active" : ""}`,
            onclick: () => {
              state.tab = id;
              render();
            },
          },
          label,
        ),
      ),
    ),
    h("div", { class: "spacer" }),
    h("span", { class: `status-pill ${online ? "online" : ""}` }, online ? "WS ONLINE" : "WS OFFLINE"),
    h("button", { class: "primary", onclick: connectMain }, online ? "Reconnect" : "Connect"),
  );
}

function renderSessions() {
  const view = currentView();
  const targetInput = h("input", { class: "grow", value: state.targetId, placeholder: "target_id" });
  targetInput.addEventListener("change", () => (state.targetId = targetInput.value.trim() || "dev"));

  fill(
    $("sessions-side"),
    h("div", { class: "panel-head" }, "Sessions", h("button", { class: "primary", onclick: createNewSession }, "+ New")),
    h(
      "div",
      { class: "panel-body" },
      h("div", { class: "row", style: "margin-bottom:10px" }, h("span", { class: "muted mono" }, "target"), targetInput),
      ...state.sessions.map((sid) => {
        const v = state.views.get(sid);
        const active = v?.activeExecution();
        return h(
          "button",
          {
            class: `session-item ${sid === state.activeSession ? "active" : ""}`,
            onclick: () => openSession(sid),
          },
          h("span", { class: "mono" }, short(sid)),
          h("span", { class: "muted mono" }, active ? `${active.status} · e${active.epoch} r${active.stateRev}` : `${v?.events.length ?? 0} facts`),
        );
      }),
    ),
  );

  const input = h("input", { class: "grow", placeholder: "Submit input to target (e.g. 'stream 10' or 'ask Confirm?')" });
  const send = async () => {
    const txt = input.value.trim();
    if (!txt || !view) return;
    input.value = "";
    try {
      await state.device.submitText(view.sessionId, txt);
    } catch (err) {
      toast(err.message, "error");
    }
  };
  input.addEventListener("keydown", (e) => {
    if (e.key === "Enter") void send();
  });

  const activeExec = view?.activeExecution();
  const msgs = [];
  if (view) {
    for (const e of view.events) {
      const [kind, p] = payloadOf(e);
      if (kind === "input_accepted") {
        const txt = (p.input ?? []).map((b) => b?.text?.text ?? "").join("");
        msgs.push(h("div", { class: "msg user" }, h("div", { class: "muted mono" }, `#${e.seq} input_accepted`), txt));
      } else if (kind === "output_delivered") {
        msgs.push(
          h(
            "div",
            { class: "msg" },
            h("div", { class: "muted mono" }, `#${e.seq} output_delivered · ${short(p.exec_id ?? "")}`),
            view.reply(p.exec_id) || "(binary payload)",
          ),
        );
      } else if (kind === "output_blocked") {
        msgs.push(h("div", { class: "msg" }, h("span", { class: "badge FAILED_CONFIRMED" }, "BLOCKED"), ` ${p.reason ?? ""}`));
      }
    }
    if (view.draft.active) {
      msgs.push(
        h(
          "div",
          { class: "msg draft" },
          h("div", { class: "muted mono" }, `streaming draft · ${short(view.draft.execId)}`),
          view.draft.text,
        ),
      );
    }
  }

  fill(
    $("sessions-main"),
    h(
      "div",
      { class: "panel-head" },
      view ? `Session ${short(view.sessionId)}` : "Session Timeline",
      activeExec
        ? h(
            "button",
            {
              class: "danger",
              onclick: () => state.device.interrupt(view.sessionId, activeExec.execId),
            },
            `Interrupt e${activeExec.epoch}`,
          )
        : null,
    ),
    h("div", { class: "panel-body msg-list" }, ...(msgs.length ? msgs : [h("div", { class: "muted" }, "No messages yet.")])),
    view
      ? h("div", { class: "composer" }, input, h("button", { class: "primary", onclick: send }, "Send"))
      : null,
  );

  const facts = (view?.events ?? []).slice().reverse();
  fill(
    $("fact-drawer"),
    h("div", { class: "panel-head" }, `Immutable Facts (${facts.length})`),
    h(
      "div",
      { class: "panel-body" },
      ...facts.map((e) => {
        const [kind, p] = payloadOf(e);
        return h(
          "div",
          {
            class: "fact-row",
            onclick: () => {
              state.selectedFact = state.selectedFact === e.seq ? null : e.seq;
              renderSessions();
            },
          },
          h("div", { class: "row" }, h("span", { class: "mono" }, `#${e.seq}`), h("strong", {}, kind)),
          state.selectedFact === e.seq ? h("pre", { class: "json" }, jsonView(p, { open: 3 })) : null,
        );
      }),
    ),
  );
}

function renderLedgerTab() {
  fill(
    $("ledger-main"),
    h("div", { class: "panel-head" }, "3-State Effect Ledger & Pending Approvals"),
    h("div", { class: "panel-body" }, (() => {
      const box = h("div", {});
      renderLedger(box, currentView(), state.device);
      return box;
    })()),
  );
}

function addSimNode() {
  const id = `node-${state.nodes.length + 1}`;
  const d = new SimDevice({
    url: state.wsUrl,
    httpBase: state.httpBase,
    deviceId: id,
    token: state.token,
    businessLine: state.businessLine,
    endUser: state.endUser,
    label: `Sim Node ${state.nodes.length + 1}`,
    kind: "edge",
    capabilities: [
      { name: "echo_hw", description: "Sample low-risk capability", input_schema_json: '{"type":"object"}', idempotent: true, risk: "RISK_LOW" },
      { name: "wipe_cache", description: "Sample high-risk capability", input_schema_json: '{"type":"object"}', idempotent: true, risk: "RISK_HIGH" },
    ],
  });
  d.on(() => render());
  d.connect();
  state.nodes.push(d);
  render();
}

function renderNodesTab() {
  fill(
    $("nodes-main"),
    h("div", { class: "panel-head" }, "Device & Edge Node Mesh", h("button", { class: "primary", onclick: addSimNode }, "+ Add Simulated Node")),
    h(
      "div",
      { class: "panel-body" },
      state.nodes.length
        ? h(
            "table",
            { class: "yledger" },
            h("thead", {}, h("tr", {}, h("th", {}, "Node ID"), h("th", {}, "Status"), h("th", {}, "Mode"), h("th", {}, "Invocations"), h("th", {}, "Actions"))),
            h(
              "tbody",
              {},
              ...state.nodes.map((n) => {
                const sel = h("select", {}, ...MODES.map((m) => h("option", { value: m, selected: n.mode === m }, m)));
                sel.addEventListener("change", () => {
                  n.mode = sel.value;
                });
                return h(
                  "tr",
                  {},
                  h("td", { class: "mono" }, n.deviceId),
                  h("td", {}, h("span", { class: `badge ${n.online ? "SUCCEEDED" : "FAILED_CONFIRMED"}` }, n.online ? "ONLINE" : "OFFLINE")),
                  h("td", {}, sel),
                  h("td", { class: "mono" }, String(n.invocations.length)),
                  h(
                    "td",
                    {},
                    h("button", { onclick: () => (n.online ? n.disconnect() : n.connect()) }, n.online ? "Disconnect" : "Connect"),
                  ),
                );
              }),
            ),
          )
        : h("div", { class: "muted" }, "No simulated edge nodes attached yet."),
    ),
  );
}

async function runAllScenarios() {
  const env = {
    wsUrl: state.wsUrl,
    httpBase: state.httpBase,
    businessLine: state.businessLine,
    target: state.targetId,
    helper: "helper",
    users: [{ endUser: state.endUser, token: state.token }, { endUser: "other-user", token: "" }],
  };
  for (const s of SCENARIOS) {
    state.scenarioLogs.push(`RUN ${s.id}`);
    renderChaosTab();
    const res = await runScenario(s, env, (m) => state.scenarioLogs.push(`  ${m}`));
    state.scenarioResults.set(s.id, res);
    renderChaosTab();
  }
}

function renderChaosTab() {
  const faultKind = h("select", {}, h("option", { value: "worker_crash" }, "worker_crash"), h("option", { value: "model_error" }, "model_error"));
  const addFault = async () => {
    const body = { kind: faultKind.value, session_id: state.activeSession, count: 1 };
    const r = await fetch(`${state.httpBase}/v2/debug/faults`, { method: "POST", headers: authHeaders(), body: JSON.stringify(body) });
    if (r.ok) {
      toast("Fault rule added", "ok");
      await refreshMeta();
    } else {
      toast(`Failed to add fault (${r.status})`, "error");
    }
  };
  const clearFaults = async () => {
    await fetch(`${state.httpBase}/v2/debug/faults`, { method: "DELETE", headers: authHeaders() });
    await refreshMeta();
  };

  fill(
    $("chaos-main"),
    h("div", { class: "panel-head" }, "Chaos Fault Injection & Conformance Scenarios", h("button", { class: "primary", onclick: runAllScenarios }, "Run All Scenarios")),
    h(
      "div",
      { class: "panel-body" },
      h(
        "div",
        { class: "card-box" },
        h(
          "div",
          { class: "row" },
          h("strong", {}, "Server Fault Injection (/v2/debug/faults)"),
          h("span", { class: `badge ${state.faultsEnabled ? "SUCCEEDED" : "PENDING"}` }, state.faultsEnabled ? "ENABLED" : "DISABLED (-faults off)"),
          faultKind,
          h("button", { disabled: !state.faultsEnabled, onclick: addFault }, "Inject"),
          h("button", { class: "danger", disabled: !state.faultsEnabled, onclick: clearFaults }, "Clear"),
        ),
        state.faults.length ? h("pre", { class: "json" }, JSON.stringify(state.faults, null, 2)) : null,
      ),
      h(
        "table",
        { class: "yledger" },
        h("thead", {}, h("tr", {}, h("th", {}, "Scenario"), h("th", {}, "Description"), h("th", {}, "Status"), h("th", {}, "Duration"))),
        h(
          "tbody",
          {},
          ...SCENARIOS.map((s) => {
            const r = state.scenarioResults.get(s.id);
            const cls = !r ? "PENDING" : r.skipped ? "UNKNOWN" : r.ok ? "SUCCEEDED" : "FAILED_CONFIRMED";
            const label = !r ? "READY" : r.skipped ? "SKIP" : r.ok ? "PASS" : "FAIL";
            return h(
              "tr",
              {},
              h("td", { class: "mono" }, s.id),
              h("td", {}, s.title),
              h("td", {}, h("span", { class: `badge ${cls}` }, label)),
              h("td", { class: "mono" }, r ? `${r.ms} ms` : "—"),
            );
          }),
        ),
      ),
      state.scenarioLogs.length ? h("pre", { class: "json" }, state.scenarioLogs.slice(-40).join("\n")) : null,
    ),
  );
}

function render() {
  renderTop();
  $("view-sessions").hidden = state.tab !== "sessions";
  $("view-ledger").hidden = state.tab !== "ledger";
  $("view-nodes").hidden = state.tab !== "nodes";
  $("view-chaos").hidden = state.tab !== "chaos";
  if (state.tab === "sessions") renderSessions();
  else if (state.tab === "ledger") renderLedgerTab();
  else if (state.tab === "nodes") renderNodesTab();
  else renderChaosTab();
}

render();
connectMain();
