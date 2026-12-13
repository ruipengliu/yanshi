// 模拟设备：一条 Connection（ADR-0024）以 protojson 文本帧收发，可兼任 Node 与会话客户端
// （ADR-0024）。控制台自己收发帧以模拟提供 Capability 的设备，并复用网页 SDK 的通话与草稿处理。
//
// 与 SDK 保持一致的语义（便于用控制台验证网关）：
//   - 断线后自动重连，按各订阅最后收到的 seq 续订，丢弃 seq 不大于它的事件；
//   - 带 input_id 的提交在连接断开、结果未知时以同一 ID 重试；
//   - 调用按 call_id 去重（sdk/nodesdk.Executor）："执行中"先落账、再执行；重复投递时返回已有结果；
//     执行中崩溃后再次投递，幂等能力重新执行，否则返回 outcome unknown；结果在收到 ResultAck 之前，重连后重发。
//
// 本文件不依赖 DOM，可在浏览器与 Node.js 22+（全局 WebSocket）中运行：验证场景（scenarios.js）也在 make check 中运行。

// 浏览器走服务端的 SDK 路由，Node.js 验证场景直接加载打包文件。
const { Call, Draft, gatewayFromJSON, intersectStreamFeatures, nodeToJSON, replyText } = await import(import.meta.url.startsWith("file:") ? "../yanshi.js" : "/sdk/yanshi.js");

/** 连接在收到响应之前断开：结果未知。 */
export class DisconnectedError extends Error {
  constructor() {
    super("connection lost before response; outcome unknown");
    this.name = "DisconnectedError";
  }
}

/** 网关拒绝了请求；code 与 HTTP 状态码对应（invalid、not_found、conflict、rejected、quota_exceeded…）。 */
export class RequestError extends Error {
  constructor(code, message) {
    super(`${code}: ${message}`);
    this.name = "RequestError";
    this.code = code;
  }
}

export function newInputId() {
  return "in_" + randomHex(16);
}

export function randomHex(n) {
  const b = new Uint8Array(n);
  globalThis.crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

/** ask_user 调用派发时 ToolCallStarted 的 node_id：路由到用户本人（ADR-0025）。 */
export const USER_NODE = "@user";

export function deliveredText(output) {
  return replyText(gatewayFromJSON({ event: { output_delivered: output } }).msg.value);
}

/** 内容块中的文本。 */
export function textOf(blocks) {
  return (blocks ?? []).map((b) => b.text?.text ?? "").join("");
}

/** 事件记下的、已执行的卡片动作，没有时为 undefined（与网页 SDK 的 cardActionOf 同义，ADR-0032）：
 *  输入（RunRequested、Steered）中的 card_action，或 Run 等回答时作为回答的 ToolResult.card_action。 */
export function cardActionOf(e) {
  if (e.tool_result) return e.tool_result.card_action;
  return (e.run_requested?.input ?? e.steered?.input ?? []).find((b) => b.card_action)?.card_action;
}

/** 事件中的后台调用了结（设备结果或到期，ADR-0035），没有时为 undefined（与网页 SDK 的 backgroundResultOf 同义）：
 *  平台写在 RunRequested 或 Steered 的输入中，且是唯一的内容块。界面把它显示为平台的说明，而不是用户的气泡。 */
export function backgroundResultOf(e) {
  const input = e.run_requested?.input ?? e.steered?.input ?? [];
  return input.length === 1 ? input[0].background_result : undefined;
}

/** Event 的载荷种类（protojson 中 oneof 的字段名，如 "run_requested"）与载荷。 */
export function payloadOf(e) {
  for (const k of Object.keys(e)) {
    if (!["id", "session_id", "seq", "time", "envelope"].includes(k)) return [k, e[k]];
  }
  return ["", {}];
}

/** 执行方式：auto 按处理函数自动返回；manual 等待手工填写结果；error 返回错误；hang 不回应（观察超时）；
 *  crash 执行中"崩溃"——断开连接、留下"执行中"记录，之后自动重连（观察重新投递与去重）。 */
export const MODES = ["auto", "manual", "error", "hang", "crash"];

const obj = (properties = {}, required = []) => ({ type: "object", properties, required });
const str = (description = "") => (description ? { type: "string", description } : { type: "string" });

/** 设备上模拟应用的初始状态（按设备类型）。能力的处理函数读写它，界面据此显示"手机上多了一个闹钟"。 */
export function defaultApps(kind) {
  return {
    alarms: [],
    events: [],
    timers: [],
    sms: [],
    photos: [],
    music: { playing: "", volume: 40 },
    nav: { destination: "", eta: "" },
    climate: { temperature: 24, on: false },
    browser: { url: "" },
    heartRate: kind === "watch" ? 72 : 0,
    location:
      kind === "car"
        ? { city: "北京", place: "望京 SOHO 地库", lat: 39.996, lng: 116.481 }
        : { city: "北京", place: "中关村大街 27 号", lat: 39.9842, lng: 116.3076 },
  };
}

let seqNo = 0;
const nextId = (p) => `${p}${++seqNo}`;
const hhmm = (t) => {
  const m = /(\d{1,2})[:：点](\d{0,2})/.exec(String(t ?? ""));
  return m ? `${m[1].padStart(2, "0")}:${(m[2] || "00").padStart(2, "0")}` : String(t ?? "");
};

/**
 * 预置的 Capability。handler(args, device) 返回结果文本，或 {text, blocks}（blocks 为额外的内容块，如工件），
 * 可以是 Promise；抛出异常表示错误结果。处理函数修改 device.apps 后由 execute 通知界面刷新。
 * 设备的"文件"保存在 device.files 中，write_file 写入后 read_file 可读到。
 */
export const CAPABILITY_PRESETS = {
  read_file: {
    description: "读取设备上的文本文件",
    risk: "low",
    idempotent: true,
    schema: obj({ path: str() }, ["path"]),
    handler: (a, d) => {
      const f = d.files[a.path ?? ""];
      if (f === undefined) throw new Error(`no such file: ${a.path ?? ""}`);
      return f;
    },
  },
  list_dir: {
    description: "列出设备上的文件",
    risk: "low",
    idempotent: true,
    schema: obj(),
    handler: (_a, d) => Object.keys(d.files).sort().join("\n"),
  },
  write_file: {
    description: "在设备上写入文本文件",
    risk: "high",
    idempotent: false,
    schema: obj({ path: str(), content: str() }, ["path", "content"]),
    handler: (a, d) => {
      d.files[a.path ?? "untitled.txt"] = a.content ?? "";
      return `written: ${a.path ?? "untitled.txt"}`;
    },
  },
  open_url: {
    description: "在电脑的浏览器中打开网页",
    risk: "low",
    idempotent: true,
    schema: obj({ url: str("https 网址") }, ["url"]),
    handler: (a, d) => {
      d.apps.browser.url = a.url ?? "";
      return `opened ${a.url ?? ""}`;
    },
  },
  get_location: {
    description: "获取设备的当前位置",
    risk: "low",
    idempotent: true,
    schema: obj(),
    handler: (_a, d) => JSON.stringify(d.apps.location),
  },
  take_photo: {
    description: "用手机拍一张照片，返回图片",
    risk: "high",
    idempotent: false,
    schema: obj(),
    handler: async (_a, d, inv) => {
      const name = `IMG_${String(++d.counter).padStart(4, "0")}.png`;
      d.apps.photos.push({ name, at: Date.now() });
      if (!inv?.session_id || !d.cfg.httpBase) return `photo saved: ${name}`;
      const block = await d.uploadArtifact(inv.session_id, name, "image/png", await photoPNG(d.cfg.label ?? "", d.counter));
      d.apps.photos.at(-1).uri = block.media.uri;
      return { text: `photo saved: ${name}`, blocks: [block] };
    },
  },
  send_sms: {
    description: "从手机发送短信",
    risk: "high",
    idempotent: false,
    schema: obj({ to: str("号码或联系人"), text: str() }, ["to", "text"]),
    handler: (a, d) => {
      d.apps.sms.push({ to: a.to ?? "?", text: a.text ?? "", at: Date.now() });
      return `sent to ${a.to ?? "?"}`;
    },
  },
  set_alarm: {
    description: "在设备上设置闹钟",
    risk: "low",
    idempotent: false,
    schema: obj({ time: str("HH:MM"), label: str("备注"), repeat: str("不重复、每天、工作日或周末") }, ["time"]),
    handler: (a, d) => {
      const alarm = { id: nextId("alarm-"), time: hhmm(a.time), label: a.label ?? "", repeat: a.repeat || "不重复", enabled: true };
      d.apps.alarms.push(alarm);
      return JSON.stringify({ ok: true, alarm });
    },
  },
  list_alarms: {
    description: "列出设备上的闹钟",
    risk: "low",
    idempotent: true,
    schema: obj(),
    handler: (_a, d) => JSON.stringify(d.apps.alarms),
  },
  cancel_alarm: {
    description: "取消设备上的一个闹钟（按 ID 或时间）",
    risk: "low",
    idempotent: true,
    schema: obj({ id: str(), time: str("HH:MM") }),
    handler: (a, d) => {
      const before = d.apps.alarms.length;
      d.apps.alarms = d.apps.alarms.filter((x) => x.id !== a.id && x.time !== hhmm(a.time));
      if (d.apps.alarms.length === before) throw new Error("no such alarm");
      return "cancelled";
    },
  },
  create_event: {
    description: "在日历中创建日程",
    risk: "low",
    idempotent: false,
    schema: obj({ title: str(), start: str("YYYY-MM-DD HH:MM"), end: str("YYYY-MM-DD HH:MM"), place: str() }, ["title", "start"]),
    handler: (a, d) => {
      const ev = { id: nextId("event-"), title: a.title ?? "", start: a.start ?? "", end: a.end ?? "", place: a.place ?? "" };
      d.apps.events.push(ev);
      return JSON.stringify({ ok: true, event: ev });
    },
  },
  list_events: {
    description: "列出日历中的日程",
    risk: "low",
    idempotent: true,
    schema: obj(),
    handler: (_a, d) => JSON.stringify(d.apps.events),
  },
  start_timer: {
    description: "开始一个倒计时",
    risk: "low",
    idempotent: false,
    schema: obj({ minutes: { type: "number" }, label: str() }, ["minutes"]),
    handler: (a, d) => {
      const t = {
        id: nextId("timer-"),
        minutes: Number(a.minutes ?? 0),
        label: a.label ?? "",
        until: Date.now() + Number(a.minutes ?? 0) * 60_000,
      };
      d.apps.timers.push(t);
      return JSON.stringify({ ok: true, timer: t });
    },
  },
  get_heart_rate: {
    description: "读取手表测得的心率",
    risk: "low",
    idempotent: true,
    schema: obj(),
    handler: (_a, d) => {
      d.apps.heartRate = 64 + Math.floor(Math.random() * 20);
      return JSON.stringify({ bpm: d.apps.heartRate });
    },
  },
  play_music: {
    description: "播放音乐",
    risk: "low",
    idempotent: true,
    schema: obj({ query: str("歌名、歌手或风格") }, ["query"]),
    handler: (a, d) => {
      d.apps.music.playing = a.query ?? "";
      return `正在播放：${a.query ?? ""}`;
    },
  },
  set_volume: {
    description: "设置音量（0-100）",
    risk: "low",
    idempotent: true,
    schema: obj({ level: { type: "number" } }, ["level"]),
    handler: (a, d) => {
      d.apps.music.volume = Math.max(0, Math.min(100, Number(a.level ?? 40)));
      return `音量 ${d.apps.music.volume}`;
    },
  },
  navigate: {
    description: "车机导航到目的地",
    risk: "low",
    idempotent: true,
    schema: obj({ destination: str() }, ["destination"]),
    handler: (a, d) => {
      d.apps.nav = { destination: a.destination ?? "", eta: `${15 + Math.floor(Math.random() * 30)} 分钟` };
      return `已开始导航到 ${d.apps.nav.destination}，预计 ${d.apps.nav.eta}`;
    },
  },
  set_climate: {
    description: "设置车内空调温度",
    risk: "low",
    idempotent: true,
    schema: obj({ temperature: { type: "number" } }, ["temperature"]),
    handler: (a, d) => {
      d.apps.climate = { temperature: Number(a.temperature ?? 24), on: true };
      return `空调已设为 ${d.apps.climate.temperature}℃`;
    },
  },
  ping: {
    description: "回声：返回参数",
    risk: "low",
    idempotent: true,
    schema: obj(),
    handler: (a) => `pong ${JSON.stringify(a)}`,
  },
};

/** 设备类型的预置：标签、类型、图标、能力。手机与电脑的前三项能力是验证场景依赖的（scenarios.js）。 */
export const DEVICE_PRESETS = {
  phone: {
    label: "phone",
    kind: "phone",
    icon: "📱",
    title: "手机",
    capabilities: [
      "get_location",
      "take_photo",
      "send_sms",
      "set_alarm",
      "list_alarms",
      "cancel_alarm",
      "create_event",
      "list_events",
      "play_music",
    ],
  },
  desktop: {
    label: "macbook",
    kind: "desktop",
    icon: "💻",
    title: "电脑",
    capabilities: ["read_file", "list_dir", "write_file", "open_url"],
  },
  watch: {
    label: "watch",
    kind: "watch",
    icon: "⌚",
    title: "手表",
    capabilities: ["set_alarm", "list_alarms", "start_timer", "get_heart_rate"],
  },
  speaker: { label: "speaker", kind: "speaker", icon: "🔊", title: "音箱", capabilities: ["play_music", "set_volume", "set_alarm"] },
  car: { label: "car", kind: "car", icon: "🚗", title: "车机", capabilities: ["navigate", "set_climate", "play_music", "get_location"] },
  web: { label: "web", kind: "browser", icon: "🌐", title: "网页", clientOnly: true, capabilities: [] },
};

/** 新建设备时的默认文件。 */
export const DEFAULT_FILES = {
  "notes.txt": "会议纪要：周四下午三点评审 M3 设计。",
  "todo.txt": "1. 回复邮件\n2. 预订会议室",
  "budget.csv": "月份,收入,支出\n7,32000,21000\n8,32000,26500\n9,35000,24000",
};

/** 模拟照片：浏览器中画一张带标签与编号的图，Node.js 中是 1×1 的 PNG。 */
async function photoPNG(label, n) {
  if (typeof OffscreenCanvas !== "undefined") {
    const c = new OffscreenCanvas(480, 320);
    const g = c.getContext("2d");
    const grad = g.createLinearGradient(0, 0, 480, 320);
    grad.addColorStop(0, `hsl(${(n * 67) % 360} 70% 60%)`);
    grad.addColorStop(1, `hsl(${(n * 67 + 80) % 360} 70% 40%)`);
    g.fillStyle = grad;
    g.fillRect(0, 0, 480, 320);
    g.fillStyle = "rgba(255,255,255,.9)";
    g.font = "bold 36px system-ui, sans-serif";
    g.fillText(`📷 ${label} #${n}`, 32, 170);
    g.font = "20px system-ui, sans-serif";
    g.fillText(new Date().toLocaleString(), 32, 210);
    const blob = await c.convertToBlob({ type: "image/png" });
    return new Uint8Array(await blob.arrayBuffer());
  }
  return Uint8Array.from(atob("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="), (c) =>
    c.charCodeAt(0),
  );
}

export function b64(bytes) {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
}

/** 一个 Capability 的声明与执行方式。 */
function capability(name, overrides = {}) {
  const p = CAPABILITY_PRESETS[name] ?? {
    description: "",
    risk: "low",
    idempotent: false,
    schema: { type: "object", properties: {} },
    handler: (a) => `ok ${JSON.stringify(a)}`,
  };
  return { name, mode: "auto", delayMs: 0, ...p, ...overrides };
}

/**
 * SimDevice 是一台模拟设备的一条 Connection。listener 收到的通知：
 *   {type:"status"}、{type:"frame", dir:"in"|"out", msg, raw}、{type:"event", sessionId, event}、
 *   {type:"delta", delta}、{type:"presence", presence}、{type:"ended", sessionId, reason}、{type:"ledger", entry}、
 *   {type:"apps"}（模拟应用的状态变了）、{type:"streamCancelled", cancel}
 */
export class SimDevice {
  /**
   * @param {object} cfg url、httpBase（上传工件用）、deviceId、label、kind、businessLine、endUser、token、clientOnly、
   *   capabilities（名称或 {name, …覆盖}）、autoReconnect（默认 true）、files、apps
   */
  constructor(cfg) {
    this.cfg = { autoReconnect: true, hostApp: "yanshi-console", ...cfg };
    this.id = cfg.deviceId;
    this.capabilities = (cfg.capabilities ?? []).map((c) => (typeof c === "string" ? capability(c) : capability(c.name, c)));
    this.files = { ...(cfg.files ?? DEFAULT_FILES) };
    this.apps = cfg.apps ?? defaultApps(cfg.kind);
    this.counter = 0;
    /** "offline" | "connecting" | "online" */
    this.status = "offline";
    /** 网关分配的标签（Welcome.label）。 */
    this.label = "";
    this.lastError = "";
    this.connects = 0;
    /** session_id → {after, focused} */
    this.subs = new Map();
    /** call_id → 账本记录 */
    this.ledger = new Map();
    this.listeners = new Set();
    this.ws = null;
    this.features = undefined;
    this.legacyHello = false;
    this.calls = new Map();
    this.pending = new Map();
    this.waiters = [];
    this.nextId = 0;
    this.wanted = false;
    this.backoff = 300;
    this.timer = null;
  }

  on(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  emit(n) {
    for (const fn of this.listeners) {
      try {
        fn(n);
      } catch (e) {
        console.error(e);
      }
    }
  }

  setStatus(s, err = "") {
    this.status = s;
    if (err) this.lastError = err;
    this.emit({ type: "status" });
  }

  get online() {
    return this.status === "online";
  }

  /** 连接；断开后按 autoReconnect 自动重连，直到 disconnect。 */
  connect() {
    this.wanted = true;
    clearTimeout(this.timer);
    if (this.ws) return;
    this.open();
  }

  /** 断开且不再重连。crash 为 true 时模拟进程被杀：执行中的调用留下"执行中"记录。 */
  disconnect({ crash = false } = {}) {
    this.wanted = false;
    clearTimeout(this.timer);
    this.close(crash);
  }

  /** 模拟网络中断：断开后按退避自动重连（不改变 autoReconnect 的意愿）。 */
  drop({ crash = false } = {}) {
    this.close(crash);
  }

  close(crash) {
    if (crash) this.crashExecutions();
    const ws = this.ws;
    if (ws) {
      try {
        ws.close(4000, crash ? "crash" : "client closed");
      } catch {
        // 已关闭。
      }
      this.detach(ws, crash ? "crash" : "closed");
    }
  }

  open() {
    this.setStatus("connecting");
    let ws;
    try {
      ws = new WebSocket(this.cfg.url);
    } catch (e) {
      this.setStatus("offline", String(e));
      this.scheduleReconnect();
      return;
    }
    this.ws = ws;
    let welcomed = false;
    const offerFeatures = !this.legacyHello;
    let offer;
    ws.onopen = () => {
      const hello = this.hello(offerFeatures);
      const f = hello.stream_features;
      if (f) offer = { version: f.version, receivedAck: f.received_ack, renderedSampleAck: f.rendered_sample_ack };
      this.sendNow(ws, { hello });
    };
    ws.onmessage = (ev) => {
      if (this.ws !== ws) return;
      let m;
      try {
        m = JSON.parse(typeof ev.data === "string" ? ev.data : new TextDecoder().decode(ev.data));
      } catch {
        this.emit({ type: "frame", dir: "in", msg: null, raw: String(ev.data) });
        return;
      }
      this.emit({ type: "frame", dir: "in", msg: m });
      if (!welcomed) {
        if (!m.welcome) {
          this.lastError = "expected welcome";
          ws.close(1002, "expected welcome");
          return;
        }
        welcomed = true;
        const welcome = gatewayFromJSON({ welcome: m.welcome }).msg.value;
        this.features = intersectStreamFeatures(offer, welcome.streamFeatures);
        this.label = m.welcome.label ?? "";
        this.connects++;
        this.backoff = 300;
        this.attach(ws);
        return;
      }
      this.handle(m);
    };
    ws.onerror = () => {};
    ws.onclose = (ev) => {
      if (this.ws !== ws) return;
      const why = ev.reason ? `${ev.code} ${ev.reason}` : `closed (${ev.code})`;
      if (!welcomed && offerFeatures && ev.code === 1008) {
        this.legacyHello = true;
        this.detach(ws, why);
        if (this.wanted) this.connect();
        return;
      }
      this.detach(ws, why);
    };
  }

  hello(offerFeatures = !this.legacyHello) {
    const c = this.cfg;
    return {
      node_id: c.deviceId,
      token: c.token ?? "",
      business_line: c.businessLine ?? "",
      end_user: c.endUser ?? "",
      label: c.label ?? "",
      kind: c.kind ?? "",
      host_app: c.hostApp,
      sdk_version: "console/1",
      client_only: !!c.clientOnly,
      ...(offerFeatures && {
        stream_features: { version: 1, received_ack: true, rendered_sample_ack: typeof globalThis.AudioContext === "function" },
      }),
      capabilities: c.clientOnly
        ? []
        : this.capabilities.map((x) => ({
            name: x.name,
            description: x.description,
            input_schema_json: JSON.stringify(x.schema ?? { type: "object", properties: {} }),
            idempotent: !!x.idempotent,
            risk: x.risk === "high" ? "RISK_HIGH" : "RISK_LOW",
            timeout_seconds: x.timeoutSeconds ?? 0,
          })),
    };
  }

  attach(ws) {
    for (const [sid, sub] of this.subs) {
      this.sendNow(ws, { subscribe: { session_id: sid, after_seq: String(sub.after) } });
      if (sub.focused) this.sendNow(ws, { activity: { session_id: sid, focused: true } });
    }
    // 尚未被确认的结果：网关可能没有收到，重发（网关对已写入的结果幂等）。
    for (const e of this.ledger.values()) {
      if (e.state === "done" && !e.acked) this.sendResult(e);
    }
    this.setStatus("online");
    const waiters = this.waiters;
    this.waiters = [];
    for (const w of waiters) w.resolve();
  }

  detach(ws, why) {
    if (this.ws !== ws) return;
    ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
    this.ws = null;
    this.features = undefined;
    for (const call of this.calls.values()) this.invokeCall(() => call._ended("disconnected"));
    this.calls.clear();
    const pending = [...this.pending.values()];
    this.pending.clear();
    for (const p of pending) p.reject(new DisconnectedError());
    this.setStatus("offline", why);
    this.scheduleReconnect();
  }

  scheduleReconnect() {
    if (!this.wanted || !this.cfg.autoReconnect) {
      if (!this.wanted) {
        for (const w of this.waiters) w.reject(new Error("device disconnected"));
        this.waiters = [];
      }
      return;
    }
    clearTimeout(this.timer);
    const delay = this.backoff;
    this.backoff = Math.min(this.backoff * 2, 5000);
    this.timer = setTimeout(() => {
      if (this.wanted && !this.ws) this.open();
    }, delay);
  }

  sendNow(ws, m) {
    ws.send(JSON.stringify(m));
    this.emit({ type: "frame", dir: "out", msg: m });
  }

  /** 原样发送一条 NodeMessage（protojson 对象）；未连接时抛出异常。 */
  sendRaw(m) {
    if (!this.ws || this.ws.readyState !== 1) throw new Error("not connected");
    this.sendNow(this.ws, m);
  }

  send(m) {
    if (this.online) this.sendNow(this.ws, m);
  }

  /** 等待连接建立（Welcome）。 */
  ready(timeoutMs = 10_000) {
    if (this.online) return Promise.resolve();
    return withTimeout(
      new Promise((resolve, reject) => this.waiters.push({ resolve, reject })),
      timeoutMs,
      `${this.cfg.label}: not connected`,
    );
  }

  handle(m) {
    if (m.event) {
      const e = m.event;
      const sub = this.subs.get(e.session_id);
      const seq = BigInt(e.seq ?? 0);
      // 重新订阅与旧订阅的残留可能重叠：只接受更新的事件。
      if (!sub || seq <= sub.after) return;
      sub.after = seq;
      this.emit({ type: "event", sessionId: e.session_id, event: e });
    } else if (m.delta) {
      this.emit({ type: "delta", sessionId: m.delta.session_id, delta: m.delta });
    } else if (m.presence) {
      this.emit({ type: "presence", sessionId: m.presence.session_id, presence: m.presence });
    } else if (m.subscription_ended) {
      const { session_id: sid, reason } = m.subscription_ended;
      this.subs.delete(sid);
      this.emit({ type: "ended", sessionId: sid, reason });
    } else if (m.response) {
      const r = m.response;
      const p = this.pending.get(r.request_id);
      this.pending.delete(r.request_id);
      if (!p) return;
      if (r.error) p.reject(new RequestError(r.error.code, r.error.message ?? ""));
      else p.resolve(r);
    } else if (m.invoke) {
      this.onInvoke(m.invoke);
    } else if (m.cancel) {
      const e = this.ledger.get(m.cancel.call_id);
      if (e) {
        e.cancelled = true;
        if (e.state === "executing" || e.state === "awaiting") e.state = "cancelled";
        this.emit({ type: "ledger", entry: e });
      }
    } else if (m.call_event) {
      const call = this.calls.get(m.call_event.call_id);
      if (call) this.invokeCall(() => call._event(gatewayFromJSON({ call_event: m.call_event }).msg.value));
    } else if (m.stream_cancelled && this.features) {
      const cancel = gatewayFromJSON({ stream_cancelled: m.stream_cancelled }).msg.value;
      const call = [...this.calls.values()].find((call) => call.streamId === cancel.streamId);
      if (call) this.invokeCall(() => call._cancel(cancel));
      else this.emit({ type: "streamCancelled", cancel });
    } else if (m.result_ack) {
      const e = this.ledger.get(m.result_ack.call_id);
      if (e) {
        e.acked = true;
        this.emit({ type: "ledger", entry: e });
      }
    }
  }

  // —— 会话客户端 ——

  /** 订阅 Session 中 seq 大于 after 的事件；重连后自动续订。 */
  subscribe(sessionId, after = 0n) {
    const prev = this.subs.get(sessionId);
    this.subs.set(sessionId, { after: BigInt(after), focused: prev?.focused ?? false });
    this.send({ subscribe: { session_id: sessionId, after_seq: String(after) } });
  }

  unsubscribe(sessionId) {
    this.subs.delete(sessionId);
    this.send({ unsubscribe: { session_id: sessionId } });
  }

  setActivity(sessionId, focused, typing = false) {
    const sub = this.subs.get(sessionId);
    if (!sub) return;
    sub.focused = focused;
    this.send({ activity: { session_id: sessionId, focused, typing } });
  }

  /**
   * 发出一个 ClientRequest（op 为 {create_session: …} 之类），等待响应。30 秒没有响应时以超时失败，结果未知：
   * 提交输入的调用方应以同一 input_id 重试（chat.js 保留发送失败的草稿与它的 input_id）。
   */
  async request(op, { dropAfterSend = false } = {}) {
    await this.ready();
    const request_id = `r${++this.nextId}`;
    const p = new Promise((resolve, reject) => this.pending.set(request_id, { resolve, reject }));
    this.sendNow(this.ws, { request: { request_id, ...op } });
    // 演示"请求已发出、响应没回来"：发出后立即断开，结果未知。
    if (dropAfterSend) this.drop();
    try {
      return await withTimeout(p, 30_000, `${this.cfg.label}: request ${request_id} timed out; outcome unknown`);
    } finally {
      // 超时后不再等它：迟到的响应找不到记录即丢弃，记录也不会一直留在 pending 里。
      this.pending.delete(request_id);
    }
  }

  async createSession(agent, version = "") {
    const r = await this.request({ create_session: { agent, agent_version: version } });
    return r.session_id;
  }

  /**
   * 提交一段文本：有活跃 Run 时作为插话，Run 等待回答时作为回答，否则开启新 Run。连接在响应之前断开时，
   * 以同一 input_id 重试（inputId 为空串时不去重、不重试）。
   */
  async submit(sessionId, text, { inputId = newInputId(), uiContext, dropAfterSend = false } = {}) {
    const input = [{ text: { text } }];
    if (uiContext) input.push({ ui_context: uiContext });
    return this.submitInput(sessionId, input, { inputId, dropAfterSend });
  }

  /** 提交任意内容块（protojson）：文本、工件（media）、界面上下文、卡片动作。语义同 submit。 */
  async submitInput(sessionId, input, { inputId = newInputId(), dropAfterSend = false } = {}) {
    let drop = dropAfterSend;
    for (;;) {
      try {
        const r = await this.request({ submit: { session_id: sessionId, input, input_id: inputId } }, { dropAfterSend: drop });
        return {
          runId: r.run_id ?? "",
          steered: !!r.steered,
          answered: r.answered ?? "",
          duplicate: !!r.duplicate,
          inputId,
        };
      } catch (e) {
        drop = false;
        if (e instanceof DisconnectedError && inputId !== "" && this.wanted) continue;
        throw e;
      }
    }
  }

  /**
   * 提交卡片动作（ADR-0077）：a 为 {card_id, call_id, action, values, seq}。同一版卡片上的同一动作
   * 只生效一次，重复点击返回 duplicate。
   */
  submitCardAction(sessionId, a) {
    const action = { card_id: a.card_id, call_id: a.call_id, action: a.action, values: a.values ?? {}, seq: String(a.seq ?? 0) };
    return this.submitInput(sessionId, [{ card_action: action }]);
  }

  /** 把字节上传为 Session 的工件（HTTP API），返回引用它的 media 内容块。 */
  async uploadArtifact(sessionId, name, mimeType, bytes) {
    const headers = { "Content-Type": mimeType || "application/octet-stream" };
    if (this.cfg.token) headers.Authorization = `Bearer ${this.cfg.token}`;
    const url = `${this.cfg.httpBase}/v1/sessions/${encodeURIComponent(sessionId)}/artifacts?name=${encodeURIComponent(name)}`;
    const res = await fetch(url, { method: "POST", headers, body: bytes });
    const text = await res.text();
    if (!res.ok) throw new Error(`upload ${name}: ${res.status} ${text}`);
    const m = JSON.parse(text);
    return { media: { mime_type: m.mime_type, uri: m.uri, name: m.name, size: String(m.size) } };
  }

  /** 识别一段录音（HTTP API，docs/guides/speech.md），返回文字；没有话语时为空。不写日志：文字由调用方作为输入提交。 */
  async transcribe(sessionId, wav) {
    const res = await this.http("POST", `/v1/sessions/${encodeURIComponent(sessionId)}/transcriptions`, wav, "audio/wav");
    return JSON.parse(await res.text()).text ?? "";
  }

  /** 把 Run 的回复合成为语音，返回 audio/wav 的 Blob。 */
  async speak(sessionId, runId) {
    const res = await this.http("POST", `/v1/sessions/${encodeURIComponent(sessionId)}/runs/${encodeURIComponent(runId)}/speech`);
    return res.blob();
  }

  async http(method, path, body, mimeType) {
    const headers = mimeType ? { "Content-Type": mimeType } : {};
    if (this.cfg.token) headers.Authorization = `Bearer ${this.cfg.token}`;
    const res = await fetch(`${this.cfg.httpBase}${path}`, { method, headers, body });
    if (!res.ok) {
      const text = await res.text();
      let msg = text;
      try {
        msg = JSON.parse(text).error ?? text;
      } catch {}
      throw new Error(`${res.status} ${msg}`);
    }
    return res;
  }

  // —— Call（全双工语音，ADR-0076）——

  invokeCall(fn) {
    try {
      fn();
    } catch (e) {
      console.error(e);
    }
  }

  startCall(sessionId, handler) {
    if (!this.online) throw new DisconnectedError();
    const id = "call-" + randomHex(8);
    const ws = this.ws;
    const call = new Call(id, sessionId, handler, (m) => {
      if (this.ws !== ws) return;
      const json = nodeToJSON(m);
      // 麦克风每 20 ms 一帧，不进帧列表。
      if (m.msg.case === "callAudio") ws.send(JSON.stringify(json));
      else this.sendNow(ws, json);
    }, (fn) => this.invokeCall(fn));
    this.calls.set(id, call);
    call._onEnd = () => this.calls.delete(id);
    call._start(this.features);
    return call;
  }

  interrupt(sessionId, runId) {
    return this.request({ interrupt: { session_id: sessionId, run_id: runId } });
  }

  decide(sessionId, callId, approve) {
    return this.request({ decide: { session_id: sessionId, call_id: callId, approve } });
  }

  answer(sessionId, callId, { selected = [], values = {}, text = "" } = {}) {
    return this.request({ answer: { session_id: sessionId, call_id: callId, selected, values, text } });
  }

  closeSession(sessionId, reason = "") {
    return this.request({ close: { session_id: sessionId, reason } });
  }

  /** 取消一个未了结的后台调用（ADR-0035）：设备上线后不再执行，不开启新 Run；已了结时为 conflict。 */
  cancelBackground(sessionId, callId) {
    return this.request({ cancel_background: { session_id: sessionId, call_id: callId } });
  }

  // —— Node：执行调用 ——

  capabilityByName(name) {
    return this.capabilities.find((c) => c.name === name);
  }

  onInvoke(inv) {
    let e = this.ledger.get(inv.call_id);
    if (!e) {
      e = {
        callId: inv.call_id,
        sessionId: inv.session_id,
        runId: inv.run_id,
        capability: inv.capability,
        args: inv.arguments_json ?? "{}",
        deadline: inv.deadline ?? "",
        state: "new",
        deliveries: 0,
        executions: 0,
        result: "",
        isError: false,
        acked: false,
        cancelled: false,
        crashed: false,
      };
      this.ledger.set(e.callId, e);
    }
    e.deliveries++;
    switch (e.state) {
      case "done":
        // 重复投递：返回已有结果，不重复执行。
        this.sendResult(e);
        break;
      case "executing":
      case "awaiting":
        // 正在执行（同一进程内的重复投递）：完成时发送结果。
        break;
      case "started": {
        // 上次执行中"崩溃"：结果未知。
        const cap = this.capabilityByName(e.capability);
        if (cap?.idempotent) this.execute(e, cap, true);
        else this.finish(e, "outcome unknown: the device stopped while executing this call", true, [], "OUTCOME_KNOWLEDGE_UNKNOWN");
        break;
      }
      default:
        this.execute(e, this.capabilityByName(e.capability), false);
    }
    this.emit({ type: "ledger", entry: e });
  }

  execute(e, cap, retry) {
    if (!cap) {
      this.finish(e, `unknown capability ${e.capability}`, true);
      return;
    }
    // 先记下"执行中"再执行（sdk/nodesdk.Executor 的顺序）：崩溃后据此判断结果未知。
    e.state = "executing";
    e.executions++;
    const mode = retry && cap.mode === "crash" ? "auto" : cap.mode;
    this.emit({ type: "ledger", entry: e });
    switch (mode) {
      case "manual":
        e.state = "awaiting";
        return;
      case "hang":
        return;
      case "crash":
        if (!e.crashed) {
          e.crashed = true;
          // 执行到一半进程被杀：断开连接（"执行中"记录留下），随后自动重连，网关重新投递。
          setTimeout(() => this.drop({ crash: true }), 50);
          return;
        }
        break;
      case "error":
        setTimeout(() => this.finish(e, `simulated failure in ${cap.name}`, true), cap.delayMs ?? 0);
        return;
    }
    setTimeout(async () => {
      if (e.state !== "executing") return;
      let args = {};
      try {
        args = JSON.parse(e.args || "{}");
      } catch {
        // 参数不是 JSON：按空对象处理。
      }
      try {
        const out = await cap.handler(args, this, { session_id: e.sessionId, run_id: e.runId, call_id: e.callId });
        this.emit({ type: "apps" });
        if (out && typeof out === "object") this.finish(e, String(out.text ?? ""), false, out.blocks ?? []);
        else this.finish(e, String(out), false);
      } catch (err) {
        this.finish(e, err instanceof Error ? err.message : String(err), true);
      }
    }, cap.delayMs ?? 0);
  }

  /** 完成一次调用（manual 模式下由界面调用）。blocks 是文本之外的内容块（如工件）。 */
  finish(e, text, isError, blocks = [], outcome) {
    if (typeof e === "string") e = this.ledger.get(e);
    if (!e || e.state === "done") return;
    e.state = "done";
    e.result = text;
    e.blocks = blocks;
    e.isError = isError;
    e.outcome = outcome ?? (isError ? "OUTCOME_KNOWLEDGE_FAILED_CONFIRMED" : "OUTCOME_KNOWLEDGE_SUCCEEDED");
    this.sendResult(e);
    this.emit({ type: "ledger", entry: e });
  }

  sendResult(e) {
    this.send({ result: { call_id: e.callId, content: [{ text: { text: e.result } }, ...(e.blocks ?? [])], is_error: e.isError, outcome_knowledge: e.outcome } });
  }

  crashExecutions() {
    for (const e of this.ledger.values()) {
      if (e.state === "executing" || e.state === "awaiting") {
        e.state = "started";
        this.emit({ type: "ledger", entry: e });
      }
    }
  }
}

/**
 * SessionView 是一台设备上一个 Session 的视图：已提交的事件、正在生成的草稿、待审批与待回答的提问、在场设备。
 * 草稿规则同网页 SDK 的 Draft（ADR-0024）。
 */
export class SessionView {
  constructor(device, sessionId) {
    this.device = device;
    this.sessionId = sessionId;
    this.events = [];
    this.deltas = [];
    this.draft = new Draft();
    this.presence = [];
    this.ended = "";
    this.listeners = new Set();
    this.off = device.on((n) => this.onNotice(n));
  }

  dispose() {
    this.off();
  }

  on(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  changed(kind) {
    for (const fn of this.listeners) fn(kind);
  }

  onNotice(n) {
    if (n.type === "streamCancelled") {
      if (this.draft.onStreamCancelled(n.cancel)) this.changed("draft");
      return;
    }
    if (n.sessionId !== this.sessionId) return;
    switch (n.type) {
      case "event":
        this.events.push(n.event);
        this.onEvent(n.event);
        this.changed("event");
        break;
      case "delta":
        this.deltas.push(n.delta);
        if (this.onDelta(n.delta)) this.changed("draft");
        break;
      case "presence":
        this.presence = n.presence.viewers ?? [];
        this.changed("presence");
        break;
      case "ended":
        this.ended = n.reason;
        this.changed("ended");
        break;
    }
  }

  onDelta(d) {
    return this.draft.onDelta(gatewayFromJSON({ delta: d }).msg.value);
  }

  onEvent(e) {
    const [kind] = payloadOf(e);
    if (["assistant_message", "output_delivered", "output_blocked", "run_suspended", "run_completed", "run_failed", "run_interrupted"].includes(kind)) {
      this.draft.onEvent(gatewayFromJSON({ event: e }).msg.value);
    }
  }

  /** 种类为 kind 的事件载荷（带 seq）。 */
  payloads(kind) {
    return this.events.filter((e) => payloadOf(e)[0] === kind).map((e) => ({ seq: BigInt(e.seq), ...e[kind] }));
  }

  /** 尚未结束的 Run（没有 completed、failed、interrupted）。 */
  activeRun() {
    const done = new Set(
      [...this.payloads("run_completed"), ...this.payloads("run_failed"), ...this.payloads("run_interrupted")].map((p) => p.run_id),
    );
    const runs = this.payloads("run_requested").filter((r) => !done.has(r.run_id));
    return runs.at(-1)?.run_id ?? "";
  }

  /** 待审批的调用：{callId, runId, summary, capability}。 */
  pendingApprovals() {
    const decided = new Set(this.payloads("approval_decided").map((p) => p.call_id));
    const resulted = new Set(this.payloads("tool_result").map((p) => p.call_id));
    const ended = this.endedRuns();
    return this.payloads("approval_requested")
      .filter((p) => !decided.has(p.call_id) && !resulted.has(p.call_id) && !ended.has(p.run_id))
      .map((p) => ({ callId: p.call_id, runId: p.run_id, summary: p.summary ?? "", capability: this.callCapability(p.call_id) }));
  }

  /**
   * 待回答的 ask_user 提问：{callId, runId, question, options, multiple, fields}。提问派发给用户
   * （ToolCallStarted{node_id: "@user"}）之后才算待回答：Worker 按顺序一次推进一个调用，模型同一轮返回"委托 + ask_user"
   * 时，提问要等委托结束才派发，在那之前回答会被服务端拒绝。
   */
  pendingQuestions() {
    const resulted = new Set(this.payloads("tool_result").map((p) => p.call_id));
    const dispatched = new Set(
      this.payloads("tool_call_started")
        .filter((p) => p.node_id === USER_NODE)
        .map((p) => p.call_id),
    );
    const ended = this.endedRuns();
    const out = [];
    for (const m of this.payloads("assistant_message")) {
      for (const c of m.tool_calls ?? []) {
        if (c.capability !== "ask_user" || !dispatched.has(c.call_id) || resulted.has(c.call_id) || ended.has(m.run_id)) continue;
        let a = {};
        try {
          a = JSON.parse(c.arguments_json ?? "{}");
        } catch {
          // 参数不合法的提问不会到达用户。
        }
        out.push({
          callId: c.call_id,
          runId: m.run_id,
          question: a.question ?? "",
          options: a.options ?? [],
          multiple: !!a.multiple,
          fields: a.fields ?? [],
        });
      }
    }
    return out;
  }

  endedRuns() {
    return new Set(
      [...this.payloads("run_completed"), ...this.payloads("run_failed"), ...this.payloads("run_interrupted")].map((p) => p.run_id),
    );
  }

  callCapability(callId) {
    for (const m of this.payloads("assistant_message")) {
      for (const c of m.tool_calls ?? []) if (c.call_id === callId) return c.capability;
    }
    return "";
  }

  /** 展示过的卡片：card_id → {card, seq}，同一 card_id 只保留最新一版（ADR-0032）。 */
  cards() {
    const out = new Map();
    for (const e of this.events) {
      for (const b of e.tool_result?.content ?? []) {
        if (b.card) out.set(b.card.card_id, { card: b.card, seq: BigInt(e.seq) });
      }
    }
    return out;
  }

  /** 已执行过的卡片动作："<call_id>/<action>"（任一设备提交的，含作为提问回答的，见 cardActionOf）。 */
  cardActions() {
    const out = new Set();
    for (const e of this.events) {
      const a = cardActionOf(e);
      if (a) out.add(`${a.call_id}/${a.action}`);
    }
    return out;
  }

  /**
   * 未了结的后台调用（ADR-0035）：{callId, runId, capability, nodeId, deadline}，按截止时间排序。带 backgrounded 的
   * ToolResult 使调用转入后台；输入中的 background_result（设备结果或到期）与 BackgroundCancelled 了结它。规则同网页 SDK 的
   * BackgroundCalls。
   */
  backgroundCalls() {
    const open = new Map();
    for (const e of this.events) {
      const r = e.tool_result;
      if (r?.backgrounded) {
        open.set(r.call_id, {
          callId: r.call_id,
          runId: r.run_id,
          capability: this.callCapability(r.call_id),
          nodeId: r.backgrounded.node_id,
          deadline: r.backgrounded.deadline ?? "",
        });
      }
      const settled = backgroundResultOf(e)?.call_id ?? e.background_cancelled?.call_id;
      if (settled) open.delete(settled);
    }
    return [...open.values()].sort((a, b) => Date.parse(a.deadline) - Date.parse(b.deadline));
  }

  /** 委托（ADR-0031）：ToolCallStarted 的 node_id 为 "@agent/<子 Session>"。 */
  delegations() {
    return this.payloads("tool_call_started")
      .filter((p) => (p.node_id ?? "").startsWith("@agent/"))
      .map((p) => ({
        callId: p.call_id,
        runId: p.run_id,
        childSessionId: p.node_id.slice("@agent/".length),
        agent: this.callCapability(p.call_id).replace(/^agent__/, ""),
      }));
  }

  /**
   * 进行中的委托：该调用还没有结果、所属 Run 也没有结束；或已转入后台（ADR-0058）、尚未了结（后台结果、到期、取消），
   * 这时父 Run 不再等它，子 Session 中的提问与审批仍待处理。
   */
  activeDelegations() {
    const results = this.payloads("tool_result");
    const resulted = new Set(results.filter((p) => !p.backgrounded).map((p) => p.call_id));
    const backgrounded = new Set(results.filter((p) => p.backgrounded).map((p) => p.call_id));
    const open = new Set(this.backgroundCalls().map((b) => b.callId));
    const ended = this.endedRuns();
    return this.delegations().filter((d) =>
      backgrounded.has(d.callId) ? open.has(d.callId) : !resulted.has(d.callId) && !ended.has(d.runId),
    );
  }

  /** 已收到的最后一个事件的 seq：重新订阅时从这里续传。 */
  lastSeq() {
    return BigInt(this.events.at(-1)?.seq ?? 0);
  }

  /**
   * 本 Session 与进行中的委托（递归）里等待用户的审批与提问：{approvals, questions}，每项另带 sessionId（审批或回答发往的
   * Session）、agent（子 Agent 名）与 via（经由本 Session 的哪个直接委托的子 Session；本 Session 的这两项为空）。子 Run 的
   * 审批与 ask_user 路由到用户本人，但写在子 Session 里（ADR-0031），父 Session 的界面不一并展示，
   * 父 Run 就一直等着委托。childView(sid) 返回子 Session 的视图（由调用方订阅），返回空时跳过。
   */
  pendingWithDelegations(childView) {
    const approvals = [];
    const questions = [];
    const seen = new Set();
    const walk = (v, agent, via) => {
      if (seen.has(v.sessionId)) return;
      seen.add(v.sessionId);
      for (const a of v.pendingApprovals()) approvals.push({ ...a, sessionId: v.sessionId, agent, via });
      for (const q of v.pendingQuestions()) questions.push({ ...q, sessionId: v.sessionId, agent, via });
      for (const d of v.activeDelegations()) {
        const cv = childView?.(d.childSessionId);
        if (cv) walk(cv, d.agent, via || d.childSessionId);
      }
    };
    walk(this, "", "");
    return { approvals, questions };
  }

  /**
   * 输入框里的文字应作为哪个提问的回答（以 answer 的 text 发往它的 sessionId）：本 Session 自己没有待回答的提问、进行中的委托
   * 里恰好一个待回答的提问时返回它，否则返回 undefined，文字照旧提交给本 Session（本 Session 自己的提问由服务端把文字当作
   * 回答）。规则与网页 SDK 的 PendingTracker.typedAnswerTarget 相同：answer 按 call_id 去重，不跨 Session 写入，所以由
   * 客户端选定发往哪个 Session，而不是让服务端沿委托链转发父 Session 的输入（ADR-0031）。
   */
  typedAnswerTarget(childView) {
    if (this.pendingQuestions().length) return undefined;
    const { questions } = this.pendingWithDelegations(childView);
    return questions.length === 1 ? questions[0] : undefined;
  }

  /** Run 的终态事件（run_completed、run_failed、run_interrupted），尚未结束时为 undefined。 */
  runEnd(runId) {
    for (const k of ["run_completed", "run_failed", "run_interrupted"]) {
      const p = this.payloads(k).find((x) => x.run_id === runId);
      if (p) return { kind: k, ...p };
    }
    return undefined;
  }

  /** Run 的最后一条助手消息文本。 */
  reply(runId) {
    for (let i = this.events.length - 1; i >= 0; i--) {
      const e = this.events[i];
      if ((e.assistant_message ?? e.output_delivered)?.run_id !== runId) continue;
      const text = replyText(gatewayFromJSON({ event: e }).msg.value);
      if (text !== undefined) return text;
    }
    return "";
  }

  /** 等待 pred() 为真（每次视图变化时检查）。this.signal（AbortSignal，验证场景设置）中止时以错误结束。 */
  waitFor(what, pred, timeoutMs = 10_000) {
    return waitUntil(what, pred, timeoutMs, (fn) => this.on(fn), this.signal);
  }
}

/**
 * routeInput 决定输入框的内容发往哪里（对话面板 chat.js 与验证场景共用，不依赖 DOM）：
 *   {kind: "wait"}             还有上传中的附件：等它们完成再决定，否则文件留给下一条，文字也可能被当作子 Agent 提问的回答；
 *   {kind: "empty"}            没有可发送的内容；
 *   {kind: "answer", question} 文字作为子 Agent 提问的回答，以 answer 发往 question.sessionId（target 为
 *                              SessionView.typedAnswerTarget 的结果）。附件与界面上下文放不进回答，带着它们时照旧提交；
 *   {kind: "submit"}           提交给本 Session。
 */
export function routeInput({ text = "", attachments = 0, uploading = 0, uiContext = false }, target) {
  if (uploading > 0) return { kind: "wait" };
  if (!text && !attachments) return { kind: "empty" };
  if (text && !attachments && !uiContext && target) return { kind: "answer", question: target };
  return { kind: "submit" };
}

/** 等待 pred() 为真：subscribe(fn) 在状态变化时调用 fn，返回取消函数。signal 中止时以错误结束。 */
export function waitUntil(what, pred, timeoutMs, subscribe, signal) {
  return new Promise((resolve, reject) => {
    let off = () => {};
    const abort = () => {
      off();
      clearTimeout(t);
      reject(new Error(`cancelled while waiting for ${what}`));
    };
    if (signal?.aborted) return reject(new Error(`cancelled before waiting for ${what}`));
    signal?.addEventListener("abort", abort, { once: true });
    const done = () => signal?.removeEventListener("abort", abort);
    const check = () => {
      let v;
      try {
        v = pred();
      } catch (e) {
        off();
        done();
        clearTimeout(t);
        reject(e);
        return;
      }
      if (v) {
        off();
        done();
        clearTimeout(t);
        resolve(v);
      }
    };
    const t = setTimeout(() => {
      off();
      done();
      reject(new Error(`timed out waiting for ${what}`));
    }, timeoutMs);
    off = subscribe(check);
    check();
  });
}

function withTimeout(p, ms, what) {
  let t;
  return Promise.race([
    p.finally(() => clearTimeout(t)),
    new Promise((_, reject) => {
      t = setTimeout(() => reject(new Error(what)), ms);
    }),
  ]);
}
