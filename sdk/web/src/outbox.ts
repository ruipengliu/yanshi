// Resumable Outbox v2 HTTP client and consumer for TypeScript (browser and Node 22+).

import { fromJsonString, toJson } from "@bufbuild/protobuf";
import { DiscoverOutboxResponseSchema, ReadOutboxResponseSchema, RecoverOutboxResponseSchema } from "./gen/yanshi/v2/outbox_pb.js";
import { canonicalizeJSON } from "./jcs.js";

export class OutboxError extends Error {
  constructor(
    message: string,
    readonly status?: number,
  ) {
    super(message);
    this.name = "OutboxError";
  }
}

export class OutboxEpochError extends OutboxError {
  constructor() {
    super("outbox_epoch_changed", 410);
    this.name = "OutboxEpochError";
  }
}

export class OutboxExpiredError extends OutboxError {
  constructor() {
    super("outbox_cursor_expired", 410);
    this.name = "OutboxExpiredError";
  }
}

export class OutboxPartitionError extends OutboxError {
  constructor() {
    super("outbox_unknown_partition", 404);
    this.name = "OutboxPartitionError";
  }
}

export class OutboxDeletedError extends OutboxError {
  constructor() {
    super("outbox_session_not_found", 404);
    this.name = "OutboxDeletedError";
  }
}

export interface OutboxPartition {
  handle: string;
  status?: string;
  recoveryToken?: string;
}

export interface OutboxEnvelope {
  envelopeId?: string;
  businessLine?: string;
  endUser?: string;
  sessionId?: string;
  seq?: string;
  kind?: string;
  execId?: string;
  effectId?: string;
  proposalId?: string;
  targetId?: string;
  targetVersion?: string;
  reason?: string;
  deletionRequestId?: string;
}

export interface DiscoverOutboxResult {
  topologyVersion?: string;
  singlePartition?: boolean;
  partitions?: OutboxPartition[];
}

export interface ReadOutboxResult {
  events?: OutboxEnvelope[];
  nextToken?: string;
}

export interface RecoverOutboxResult {
  sessionIds?: string[];
  nextSession?: string;
  throughSeq?: string;
  more?: boolean;
  outOfPartition?: boolean;
  snapshotSeq?: string;
  facts?: Array<Record<string, unknown>>;
}

export interface OutboxClientConfig {
  baseUrl: string;
  businessLine: string;
  kinds?: string[];
  bearer?: () => string | Promise<string>;
  fetch?: typeof globalThis.fetch;
}

export interface OutboxCheckpointStore {
  load(handle: string): string | Promise<string>;
  save(handle: string, token: string): void | Promise<void>;
}

export class MemoryOutboxCheckpointStore implements OutboxCheckpointStore {
  readonly #cursors = new Map<string, string>();

  load(handle: string): string {
    return this.#cursors.get(handle) ?? "";
  }

  save(handle: string, token: string): void {
    this.#cursors.set(handle, token);
  }
}

const HANDLE_RE = /^[A-Za-z0-9_-]+$/;

function sequence(value: number | bigint | string): string {
  const text = String(value);
  if (
    (typeof value === "number" && !Number.isSafeInteger(value)) ||
    !/^(0|[1-9][0-9]{0,19})$/.test(text) ||
    BigInt(text) > 0xffff_ffff_ffff_ffffn
  )
    throw new OutboxError("invalid outbox sequence");
  return text;
}

function readyHandles(view: DiscoverOutboxResult): string[] {
  const parts = view.partitions ?? [];
  if (!view.topologyVersion || !parts.length || !!view.singlePartition !== (parts.length === 1)) {
    throw new OutboxError("invalid outbox discovery");
  }
  const ready: string[] = [];
  const seen = new Set<string>();
  for (const { handle, status, recoveryToken } of parts) {
    if (!handle || !HANDLE_RE.test(handle) || seen.has(handle)) throw new OutboxError("invalid partition handle");
    seen.add(handle);
    if (status === "OUTBOX_PARTITION_STATUS_READY" && recoveryToken) ready.push(handle);
    else if (status !== "OUTBOX_PARTITION_STATUS_UNAVAILABLE" || recoveryToken) throw new OutboxError("invalid partition status");
  }
  return ready;
}

async function readBody(response: Response, limit: number): Promise<string> {
  const reader = response.body?.getReader();
  if (!reader) throw new OutboxError("empty outbox response");
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let raw = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) return raw + decoder.decode();
      limit -= value.byteLength;
      if (limit < 0) throw new OutboxError("outbox response too large");
      raw += decoder.decode(value, { stream: true });
    }
  } catch (error) {
    void reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

function responseError(status: number, raw: string, pointRead: boolean): OutboxError {
  const generic = new OutboxError(`outbox HTTP ${status}`, status);
  if (status !== 404 && status !== 410) return generic;
  let detail: Record<string, unknown>;
  try {
    detail = JSON.parse(canonicalizeJSON(raw));
    if (!detail || typeof detail !== "object" || Object.values(detail).some((v) => typeof v !== "string")) return generic;
  } catch {
    return generic;
  }
  if (status === 410 && detail.code === "gone") {
    if (detail.reason === "outbox_epoch_changed") return new OutboxEpochError();
    if (detail.reason === "outbox_cursor_expired") return new OutboxExpiredError();
  }
  if (status === 404 && detail.code === "not_found") {
    if (detail.reason === "outbox_unknown_partition") return new OutboxPartitionError();
    if (pointRead && detail.reason === "outbox_session_not_found") return new OutboxDeletedError();
  }
  return generic;
}

const eventKinds = new Set([
  "execution_completed",
  "execution_failed",
  "approval_requested",
  "session_closed",
  "interaction_pending",
  "effect_unknown",
  "effect_reconciled",
  "effect_reconciled_after_close",
]);

function validEnvelope(e: OutboxEnvelope, line: string): boolean {
  if (!e.envelopeId || !e.sessionId || e.businessLine !== line || Object.values(e).some((v) => v.includes("\0"))) return false;
  if (e.kind === "session_deleted") {
    return !(e.seq && e.seq !== "0") && !e.endUser && !e.execId && !e.effectId && !e.proposalId && !e.targetId && !e.targetVersion;
  }
  if (!e.seq || e.seq === "0" || e.deletionRequestId) return false;
  if (e.kind === "output_delivered") return !!e.execId && !!e.proposalId && !!e.effectId && !e.reason;
  if (e.kind === "output_blocked") return !!e.execId && !!e.reason;
  return eventKinds.has(e.kind ?? "") && !e.reason && !e.proposalId;
}

export class OutboxClient {
  readonly #baseUrl: string;
  readonly #businessLine: string;
  readonly #kinds: string[];
  readonly #bearer?: () => string | Promise<string>;
  readonly #fetchFn: typeof globalThis.fetch;

  constructor(cfg: OutboxClientConfig) {
    try {
      const u = new URL(cfg.baseUrl);
      if (!["http:", "https:"].includes(u.protocol) || u.username || u.password || /[?#]/.test(cfg.baseUrl) || !cfg.businessLine)
        throw new Error();
      this.#baseUrl = u.href.replace(/\/+$/, "");
    } catch {
      throw new OutboxError("invalid outbox baseUrl or businessLine");
    }
    this.#businessLine = cfg.businessLine;
    this.#kinds = [...(cfg.kinds ?? [])];
    this.#bearer = cfg.bearer;
    this.#fetchFn = cfg.fetch ?? globalThis.fetch.bind(globalThis);
  }

  async discover(): Promise<DiscoverOutboxResult> {
    return (await this.#get("", "", new URLSearchParams())) as DiscoverOutboxResult;
  }

  async read(handle: string, token = "", limit = 0): Promise<ReadOutboxResult> {
    const q = new URLSearchParams();
    if (token) q.set("token", token);
    if (limit > 0) q.set("limit", String(limit));
    const page = (await this.#get(handle, "events", q)) as ReadOutboxResult;
    if (!page.nextToken) throw new OutboxError("missing next token");
    for (const e of page.events ?? []) {
      if (!validEnvelope(e, this.#businessLine)) throw new OutboxError("invalid outbox envelope");
    }
    return page;
  }

  async account(handle: string, head: string, endUser: string, afterSession = "", limit = 0): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ end_user: endUser });
    if (head) q.set("token", head);
    if (afterSession) q.set("after_session", afterSession);
    if (limit > 0) q.set("limit", String(limit));
    return (await this.#get(handle, "recovery", q)) as RecoverOutboxResult;
  }

  /** Reuse returned decimal strings or pass bigint for sequence numbers beyond the safe integer range. */
  async facts(
    handle: string,
    head: string,
    sessionId: string,
    afterSeq: number | bigint | string = 0,
    snapshotSeq: number | bigint | string = 0,
    limit = 0,
  ): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ session_id: sessionId, after_seq: sequence(afterSeq) });
    if (head) q.set("token", head);
    const snapshot = sequence(snapshotSeq);
    if (snapshot !== "0") q.set("snapshot_seq", snapshot);
    if (limit > 0) q.set("limit", String(limit));
    return (await this.#get(handle, "recovery", q)) as RecoverOutboxResult;
  }

  async #get(handle: string, operation: "" | "events" | "recovery", q: URLSearchParams): Promise<unknown> {
    let path = `${this.#baseUrl}/v2/outbox/partitions`;
    if (operation) {
      if (!HANDLE_RE.test(handle)) throw new OutboxError("invalid partition handle");
      path += `/${handle}/${operation}`;
    }
    q.set("business_line", this.#businessLine);
    for (const kind of this.#kinds) q.append("kinds", kind);
    let resp: Response;
    let raw: string;
    try {
      const headers: Record<string, string> = {};
      if (this.#bearer) headers.Authorization = `Bearer ${await this.#bearer()}`;
      resp = await this.#fetchFn(`${path}?${q.toString()}`, { method: "GET", headers, redirect: "error" });
      raw = await readBody(resp, resp.status === 200 ? 64 << 20 : 4096);
    } catch {
      throw new OutboxError("outbox transport or response failed");
    }
    if (resp.status !== 200) throw responseError(resp.status, raw, q.has("session_id"));
    const schema = { "": DiscoverOutboxResponseSchema, events: ReadOutboxResponseSchema, recovery: RecoverOutboxResponseSchema }[operation];
    try {
      // 在解析器把裸数字转换成近似值前，拒绝有精度损失的输入。
      return toJson(schema, fromJsonString(schema, canonicalizeJSON(raw)));
    } catch {
      throw new OutboxError("invalid outbox response");
    }
  }
}

export class OutboxConsumer {
  readonly #client: OutboxClient;
  readonly #checkpoints: OutboxCheckpointStore;
  readonly #limit: number;

  constructor(client: OutboxClient, checkpoints: OutboxCheckpointStore, limit = 100) {
    this.#client = client;
    this.#checkpoints = checkpoints;
    if (!Number.isInteger(limit) || limit < 1 || limit > 200) throw new OutboxError("invalid outbox page size");
    this.#limit = limit;
  }

  async pollOnce(handler: (handle: string, events: OutboxEnvelope[]) => void | Promise<void>): Promise<number> {
    const disc = await this.#client.discover();
    let delivered = 0;
    for (const handle of readyHandles(disc)) {
      const token = await this.#checkpoints.load(handle);
      const page = await this.#client.read(handle, token, this.#limit);
      const events = page.events ?? [];
      if (events.length > 0) {
        await handler(handle, events);
        delivered += events.length;
      }
      if (page.nextToken) await this.#checkpoints.save(handle, page.nextToken);
    }
    return delivered;
  }
}
