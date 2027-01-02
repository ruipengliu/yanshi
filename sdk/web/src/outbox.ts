// Resumable Yanshi v1 Outbox HTTP client and consumer for TypeScript (browser and Node 22+).

import { fromJsonString, toJson } from "@bufbuild/protobuf";
import { DiscoverOutboxResponseSchema, ReadOutboxResponseSchema, RecoverOutboxResponseSchema } from "./gen/yanshi/v1/outbox_pb.js";
import { readBody } from "./http.js";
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
  /** Defaults to execution completion and failure, approval requests, session closure and deletion.
   * An envelope outside the selected kinds invalidates the entire page. */
  kinds?: string[];
  /** Returns a non-empty bearer token on every request; empty or failed refreshes fail closed. */
  bearer: () => string | Promise<string>;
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

function readyHeads(view: DiscoverOutboxResult): Map<string, string> {
  const parts = view.partitions ?? [];
  if (!view.topologyVersion || !parts.length || !!view.singlePartition !== (parts.length === 1)) {
    throw new OutboxError("invalid outbox discovery");
  }
  const ready = new Map<string, string>();
  const seen = new Set<string>();
  for (const { handle, status, recoveryToken } of parts) {
    if (!handle || !HANDLE_RE.test(handle) || seen.has(handle)) throw new OutboxError("invalid partition handle");
    seen.add(handle);
    if (status === "OUTBOX_PARTITION_STATUS_READY" && recoveryToken) ready.set(handle, recoveryToken);
    else if (status !== "OUTBOX_PARTITION_STATUS_UNAVAILABLE" || recoveryToken) throw new OutboxError("invalid partition status");
  }
  return ready;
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

const defaultKinds = ["execution_completed", "execution_failed", "approval_requested", "session_closed", "session_deleted"];
const eventKinds = new Set([
  ...defaultKinds,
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

function pageLimit(q: URLSearchParams, limit: number): number {
  if (!Number.isSafeInteger(limit) || limit < 0) throw new OutboxError("invalid outbox page size");
  if (limit) q.set("limit", String(limit));
  return limit || 100;
}

function checkAccount(page: RecoverOutboxResult, after: string, limit: number): void {
  if ((page.sessionIds?.length ?? 0) > limit) throw new OutboxError("oversized outbox directory");
  if (page.facts?.length || page.throughSeq || page.snapshotSeq || page.more || page.outOfPartition) {
    throw new OutboxError("unexpected session data");
  }
  let last = after;
  for (const sid of page.sessionIds ?? []) {
    if (sid <= last || sid.includes("\0")) throw new OutboxError("unordered outbox session list");
    last = sid;
  }
  const cursor = page.nextSession;
  if (cursor && (cursor <= after || cursor < last || cursor.includes("\0"))) throw new OutboxError("invalid outbox session cursor");
}

function checkFacts(page: RecoverOutboxResult, sid: string, after: bigint, pinned: bigint, limit: number): void {
  if (page.sessionIds?.length || page.nextSession) throw new OutboxError("unexpected account data");
  const through = BigInt(page.throughSeq ?? 0);
  const snapshot = BigInt(page.snapshotSeq ?? 0);
  const more = !!page.more;
  if (page.outOfPartition) {
    if (pinned || snapshot || through || more || page.facts?.length) throw new OutboxError("conflicting outbox partition response");
    return;
  }
  if (
    !snapshot ||
    through < after ||
    through > snapshot ||
    through - after > BigInt(limit) ||
    (pinned && pinned !== snapshot) ||
    more !== through < snapshot ||
    (more && through === after)
  ) {
    throw new OutboxError("invalid outbox fact scan progress");
  }
  for (const fact of page.facts ?? []) {
    const seq = BigInt(String(fact.seq ?? 0));
    if (fact.sessionId !== sid || seq <= after || seq > through) throw new OutboxError("unordered outbox fact page");
    after = seq;
  }
}

export class OutboxClient {
  readonly #baseUrl: string;
  readonly #businessLine: string;
  readonly #kinds: string[];
  readonly #bearer: () => string | Promise<string>;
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
    if (typeof cfg.bearer !== "function") {
      throw new OutboxError("outbox bearer token unavailable");
    }
    this.#businessLine = cfg.businessLine;
    const kinds = cfg.kinds?.length ? cfg.kinds : defaultKinds;
    this.#kinds = [...new Set(kinds.flatMap((value) => value.split(",")))].sort();
    this.#bearer = cfg.bearer;
    this.#fetchFn = cfg.fetch ?? globalThis.fetch.bind(globalThis);
  }

  async discover(): Promise<DiscoverOutboxResult> {
    return (await this.#get("", "", new URLSearchParams())) as DiscoverOutboxResult;
  }

  async read(handle: string, token = "", limit = 0): Promise<ReadOutboxResult> {
    const q = new URLSearchParams();
    if (token) q.set("token", token);
    const size = pageLimit(q, limit);
    const page = (await this.#get(handle, "events", q)) as ReadOutboxResult;
    if ((page.events?.length ?? 0) > size) throw new OutboxError("oversized outbox page");
    if (!page.nextToken) throw new OutboxError("missing next token");
    for (const e of page.events ?? []) {
      if (!this.#kinds.includes(e.kind ?? "") || !validEnvelope(e, this.#businessLine)) throw new OutboxError("invalid outbox envelope");
    }
    return page;
  }

  async account(handle: string, head: string, endUser: string, afterSession = "", limit = 0): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ end_user: endUser });
    if (head) q.set("token", head);
    if (afterSession) q.set("after_session", afterSession);
    const size = pageLimit(q, limit);
    const page = (await this.#get(handle, "recovery", q)) as RecoverOutboxResult;
    checkAccount(page, afterSession, size);
    return page;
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
    const size = pageLimit(q, limit);
    const page = (await this.#get(handle, "recovery", q)) as RecoverOutboxResult;
    checkFacts(page, sessionId, BigInt(afterSeq), BigInt(snapshot), size);
    return page;
  }

  async #get(handle: string, operation: "" | "events" | "recovery", q: URLSearchParams): Promise<unknown> {
    let path = `${this.#baseUrl}/v1/outbox/partitions`;
    if (operation) {
      if (!HANDLE_RE.test(handle)) throw new OutboxError("invalid partition handle");
      path += `/${handle}/${operation}`;
    }
    q.set("business_line", this.#businessLine);
    for (const kind of this.#kinds) q.append("kinds", kind);
    let token: string;
    try {
      token = await this.#bearer();
    } catch {
      throw new OutboxError("outbox bearer token unavailable");
    }
    if (typeof token !== "string" || !token.trim()) {
      throw new OutboxError("outbox bearer token unavailable");
    }
    let resp: Response;
    let raw: string;
    try {
      const headers: Record<string, string> = { Authorization: `Bearer ${token}` };
      resp = await this.#fetchFn(`${path}?${q.toString()}`, { method: "GET", headers, redirect: "error" });
      raw = await readBody(resp, resp.status === 200 ? 64 << 20 : 4096);
    } catch {
      throw new OutboxError("outbox transport or response failed");
    }
    if (resp.status !== 200) throw responseError(resp.status, raw, q.has("session_id"));
    const schema = { "": DiscoverOutboxResponseSchema, events: ReadOutboxResponseSchema, recovery: RecoverOutboxResponseSchema }[operation];
    try {
      // Reject precision-losing JSON numbers before the parser coerces them into approximations.
      return toJson(schema, fromJsonString(schema, canonicalizeJSON(raw)));
    } catch {
      throw new OutboxError("invalid outbox response");
    }
  }
}

type MaybePromise<T> = T | Promise<T>;

/**
 * Supply a stable account directory (including retired accounts) and known sessions.
 * Return IDs in increasing order and an empty string at the end. Use zero for an
 * unseen session and null for a confirmed deletion. Commit a fact page and its scan
 * position atomically even when no facts are public. All writes must be idempotent.
 */
export interface OutboxRecovery {
  nextAccount(after: string): MaybePromise<string>;
  nextKnownSession(after: string): MaybePromise<string>;
  throughSeq(sessionId: string): MaybePromise<number | string | bigint | null>;
  applyFacts(sessionId: string, facts: Array<Record<string, unknown>>, throughSeq: string): MaybePromise<void>;
  confirmDeletion(sessionId: string): MaybePromise<void>;
}

export interface OutboxConsumerOptions {
  limit?: number;
  /** Rebuild missing or expired checkpoints before consuming live envelopes. */
  recovery?: OutboxRecovery;
  /** For feeds that tolerate lost history. Expired cursors still require explicit recovery. */
  startFromRetained?: boolean;
}

function requireCompletion(result: unknown): void {
  // Returning a generator object means the handler body has not run yet, so delivery cannot be acknowledged.
  if (result !== undefined) throw new OutboxError("outbox writes must complete and return undefined");
}

function nextId(value: string, after: string): string {
  if (typeof value !== "string" || (value && (value <= after || value.includes("\0"))))
    throw new OutboxError("invalid recovery directory position");
  return value;
}

/**
 * Use one writer per checkpoint and deduplicate by envelope ID. Successful handling
 * precedes checkpoint persistence, so a failed save can cause redelivery.
 * Handlers, recovery writes and checkpoint saves must resolve to undefined or throw.
 */
export class OutboxConsumer {
  readonly #client: OutboxClient;
  readonly #checkpoints: OutboxCheckpointStore;
  readonly #limit: number;
  readonly #recovery?: OutboxRecovery;
  readonly #retained: boolean;

  constructor(client: OutboxClient, checkpoints: OutboxCheckpointStore, options: OutboxConsumerOptions = {}) {
    this.#client = client;
    this.#checkpoints = checkpoints;
    this.#limit = options.limit ?? 100;
    if (!Number.isInteger(this.#limit) || this.#limit < 1 || this.#limit > 200) throw new OutboxError("invalid outbox page size");
    this.#recovery = options.recovery;
    this.#retained = options.startFromRetained ?? false;
    if (typeof this.#retained !== "boolean" || (this.#retained && this.#recovery))
      throw new OutboxError("choose a single outbox recovery mode");
  }

  /** Recover or poll each ready partition once and return the number of live envelopes delivered. */
  async pollOnce(handler: (handle: string, events: OutboxEnvelope[]) => void | Promise<void>): Promise<number> {
    const disc = await this.#client.discover();
    let delivered = 0;
    for (const [handle, head] of readyHeads(disc)) {
      const token = await this.#checkpoints.load(handle);
      if (typeof token !== "string" || (!token && !this.#retained && !this.#recovery)) {
        throw new OutboxError("no outbox cursor: configure recovery or explicitly start from retained events");
      }
      if (!token && this.#recovery) {
        await this.#recover(handle, head, this.#recovery);
        continue;
      }
      let page: ReadOutboxResult;
      try {
        page = await this.#client.read(handle, token, this.#limit);
      } catch (err) {
        if (
          !this.#recovery ||
          !(err instanceof OutboxExpiredError || err instanceof OutboxEpochError || err instanceof OutboxPartitionError)
        )
          throw err;
        const current = readyHeads(await this.#client.discover()).get(handle);
        if (current) await this.#recover(handle, current, this.#recovery);
        continue;
      }
      const events = page.events ?? [];
      if (events.length > 0) {
        const count = events.length;
        requireCompletion(await handler(handle, events));
        delivered += count;
      }
      requireCompletion(await this.#checkpoints.save(handle, page.nextToken!));
    }
    return delivered;
  }

  async #recover(handle: string, head: string, target: OutboxRecovery): Promise<void> {
    const recoverSession = async (sid: string) => {
      let after = await target.throughSeq(sid);
      if (after === null) return;
      let snapshot = "0";
      while (true) {
        let page: RecoverOutboxResult;
        try {
          page = await this.#client.facts(handle, head, sid, after, snapshot, this.#limit);
        } catch (err) {
          if (!(err instanceof OutboxDeletedError)) throw err;
          requireCompletion(await target.confirmDeletion(sid));
          return;
        }
        if (page.outOfPartition) return;
        after = page.throughSeq!;
        snapshot = page.snapshotSeq!;
        requireCompletion(await target.applyFacts(sid, page.facts ?? [], after));
        if (!page.more) return;
      }
    };
    let owner = "";
    while ((owner = nextId(await target.nextAccount(owner), owner))) {
      let cursor = "";
      do {
        const page = await this.#client.account(handle, head, owner, cursor, this.#limit);
        for (const sid of page.sessionIds ?? []) await recoverSession(sid);
        cursor = page.nextSession ?? "";
      } while (cursor);
    }
    // Absence from an account listing does not prove deletion; verify every known session individually.
    let sid = "";
    while ((sid = nextId(await target.nextKnownSession(sid), sid))) await recoverSession(sid);
    requireCompletion(await this.#checkpoints.save(handle, head));
  }
}
