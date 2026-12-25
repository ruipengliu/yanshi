// Resumable Outbox v2 HTTP client and consumer for TypeScript (browser and Node 22+).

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
  [key: string]: unknown;
}

export interface OutboxEnvelope {
  envelopeId?: string;
  businessLine?: string;
  endUser?: string;
  sessionId?: string;
  seq?: string | number;
  kind?: string;
  execId?: string;
  effectId?: string;
  proposalId?: string;
  targetId?: string;
  targetVersion?: string;
  reason?: string;
  deletionRequestId?: string;
  consentKind?: string;
  streamEpoch?: string;
  headSeq?: string | number;
  [key: string]: unknown;
}

export interface DiscoverOutboxResult {
  topologyVersion?: string;
  singlePartition?: boolean;
  partitions?: OutboxPartition[];
  unavailable?: string[];
  streamEpoch?: string;
  headSeq?: string | number;
  [key: string]: unknown;
}

export interface ReadOutboxResult {
  events?: OutboxEnvelope[];
  nextToken?: string;
  streamEpoch?: string;
  headSeq?: string | number;
  [key: string]: unknown;
}

export interface RecoverOutboxResult {
  sessionIds?: string[];
  nextSession?: string;
  throughSeq?: string | number;
  more?: boolean;
  outOfPartition?: boolean;
  snapshotSeq?: string | number;
  v2Facts?: Array<Record<string, unknown>>;
  streamEpoch?: string;
  headSeq?: string | number;
  sessions?: Array<Record<string, unknown>>;
  events?: Array<Record<string, unknown>>;
  next?: string;
  [key: string]: unknown;
}

function pick<T>(obj: Record<string, unknown>, camel: string, snake: string): T | undefined {
  return (camel in obj ? obj[camel] : obj[snake]) as T | undefined;
}

function normalizePartition(raw: unknown): OutboxPartition {
  const rec = (raw ?? {}) as Record<string, unknown>;
  const out: OutboxPartition = { ...rec, handle: String(rec.handle ?? "") };
  const recoveryToken = pick<string>(rec, "recoveryToken", "recovery_token");
  if (recoveryToken !== undefined) out.recoveryToken = recoveryToken;
  return out;
}

function normalizeEnvelope(raw: unknown): OutboxEnvelope {
  const rec = (raw ?? {}) as Record<string, unknown>;
  const out: OutboxEnvelope = { ...rec };
  const pairs: Array<[keyof OutboxEnvelope, string, string]> = [
    ["envelopeId", "envelopeId", "envelope_id"],
    ["businessLine", "businessLine", "business_line"],
    ["endUser", "endUser", "end_user"],
    ["sessionId", "sessionId", "session_id"],
    ["execId", "execId", "exec_id"],
    ["effectId", "effectId", "effect_id"],
    ["proposalId", "proposalId", "proposal_id"],
    ["targetId", "targetId", "target_id"],
    ["targetVersion", "targetVersion", "target_version"],
    ["deletionRequestId", "deletionRequestId", "deletion_request_id"],
    ["consentKind", "consentKind", "consent_kind"],
    ["streamEpoch", "streamEpoch", "stream_epoch"],
    ["headSeq", "headSeq", "head_seq"],
  ];
  for (const [target, camel, snake] of pairs) {
    const val = pick(rec, camel, snake);
    if (val !== undefined) out[target] = val;
  }
  return out;
}

function normalizeDiscover(raw: unknown): DiscoverOutboxResult {
  const rec = (raw ?? {}) as Record<string, unknown>;
  const out: DiscoverOutboxResult = { ...rec };
  const topologyVersion = pick<string>(rec, "topologyVersion", "topology_version");
  if (topologyVersion !== undefined) out.topologyVersion = topologyVersion;
  const singlePartition = pick<boolean>(rec, "singlePartition", "single_partition");
  if (singlePartition !== undefined) out.singlePartition = singlePartition;
  const streamEpoch = pick<string>(rec, "streamEpoch", "stream_epoch");
  if (streamEpoch !== undefined) out.streamEpoch = streamEpoch;
  const headSeq = pick<string | number>(rec, "headSeq", "head_seq");
  if (headSeq !== undefined) out.headSeq = headSeq;
  if (Array.isArray(rec.partitions)) out.partitions = rec.partitions.map(normalizePartition);
  return out;
}

function normalizeRead(raw: unknown): ReadOutboxResult {
  const rec = (raw ?? {}) as Record<string, unknown>;
  const out: ReadOutboxResult = { ...rec };
  const nextToken = pick<string>(rec, "nextToken", "next_token");
  if (nextToken !== undefined) out.nextToken = nextToken;
  const streamEpoch = pick<string>(rec, "streamEpoch", "stream_epoch");
  if (streamEpoch !== undefined) out.streamEpoch = streamEpoch;
  const headSeq = pick<string | number>(rec, "headSeq", "head_seq");
  if (headSeq !== undefined) out.headSeq = headSeq;
  if (Array.isArray(rec.events)) out.events = rec.events.map(normalizeEnvelope);
  return out;
}

function normalizeRecover(raw: unknown): RecoverOutboxResult {
  const rec = (raw ?? {}) as Record<string, unknown>;
  const out: RecoverOutboxResult = { ...rec };
  const pairs: Array<[keyof RecoverOutboxResult, string, string]> = [
    ["sessionIds", "sessionIds", "session_ids"],
    ["nextSession", "nextSession", "next_session"],
    ["throughSeq", "throughSeq", "through_seq"],
    ["outOfPartition", "outOfPartition", "out_of_partition"],
    ["snapshotSeq", "snapshotSeq", "snapshot_seq"],
    ["v2Facts", "v2Facts", "v2_facts"],
    ["streamEpoch", "streamEpoch", "stream_epoch"],
    ["headSeq", "headSeq", "head_seq"],
  ];
  for (const [target, camel, snake] of pairs) {
    const val = pick(rec, camel, snake);
    if (val !== undefined) out[target] = val;
  }
  return out;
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

export class OutboxClient {
  readonly #baseUrl: string;
  readonly #businessLine: string;
  readonly #kinds: string[];
  readonly #bearer?: () => string | Promise<string>;
  readonly #fetchFn: typeof globalThis.fetch;

  constructor(cfg: OutboxClientConfig) {
    if (!cfg.baseUrl || !cfg.businessLine) {
      throw new OutboxError("invalid outbox baseUrl or businessLine");
    }
    this.#baseUrl = cfg.baseUrl.replace(/\/+$/, "");
    this.#businessLine = cfg.businessLine;
    this.#kinds = [...(cfg.kinds ?? [])];
    this.#bearer = cfg.bearer;
    this.#fetchFn = cfg.fetch ?? globalThis.fetch.bind(globalThis);
  }

  async discover(): Promise<DiscoverOutboxResult> {
    return normalizeDiscover(await this.#get("", "", new URLSearchParams()));
  }

  async read(handle: string, token = "", limit = 0): Promise<ReadOutboxResult> {
    const q = new URLSearchParams();
    if (token) q.set("token", token);
    if (limit > 0) q.set("limit", String(limit));
    return normalizeRead(await this.#get(handle, "events", q));
  }

  async account(handle: string, head: string, endUser: string, afterSession = "", limit = 0): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ end_user: endUser });
    if (head) q.set("token", head);
    if (afterSession) q.set("after_session", afterSession);
    if (limit > 0) q.set("limit", String(limit));
    return normalizeRecover(await this.#get(handle, "recovery", q));
  }

  async facts(handle: string, head: string, sessionId: string, afterSeq = 0, snapshotSeq = 0, limit = 0): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ session_id: sessionId, after_seq: String(afterSeq) });
    if (head) q.set("token", head);
    if (snapshotSeq > 0) q.set("snapshot_seq", String(snapshotSeq));
    if (limit > 0) q.set("limit", String(limit));
    return normalizeRecover(await this.#get(handle, "recovery", q));
  }

  async #get(handle: string, operation: string, q: URLSearchParams): Promise<unknown> {
    let path = `${this.#baseUrl}/v2/outbox/partitions`;
    if (operation) {
      if (!HANDLE_RE.test(handle)) throw new OutboxError("invalid partition handle");
      path += `/${handle}/${operation}`;
    }
    q.set("business_line", this.#businessLine);
    for (const kind of this.#kinds) q.append("kinds", kind);
    const headers: Record<string, string> = {};
    if (this.#bearer) headers.Authorization = `Bearer ${await this.#bearer()}`;
    const resp = await this.#fetchFn(`${path}?${q.toString()}`, { method: "GET", headers });
    if (resp.ok) return resp.json();
    let body: { code?: string; reason?: string; error?: string } = {};
    try {
      body = (await resp.json()) as typeof body;
    } catch {
      // Ignore non-JSON error body.
    }
    if (resp.status === 410 && body.reason === "outbox_epoch_changed") throw new OutboxEpochError();
    if (resp.status === 410 && body.reason === "outbox_cursor_expired") throw new OutboxExpiredError();
    if (resp.status === 404 && body.error === "outbox_unknown_partition") throw new OutboxPartitionError();
    if (resp.status === 404 && q.has("session_id") && body.code === "not_found") throw new OutboxDeletedError();
    throw new OutboxError(`outbox HTTP ${resp.status}`, resp.status);
  }
}

export class OutboxConsumer {
  readonly #client: OutboxClient;
  readonly #checkpoints: OutboxCheckpointStore;
  readonly #limit: number;

  constructor(client: OutboxClient, checkpoints: OutboxCheckpointStore, limit = 100) {
    this.#client = client;
    this.#checkpoints = checkpoints;
    this.#limit = limit;
  }

  async pollOnce(handler: (handle: string, events: OutboxEnvelope[]) => void | Promise<void>): Promise<number> {
    const disc = await this.#client.discover();
    let delivered = 0;
    for (const part of disc.partitions ?? []) {
      if (!part.handle) continue;
      const token = await this.#checkpoints.load(part.handle);
      const page = await this.#client.read(part.handle, token, this.#limit);
      const events = page.events ?? [];
      if (events.length > 0) {
        await handler(part.handle, events);
        delivered += events.length;
      }
      if (page.nextToken) await this.#checkpoints.save(part.handle, page.nextToken);
    }
    return delivered;
  }
}
