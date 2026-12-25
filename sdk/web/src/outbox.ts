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
  [key: string]: unknown;
}

export interface OutboxEnvelope {
  envelopeId?: string;
  businessLine?: string;
  sessionId?: string;
  kind?: string;
  [key: string]: unknown;
}

export interface DiscoverOutboxResult {
  partitions?: OutboxPartition[];
  unavailable?: string[];
  [key: string]: unknown;
}

export interface ReadOutboxResult {
  events?: OutboxEnvelope[];
  nextToken?: string;
  [key: string]: unknown;
}

export interface RecoverOutboxResult {
  sessions?: Array<Record<string, unknown>>;
  events?: Array<Record<string, unknown>>;
  next?: string;
  [key: string]: unknown;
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

  discover(): Promise<DiscoverOutboxResult> {
    return this.#get("", "", new URLSearchParams());
  }

  read(handle: string, token = "", limit = 0): Promise<ReadOutboxResult> {
    const q = new URLSearchParams();
    if (token) q.set("token", token);
    if (limit > 0) q.set("limit", String(limit));
    return this.#get(handle, "events", q);
  }

  account(handle: string, head: string, endUser: string, afterSession = "", limit = 0): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ end_user: endUser });
    if (head) q.set("token", head);
    if (afterSession) q.set("after_session", afterSession);
    if (limit > 0) q.set("limit", String(limit));
    return this.#get(handle, "recovery", q);
  }

  facts(handle: string, head: string, sessionId: string, afterSeq = 0, snapshotSeq = 0, limit = 0): Promise<RecoverOutboxResult> {
    const q = new URLSearchParams({ session_id: sessionId, after_seq: String(afterSeq) });
    if (head) q.set("token", head);
    if (snapshotSeq > 0) q.set("snapshot_seq", String(snapshotSeq));
    if (limit > 0) q.set("limit", String(limit));
    return this.#get(handle, "recovery", q);
  }

  async #get<T>(handle: string, operation: string, q: URLSearchParams): Promise<T> {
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
    if (resp.ok) return (await resp.json()) as T;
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
