// Canonical HTTP/JSON + SSE session control-plane client for the Yanshi v1 gateway.

import { create, fromJson, toJsonString, type DescMessage, type MessageShape } from "@bufbuild/protobuf";
import { TimestampSchema, timestampFromDate, type Timestamp } from "@bufbuild/protobuf/wkt";
import { sha256Hex } from "./_bytes.js";
import {
  ArtifactMetaViewSchema,
  CloseSessionRequestSchema,
  CreateSessionRequestSchema,
  CreateSessionResponseSchema,
  DecideApprovalRequestSchema,
  DeleteEndUserResponseSchema,
  DeletionRequestResponseSchema,
  GetSessionResponseSchema,
  ListArtifactsResponseSchema,
  ListEventsResponseSchema,
  ListNodesResponseSchema,
  ListSessionsResponseSchema,
  ListTargetsResponseSchema,
  LiveDeltaSchema,
  RespondInteractionRequestSchema,
  RespondInteractionResponseSchema,
  SessionDeletionResponseSchema,
  StreamCancelledSchema,
  SubmitInputRequestSchema,
  SubmitInputResponseSchema,
  type ArtifactMetaView,
  type DeletionRequestResponse,
  type GetSessionResponse,
  type InputStatusResponse,
  type ListEventsResponse,
  type ListSessionsResponse,
  type NodeView,
  type RespondInteractionResponse,
  type SessionDeletionResponse,
  type TargetView,
} from "./gen/yanshi/v1/control_pb.js";
import { EventSchema } from "./gen/yanshi/v1/event_pb.js";
import {
  buildEndpointUrl,
  DEFAULT_MAX_BODY_BYTES,
  encodePathSegment,
  MAX_ERROR_BODY_BYTES,
  parseHttpRejection,
  readBoundedBytes,
  readBoundedText,
} from "./http.js";
import { queryInputStatus } from "./input-status.js";
import { parseJsonRejectingDuplicateKeys } from "./jcs.js";
import {
  ArtifactIntegrityError,
  newInputId,
  RequestError,
  StoppedError,
  StreamClosedError,
  StreamTokenExpiredError,
  text,
  type ArtifactDownloadResult,
  type ClientConfig,
  type ContentBlockInit,
  type RequestOptions,
  type SessionHandler,
  type SubmitResult,
} from "./types.js";
import { strictFromJsonString } from "./wire-json.js";

export * from "./types.js";

const UINT64_RE = /^[1-9]\d*$/;
const DECIMAL_NONNEG_RE = /^\d+$/;
const HEX64_RE = /^[0-9a-fA-F]{64}$/;
const LOWER_HEX64_RE = /^[0-9a-f]{64}$/;
const DEFAULT_MAX_ARTIFACT_DOWNLOAD_BYTES = 64 * 1024 * 1024;
const MAX_UINT64 = 0xffffffffffffffffn;
const utf8Encoder = new TextEncoder();

function normalizeArtifactId(artifactId: string): string {
  const bare = artifactId.startsWith("artifact://") ? artifactId.slice("artifact://".length) : artifactId;
  if (!bare.trim() || bare === "." || bare === ".." || /[/?#\\]/.test(bare)) {
    throw new Error("artifactId is required");
  }
  return bare;
}

function decodeArtifactName(raw: string): string {
  if (!raw) return "";
  try {
    return decodeURIComponent(raw.replace(/\+/g, "%20"));
  } catch {
    throw new ArtifactIntegrityError("invalid X-Yanshi-Artifact-Name header");
  }
}

function parseDeleteAt(value: Date | string): Timestamp {
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) throw new Error("invalid deleteAt");
    return timestampFromDate(value);
  }
  const trimmed = value.trim();
  if (!trimmed) throw new Error("invalid deleteAt");
  try {
    return fromJson(TimestampSchema, trimmed);
  } catch {
    throw new Error("invalid deleteAt");
  }
}

interface SseFrame {
  kind: string;
  id?: bigint;
  dataLines: string[];
}

function concatBytes(parts: readonly Uint8Array[], tail: Uint8Array, total: number): Uint8Array {
  if (parts.length === 0) return tail;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  out.set(tail, offset);
  return out;
}

function parseMediaType(header: string | null): string {
  if (!header) return "";
  const idx = header.indexOf(";");
  return (idx >= 0 ? header.slice(0, idx) : header).trim().toLowerCase();
}

function addSseLine(frame: SseFrame, line: string): void {
  if (line.startsWith(":")) return;
  const idx = line.indexOf(":");
  if (idx < 0) throw new Error("invalid SSE frame");
  const key = line.slice(0, idx);
  let val = line.slice(idx + 1);
  if (val.startsWith(" ")) val = val.slice(1);
  switch (key) {
    case "id": {
      if (frame.id !== undefined || !UINT64_RE.test(val)) throw new Error("invalid SSE frame");
      const id = BigInt(val);
      if (id === 0n || id > MAX_UINT64) throw new Error("invalid SSE frame");
      frame.id = id;
      return;
    }
    case "event": {
      if (frame.kind !== "" || !val) throw new Error("invalid SSE frame");
      frame.kind = val;
      return;
    }
    case "data": {
      frame.dataLines.push(val);
      return;
    }
    default:
      throw new Error("invalid SSE frame");
  }
}

function assertEmptyJsonObject(raw: string): void {
  const parsed = parseJsonRejectingDuplicateKeys(raw.trim());
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed) || Object.keys(parsed).length !== 0) {
    throw new Error("invalid SSE frame");
  }
}

export class Client {
  readonly #cfg: ClientConfig;
  readonly #inflight = new Set<AbortController>();
  readonly #timers = new Set<() => void>();
  #stopped = false;

  constructor(cfg: ClientConfig) {
    this.#cfg = cfg;
  }

  /** Aborts all active requests and SSE subscriptions; subsequent calls fail with `StoppedError`. */
  stop(): void {
    if (this.#stopped) return;
    this.#stopped = true;
    const err = new StoppedError();
    for (const wake of [...this.#timers]) wake();
    this.#timers.clear();
    for (const ac of [...this.#inflight]) ac.abort(err);
    this.#inflight.clear();
  }

  // --- Targets & Nodes ---

  async listTargets(businessLine?: string, opts?: RequestOptions): Promise<TargetView[]> {
    const query = new URLSearchParams();
    const bl = businessLine ?? this.#cfg.businessLine;
    if (bl) query.set("business_line", bl);
    const res = await this.#doJson("GET", "/v1/targets", ListTargetsResponseSchema, {
      query,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    return res.targets;
  }

  async listNodes(filter?: { businessLine?: string; endUser?: string }, opts?: RequestOptions): Promise<NodeView[]> {
    const query = new URLSearchParams();
    const bl = filter?.businessLine ?? this.#cfg.businessLine;
    const eu = filter?.endUser ?? this.#cfg.endUser;
    if (bl) query.set("business_line", bl);
    if (eu) query.set("end_user", eu);
    const res = await this.#doJson("GET", "/v1/nodes", ListNodesResponseSchema, {
      query,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    return res.nodes;
  }

  // --- Sessions & Lifecycle ---

  async createSession(
    targetId: string,
    targetVersion = "",
    opts?: RequestOptions & {
      idempotencyKey?: string;
      businessLine?: string;
      endUser?: string;
      hiddenFromList?: boolean;
      deleteAt?: Date | string;
    },
  ): Promise<string> {
    if (!targetId.trim()) throw new Error("targetId is required");
    if (opts?.idempotencyKey === "") throw new Error("idempotencyKey must not be empty");
    const idempotencyKey = opts?.idempotencyKey ?? newInputId();
    const deleteAt = opts?.deleteAt !== undefined ? parseDeleteAt(opts.deleteAt) : undefined;
    const body = toJsonString(
      CreateSessionRequestSchema,
      create(CreateSessionRequestSchema, {
        businessLine: opts?.businessLine ?? this.#cfg.businessLine ?? "",
        endUser: opts?.endUser ?? this.#cfg.endUser ?? "",
        targetId,
        targetVersion,
        deleteAt,
        idempotencyKey,
        hiddenFromList: opts?.hiddenFromList ?? false,
      }),
    );
    const res = await this.#doJson("POST", "/v1/sessions", CreateSessionResponseSchema, {
      body,
      expectedStatuses: [200, 201],
      signal: opts?.signal,
    });
    if (!res.sessionId.trim()) throw new Error("invalid kernel response");
    return res.sessionId;
  }

  async getSession(sessionId: string, opts?: RequestOptions): Promise<GetSessionResponse> {
    const sid = encodePathSegment("sessionId", sessionId);
    const res = await this.#doJson("GET", `/v1/sessions/${sid}`, GetSessionResponseSchema, {
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    if (!res.sessionId) throw new Error("invalid kernel response");
    return res;
  }

  async listSessions(
    filter?: { businessLine?: string; endUser?: string; cursor?: string; limit?: number; order?: string },
    opts?: RequestOptions,
  ): Promise<ListSessionsResponse> {
    const query = new URLSearchParams();
    const bl = filter?.businessLine ?? this.#cfg.businessLine;
    const eu = filter?.endUser ?? this.#cfg.endUser;
    if (bl) query.set("business_line", bl);
    if (eu) query.set("end_user", eu);
    if (filter?.cursor) query.set("cursor", filter.cursor);
    if (filter?.limit !== undefined && filter.limit > 0) query.set("limit", String(filter.limit));
    if (filter?.order) query.set("order", filter.order);
    return this.#doJson("GET", "/v1/sessions", ListSessionsResponseSchema, {
      query,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
  }

  async closeSession(sessionId: string, reason = "", opts?: RequestOptions): Promise<void> {
    const sid = encodePathSegment("sessionId", sessionId);
    const body = reason ? toJsonString(CloseSessionRequestSchema, create(CloseSessionRequestSchema, { reason })) : undefined;
    await this.#doEmpty("POST", `/v1/sessions/${sid}/close`, {
      body,
      expectedStatuses: [204],
      signal: opts?.signal,
    });
  }

  async deleteSession(sessionId: string, opts?: RequestOptions): Promise<void> {
    const sid = encodePathSegment("sessionId", sessionId);
    await this.#doEmpty("DELETE", `/v1/sessions/${sid}`, {
      expectedStatuses: [202],
      signal: opts?.signal,
    });
  }

  async getSessionDeletion(sessionId: string, opts?: RequestOptions & { businessLine?: string }): Promise<SessionDeletionResponse> {
    const sid = encodePathSegment("sessionId", sessionId);
    const query = new URLSearchParams();
    const bl = opts?.businessLine ?? this.#cfg.businessLine;
    if (bl) query.set("business_line", bl);
    const res = await this.#doJson("GET", `/v1/sessions/${sid}/deletion`, SessionDeletionResponseSchema, {
      query,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    if (!res.requestedAt) throw new Error("invalid kernel response");
    return res;
  }

  async deleteEndUser(endUser: string, opts?: RequestOptions & { businessLine?: string }): Promise<string> {
    const eu = encodePathSegment("endUser", endUser);
    const query = new URLSearchParams();
    const bl = opts?.businessLine ?? this.#cfg.businessLine;
    if (bl) query.set("business_line", bl);
    const res = await this.#doJson("DELETE", `/v1/end_users/${eu}`, DeleteEndUserResponseSchema, {
      query,
      expectedStatuses: [202],
      signal: opts?.signal,
    });
    if (!res.requestId) throw new Error("invalid kernel response");
    return res.requestId;
  }

  async getDeletion(requestId: string, opts?: RequestOptions & { businessLine?: string }): Promise<DeletionRequestResponse> {
    const rid = encodePathSegment("requestId", requestId);
    const query = new URLSearchParams();
    const bl = opts?.businessLine ?? this.#cfg.businessLine;
    if (bl) query.set("business_line", bl);
    const res = await this.#doJson("GET", `/v1/deletions/${rid}`, DeletionRequestResponseSchema, {
      query,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    if (!res.requestId) throw new Error("invalid kernel response");
    return res;
  }

  // --- Inputs & Execution Control ---

  async submitInput(
    sessionId: string,
    input: ContentBlockInit[],
    inputId: string,
    opts?: RequestOptions & { text?: string; redo?: boolean; expectedExecId?: string },
  ): Promise<SubmitResult> {
    const sid = encodePathSegment("sessionId", sessionId);
    const body = toJsonString(
      SubmitInputRequestSchema,
      create(SubmitInputRequestSchema, {
        text: opts?.text ?? "",
        content: input,
        inputId,
        redo: opts?.redo ?? false,
        expectedExecId: opts?.expectedExecId ?? "",
      }),
    );
    const res = await this.#doJson("POST", `/v1/sessions/${sid}/inputs`, SubmitInputResponseSchema, {
      body,
      expectedStatuses: [202],
      signal: opts?.signal,
    });
    if (!res.execId.trim()) throw new Error("invalid kernel response");
    return { execId: res.execId, steered: res.steered, duplicate: res.duplicate };
  }

  /** Pass a saved inputId to recover across retries. Omitting inputId generates one per call. */
  submit(sessionId: string, input: ContentBlockInit[], opts?: RequestOptions & { inputId?: string }): Promise<SubmitResult> {
    if (opts?.inputId === "") return Promise.reject(new Error("inputId is required"));
    return this.submitInput(sessionId, input, opts?.inputId ?? newInputId(), opts);
  }

  submitText(sessionId: string, s: string, opts?: RequestOptions & { inputId?: string }): Promise<SubmitResult> {
    return this.submit(sessionId, [text(s)], opts);
  }

  redo(sessionId: string, expectedExecId = "", opts?: RequestOptions & { inputId?: string }): Promise<SubmitResult> {
    if (opts?.inputId === "") return Promise.reject(new Error("inputId is required"));
    return this.submitInput(sessionId, [], opts?.inputId ?? newInputId(), {
      ...opts,
      redo: true,
      expectedExecId,
    });
  }

  /** Queries acceptance and effect evidence at the returned session watermark. A miss is scoped to `asOfSeq`. */
  async getInputStatus(sessionId: string, inputId: string, opts?: RequestOptions): Promise<InputStatusResponse> {
    const { ac, cleanup } = this.#linkAbort(opts?.signal);
    try {
      const token = await this.#token();
      this.#assertActive(opts?.signal);
      return await queryInputStatus(this.#cfg, sessionId, inputId, token, ac.signal);
    } catch (err) {
      if (this.#stopped) throw new StoppedError();
      if (opts?.signal?.aborted) throw opts.signal.reason;
      throw err;
    } finally {
      cleanup();
    }
  }

  async interruptExecution(sessionId: string, execId: string, opts?: RequestOptions): Promise<void> {
    const sid = encodePathSegment("sessionId", sessionId);
    const eid = encodePathSegment("execId", execId);
    await this.#doEmpty("POST", `/v1/sessions/${sid}/executions/${eid}/interrupt`, {
      expectedStatuses: [204],
      signal: opts?.signal,
    });
  }

  // --- Approvals, Interactions & Effect Cancellation ---

  async decideApproval(sessionId: string, effectId: string, approve: boolean, opts?: RequestOptions & { by?: string }): Promise<void> {
    const sid = encodePathSegment("sessionId", sessionId);
    const eid = encodePathSegment("effectId", effectId);
    const body = toJsonString(
      DecideApprovalRequestSchema,
      create(DecideApprovalRequestSchema, {
        approve,
        by: opts?.by ?? "",
      }),
    );
    await this.#doEmpty("POST", `/v1/sessions/${sid}/approvals/${eid}`, {
      body,
      expectedStatuses: [204],
      signal: opts?.signal,
    });
  }

  /** Submits a JSON response to a pending interaction. Pass the version from EffectDispatched.interaction. */
  async respondInteraction(
    sessionId: string,
    interactionId: string,
    responseId: string,
    payloadJson?: Uint8Array | string,
    opts?: RequestOptions & { version?: bigint; dataLabels?: string[]; responseRef?: string; responseSha256?: string },
  ): Promise<RespondInteractionResponse> {
    const sid = encodePathSegment("sessionId", sessionId);
    const iid = encodePathSegment("interactionId", interactionId);
    const rawPayload = payloadJson === undefined ? (opts?.responseRef ? new Uint8Array(0) : "null") : payloadJson;
    const bytes = typeof rawPayload === "string" ? utf8Encoder.encode(rawPayload) : rawPayload;
    const body = toJsonString(
      RespondInteractionRequestSchema,
      create(RespondInteractionRequestSchema, {
        version: opts?.version ?? 1n,
        responseId,
        response: bytes,
        responseRef: opts?.responseRef ?? "",
        responseSha256: opts?.responseSha256 ?? "",
        dataLabels: opts?.dataLabels ?? [],
      }),
    );
    const res = await this.#doJson("POST", `/v1/sessions/${sid}/interactions/${iid}/responses`, RespondInteractionResponseSchema, {
      body,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    if (!res.interactionId || !res.responseId) throw new Error("invalid kernel response");
    return res;
  }

  async cancelEffect(sessionId: string, effectId: string, opts?: RequestOptions): Promise<void> {
    const sid = encodePathSegment("sessionId", sessionId);
    const eid = encodePathSegment("effectId", effectId);
    await this.#doEmpty("POST", `/v1/sessions/${sid}/effects/${eid}/cancel`, {
      expectedStatuses: [204],
      signal: opts?.signal,
    });
  }

  // --- Artifacts (Fail-Closed SHA-256) ---

  /** Uploads immutable artifact bytes into `sessionId` and verifies returned ID, URI, owner, size, and SHA-256. */
  async uploadArtifact(
    sessionId: string,
    name: string,
    data: Uint8Array,
    opts?: RequestOptions & { mimeType?: string },
  ): Promise<ArtifactMetaView> {
    const sid = encodePathSegment("sessionId", sessionId);
    if (!name.trim()) throw new Error("name is required");
    const sentSha256 = await sha256Hex(data);
    const query = new URLSearchParams({ name });
    const payload = new Uint8Array(new ArrayBuffer(data.byteLength));
    payload.set(data);
    const { ac, cleanup } = this.#linkAbort(opts?.signal);
    try {
      const response = await this.#fetchResponse("POST", `/v1/sessions/${sid}/artifacts`, {
        query,
        body: payload,
        contentType: opts?.mimeType || "application/octet-stream",
        accept: "application/json",
        expectedStatuses: [200, 201],
        ac,
        callerSignal: opts?.signal,
      });
      const limit = this.#cfg.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
      let raw: string;
      try {
        raw = await readBoundedText(response.body, limit);
      } catch (err) {
        if (this.#stopped) throw new StoppedError();
        if (opts?.signal?.aborted) throw opts.signal.reason;
        if (err instanceof Error && err.message === "HTTP response too large") throw err;
        throw new Error("kernel transport failed");
      }
      let meta: ArtifactMetaView;
      try {
        meta = strictFromJsonString(ArtifactMetaViewSchema, raw);
      } catch {
        throw new Error("invalid kernel response");
      }
      if (
        !meta.id.trim() ||
        meta.uri !== `artifact://${meta.id}` ||
        meta.sessionId !== sessionId ||
        meta.size === undefined ||
        meta.size !== BigInt(data.byteLength) ||
        !HEX64_RE.test(meta.sha256) ||
        meta.sha256.toLowerCase() !== sentSha256
      ) {
        throw new ArtifactIntegrityError("artifact upload metadata mismatch");
      }
      return meta;
    } finally {
      cleanup();
    }
  }

  /** Lists artifacts belonging to `sessionId` and verifies ID, URI, owner, and SHA-256 format on every entry. */
  async listArtifacts(sessionId: string, opts?: RequestOptions): Promise<ArtifactMetaView[]> {
    const sid = encodePathSegment("sessionId", sessionId);
    const res = await this.#doJson("GET", `/v1/sessions/${sid}/artifacts`, ListArtifactsResponseSchema, {
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    for (const meta of res.artifacts) {
      if (!meta.id.trim() || meta.uri !== `artifact://${meta.id}` || !HEX64_RE.test(meta.sha256) || meta.sessionId !== sessionId) {
        throw new ArtifactIntegrityError("artifact list metadata integrity mismatch");
      }
    }
    return res.artifacts;
  }

  /** Fetches metadata for `artifactId` (bare ID or `artifact://` URI) and verifies ID, URI, and SHA-256 format. */
  async getArtifactMeta(artifactId: string, opts?: RequestOptions): Promise<ArtifactMetaView> {
    const bareId = normalizeArtifactId(artifactId);
    const aid = encodePathSegment("artifactId", bareId);
    const meta = await this.#doJson("GET", `/v1/artifacts/${aid}/meta`, ArtifactMetaViewSchema, {
      expectedStatuses: [200],
      signal: opts?.signal,
    });
    if (meta.id !== bareId || meta.uri !== `artifact://${bareId}` || !HEX64_RE.test(meta.sha256)) {
      throw new ArtifactIntegrityError("artifact metadata integrity mismatch");
    }
    return meta;
  }

  /**
   * Downloads artifact bytes and verifies `Content-Length`, `X-Yanshi-Session`, and
   * `X-Yanshi-Artifact-SHA256` against WebCrypto SHA-256 before exposing any bytes.
   */
  async downloadArtifact(
    artifactId: string,
    opts?: RequestOptions & { sessionId?: string; expectedSha256?: string; maxBytes?: number },
  ): Promise<ArtifactDownloadResult> {
    const bareId = normalizeArtifactId(artifactId);
    const aid = encodePathSegment("artifactId", bareId);
    const maxBytes = opts?.maxBytes ?? DEFAULT_MAX_ARTIFACT_DOWNLOAD_BYTES;
    if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
      throw new Error("maxBytes must be a positive safe integer");
    }
    const extraHeaders: Record<string, string> = { "Accept-Encoding": "identity" };
    if (opts?.sessionId) extraHeaders["X-Yanshi-Session"] = opts.sessionId;

    const { ac, cleanup } = this.#linkAbort(opts?.signal);
    try {
      const response = await this.#fetchResponse("GET", `/v1/artifacts/${aid}`, {
        accept: "application/octet-stream",
        extraHeaders,
        expectedStatuses: [200],
        ac,
        callerSignal: opts?.signal,
      });

      const contentLength = response.headers.get("Content-Length");
      if (contentLength !== null) {
        const trimmedCl = contentLength.trim();
        if (!DECIMAL_NONNEG_RE.test(trimmedCl)) {
          void response.body?.cancel().catch(() => {});
          throw new ArtifactIntegrityError("invalid Content-Length header");
        }
        if (BigInt(trimmedCl) > BigInt(maxBytes)) {
          void response.body?.cancel().catch(() => {});
          throw new ArtifactIntegrityError("artifact exceeds maxBytes");
        }
      }

      let data: Uint8Array;
      try {
        data = await readBoundedBytes(response.body, maxBytes);
      } catch (err) {
        if (this.#stopped) throw new StoppedError();
        if (opts?.signal?.aborted) throw opts.signal.reason;
        if (err instanceof Error && err.message === "HTTP response too large") {
          throw new ArtifactIntegrityError("artifact exceeds maxBytes");
        }
        throw new Error("kernel transport failed");
      }

      if (contentLength !== null && BigInt(contentLength.trim()) !== BigInt(data.byteLength)) {
        throw new ArtifactIntegrityError("artifact Content-Length mismatch");
      }

      const headerSession = (response.headers.get("X-Yanshi-Session") ?? "").trim();
      if (opts?.sessionId && headerSession !== opts.sessionId) {
        throw new ArtifactIntegrityError("artifact X-Yanshi-Session mismatch");
      }

      const headerSha = (response.headers.get("X-Yanshi-Artifact-SHA256") ?? "").trim();
      if (!LOWER_HEX64_RE.test(headerSha)) {
        throw new ArtifactIntegrityError("missing or malformed X-Yanshi-Artifact-SHA256 header");
      }

      const actualSha = await sha256Hex(data);
      if (actualSha !== headerSha) {
        throw new ArtifactIntegrityError("artifact content sha256 mismatch");
      }
      if (opts?.expectedSha256 && actualSha !== opts.expectedSha256.trim().toLowerCase()) {
        throw new ArtifactIntegrityError("artifact sha256 does not match caller expectation");
      }

      const name = decodeArtifactName(response.headers.get("X-Yanshi-Artifact-Name") ?? "");
      const mimeType = response.headers.get("Content-Type") || "application/octet-stream";
      return { id: bareId, sessionId: headerSession, name, mimeType, sha256: actualSha, data };
    } finally {
      cleanup();
    }
  }

  // --- Events & SSE Streaming ---

  async listEvents(
    sessionId: string,
    filter?: { after?: bigint; limit?: number; excludeSuperseded?: boolean; eventView?: string; auditThrough?: bigint },
    opts?: RequestOptions,
  ): Promise<ListEventsResponse> {
    const sid = encodePathSegment("sessionId", sessionId);
    const query = new URLSearchParams();
    if (filter?.after !== undefined && filter.after > 0n) query.set("after", filter.after.toString());
    if (filter?.limit !== undefined && filter.limit > 0) query.set("limit", String(filter.limit));
    if (filter?.excludeSuperseded) query.set("exclude_superseded", "true");
    if (filter?.eventView) query.set("event_view", filter.eventView);
    if (filter?.auditThrough !== undefined && filter.auditThrough > 0n) query.set("audit_through", filter.auditThrough.toString());
    return this.#doJson("GET", `/v1/sessions/${sid}/events`, ListEventsResponseSchema, {
      query,
      expectedStatuses: [200],
      signal: opts?.signal,
    });
  }

  /**
   * Opens one gateway SSE stream (`GET /v1/sessions/{id}/stream`) starting after `after`
   * and returns the last delivered durable event sequence when `session_deleted` ends the stream.
   * Throws `StreamTokenExpiredError` on `token_expired` and `StreamClosedError` on unannounced EOF.
   */
  async streamSession(
    sessionId: string,
    after: bigint,
    handler: SessionHandler & { onReady?: () => void },
    opts?: RequestOptions & { eventView?: string },
  ): Promise<bigint> {
    if (after < 0n) throw new Error("after must be non-negative");
    const sid = encodePathSegment("sessionId", sessionId);
    const query = new URLSearchParams();
    if (opts?.eventView) query.set("event_view", opts.eventView);
    const extraHeaders: Record<string, string> = {};
    if (after > 0n) extraHeaders["Last-Event-ID"] = after.toString();

    const { ac, cleanup } = this.#linkAbort(opts?.signal);
    let lastSeq = after;
    try {
      const response = await this.#fetchResponse("GET", `/v1/sessions/${sid}/stream`, {
        query,
        accept: "text/event-stream",
        extraHeaders,
        expectedStatuses: [200],
        ac,
        callerSignal: opts?.signal,
      });
      if (parseMediaType(response.headers.get("Content-Type")) !== "text/event-stream" || !response.body) {
        void response.body?.cancel().catch(() => {});
        throw new Error("invalid kernel response");
      }
      this.#call(() => handler.onReady?.());

      const maxBytes = this.#cfg.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
      const reader = response.body.getReader();
      const utf8 = new TextDecoder("utf-8", { fatal: true });
      let lineChunks: Uint8Array[] = [];
      let lineBytes = 0;
      let frameBytes = 0;
      let frame: SseFrame = { kind: "", dataLines: [] };

      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          if (!value || value.byteLength === 0) continue;

          let start = 0;
          while (start < value.byteLength) {
            const nl = value.indexOf(0x0a, start);
            if (nl === -1) {
              const tail = value.subarray(start);
              frameBytes += tail.byteLength;
              lineBytes += tail.byteLength;
              if (frameBytes > maxBytes) throw new Error("SSE frame too large");
              lineChunks.push(tail);
              break;
            }
            const segLen = nl - start + 1;
            frameBytes += segLen;
            if (frameBytes > maxBytes) throw new Error("SSE frame too large");

            const seg = value.subarray(start, nl);
            let lineBuf = concatBytes(lineChunks, seg, lineBytes + seg.byteLength);
            lineChunks = [];
            lineBytes = 0;
            if (lineBuf.byteLength > 0 && lineBuf[lineBuf.byteLength - 1] === 0x0d) {
              lineBuf = lineBuf.subarray(0, lineBuf.byteLength - 1);
            }
            const line = utf8.decode(lineBuf);
            start = nl + 1;

            if (line.length > 0) {
              addSseLine(frame, line);
              continue;
            }
            if (frame.kind === "" && frame.id === undefined && frame.dataLines.length === 0) {
              frameBytes = 0;
              continue;
            }

            const outcome = this.#deliverSseFrame(sessionId, frame, lastSeq, handler);
            if (outcome === "deleted") {
              void reader.cancel().catch(() => {});
              this.#call(() => handler.onEnded?.("deleted"));
              return lastSeq;
            }
            if (outcome === "token_expired") {
              void reader.cancel().catch(() => {});
              throw new StreamTokenExpiredError(lastSeq);
            }
            if (typeof outcome === "bigint") {
              lastSeq = outcome;
            }
            frame = { kind: "", dataLines: [] };
            frameBytes = 0;
          }
        }
      } catch (err) {
        void reader.cancel().catch(() => {});
        if (this.#stopped) throw new StoppedError();
        if (opts?.signal?.aborted) throw opts.signal.reason;
        if (
          err instanceof StreamTokenExpiredError ||
          err instanceof StreamClosedError ||
          (err instanceof Error && (err.message === "SSE frame too large" || err.message === "invalid SSE frame"))
        ) {
          throw err;
        }
        throw new StreamClosedError(lastSeq, "session stream transport failed");
      } finally {
        reader.releaseLock();
      }
      if (this.#stopped) throw new StoppedError();
      if (opts?.signal?.aborted) throw opts.signal.reason;
      throw new StreamClosedError(lastSeq);
    } finally {
      cleanup();
    }
  }

  /**
   * Opens a long-lived auto-reconnecting SSE subscription for `sessionId` starting after `after`.
   * Defaults `eventView` to `"interactions.v1"` so interaction disclosures and evidence flow automatically;
   * pass `{ eventView: "" }` to request the base public stream.
   */
  subscribe(sessionId: string, after: bigint, handler: SessionHandler, opts?: { eventView?: string }): () => void {
    if (this.#stopped) return () => {};
    const eventView = opts?.eventView ?? "interactions.v1";
    const subAc = new AbortController();
    this.#inflight.add(subAc);
    void this.#subscribeLoop(sessionId, after, handler, eventView, subAc).finally(() => {
      this.#inflight.delete(subAc);
    });
    return () => {
      subAc.abort();
      this.#inflight.delete(subAc);
    };
  }

  async #subscribeLoop(
    sessionId: string,
    after: bigint,
    handler: SessionHandler,
    eventView: string,
    subAc: AbortController,
  ): Promise<void> {
    const min = this.#cfg.minBackoffMs ?? 500;
    const max = this.#cfg.maxBackoffMs ?? 30_000;
    let backoff = min;
    let cursor = after;
    let retried401 = false;

    const wrapped: SessionHandler = {
      onReady: () => {
        backoff = min;
        retried401 = false;
        handler.onReady?.();
      },
      onEvent: (e) => {
        if (e.seq > cursor) cursor = e.seq;
        handler.onEvent(e);
      },
      onDelta: handler.onDelta ? (d) => handler.onDelta!(d) : undefined,
      onStreamCancelled: handler.onStreamCancelled ? (c) => handler.onStreamCancelled!(c) : undefined,
      onEnded: handler.onEnded ? (r) => handler.onEnded!(r) : undefined,
    };

    while (!this.#stopped && !subAc.signal.aborted) {
      let retryDelayMs: number | undefined;
      try {
        await this.streamSession(sessionId, cursor, wrapped, { signal: subAc.signal, eventView });
        return;
      } catch (err) {
        if (this.#stopped || subAc.signal.aborted || err instanceof StoppedError) {
          return;
        }
        if (err instanceof StreamTokenExpiredError) {
          if (err.lastSeq > cursor) cursor = err.lastSeq;
          backoff = min;
          retried401 = false;
          continue;
        }
        if (err instanceof StreamClosedError) {
          if (err.lastSeq > cursor) cursor = err.lastSeq;
        } else if (err instanceof RequestError) {
          if (err.status === 404 || err.code === "not_found") {
            this.#call(() => handler.onEnded?.("not_found"));
            return;
          }
          if (err.status === 403 || err.code === "forbidden") {
            this.#call(() => handler.onEnded?.("forbidden"));
            return;
          }
          if (err.status === 401 || err.code === "unauthenticated") {
            if (this.#cfg.tokenSource && !retried401) {
              retried401 = true;
              continue;
            }
            this.#call(() => handler.onEnded?.("unauthenticated"));
            return;
          }
          if (err.retryAt) {
            const until = err.retryAt.getTime() - Date.now();
            if (until > 0) retryDelayMs = until;
          }
        }
      }
      if (this.#stopped || subAc.signal.aborted) return;
      const delay = retryDelayMs ?? backoff + Math.random() * (backoff / 2);
      await this.#sleep(delay, subAc.signal);
      backoff = Math.min(backoff * 2, max);
    }
  }

  #deliverSseFrame(
    sessionId: string,
    frame: SseFrame,
    lastSeq: bigint,
    handler: SessionHandler,
  ): bigint | "deleted" | "token_expired" | void {
    if (frame.dataLines.length === 0 || (frame.kind !== "event" && frame.id !== undefined)) {
      throw new Error("invalid SSE frame");
    }
    const payload = frame.dataLines.join("\n");
    switch (frame.kind) {
      case "event": {
        if (frame.id === undefined || frame.id <= lastSeq) throw new Error("invalid SSE frame");
        let ev;
        try {
          ev = strictFromJsonString(EventSchema, payload);
        } catch {
          throw new Error("invalid SSE frame");
        }
        if (ev.sessionId !== sessionId || ev.seq !== frame.id || ev.payload.case === undefined) {
          throw new Error("invalid SSE frame");
        }
        this.#call(() => handler.onEvent(ev));
        return frame.id;
      }
      case "delta": {
        let delta;
        try {
          delta = strictFromJsonString(LiveDeltaSchema, payload);
        } catch {
          throw new Error("invalid SSE frame");
        }
        if (delta.sessionId !== sessionId || !delta.execId) {
          throw new Error("invalid SSE frame");
        }
        if (handler.onDelta) this.#call(() => handler.onDelta!(delta));
        return;
      }
      case "stream_cancelled": {
        let cancel;
        try {
          cancel = strictFromJsonString(StreamCancelledSchema, payload);
        } catch {
          throw new Error("invalid SSE frame");
        }
        if (!cancel.streamId || !cancel.cancelId) {
          throw new Error("invalid SSE frame");
        }
        if (handler.onStreamCancelled) this.#call(() => handler.onStreamCancelled!(cancel));
        return;
      }
      case "token_expired": {
        try {
          assertEmptyJsonObject(payload);
        } catch {
          throw new Error("invalid SSE frame");
        }
        return "token_expired";
      }
      case "session_deleted": {
        try {
          assertEmptyJsonObject(payload);
        } catch {
          throw new Error("invalid SSE frame");
        }
        return "deleted";
      }
      default:
        throw new Error("invalid SSE frame");
    }
  }

  // --- Internal HTTP Helpers ---

  async #token(): Promise<string> {
    const cfg = this.#cfg;
    if (cfg.tokenSource) {
      try {
        const token = await cfg.tokenSource();
        if (!token.trim()) throw new Error("empty token");
        return token;
      } catch {
        throw new Error("kernel credentials unavailable");
      }
    }
    if (cfg.token !== undefined && cfg.token !== "" && cfg.token.trim() === "") {
      throw new Error("kernel credentials unavailable");
    }
    return cfg.token ?? "";
  }

  #assertActive(signal?: AbortSignal): void {
    if (this.#stopped) throw new StoppedError();
    signal?.throwIfAborted();
  }

  #linkAbort(signal?: AbortSignal): { ac: AbortController; cleanup: () => void } {
    this.#assertActive(signal);
    const ac = new AbortController();
    this.#inflight.add(ac);
    let onAbort: (() => void) | undefined;
    if (signal) {
      onAbort = () => ac.abort(signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
    }
    return {
      ac,
      cleanup: () => {
        this.#inflight.delete(ac);
        if (signal && onAbort) signal.removeEventListener("abort", onAbort);
      },
    };
  }

  async #fetchResponse(
    method: string,
    path: string,
    opts: {
      query?: URLSearchParams;
      body?: BodyInit;
      contentType?: string;
      accept: string;
      extraHeaders?: Record<string, string>;
      expectedStatuses: number[];
      ac: AbortController;
      callerSignal?: AbortSignal;
    },
  ): Promise<Response> {
    const endpoint = buildEndpointUrl(this.#cfg.baseUrl, path, opts.query);
    const token = await this.#token();
    this.#assertActive(opts.callerSignal);

    const headers: Record<string, string> = { Accept: opts.accept, ...opts.extraHeaders };
    if (opts.contentType !== undefined) headers["Content-Type"] = opts.contentType;
    else if (typeof opts.body === "string") headers["Content-Type"] = "application/json";
    if (token) headers.Authorization = `Bearer ${token}`;
    if (this.#cfg.businessLine) headers["X-Business-Line"] = this.#cfg.businessLine;
    if (this.#cfg.endUser) headers["X-End-User"] = this.#cfg.endUser;

    const fetchFn = this.#cfg.fetch ?? globalThis.fetch;
    let response: Response;
    try {
      response = await fetchFn(endpoint, {
        method,
        headers,
        body: opts.body,
        redirect: "error",
        credentials: "omit",
        cache: "no-store",
        signal: opts.ac.signal,
      });
    } catch {
      if (this.#stopped) throw new StoppedError();
      if (opts.callerSignal?.aborted) throw opts.callerSignal.reason;
      throw new Error("kernel transport failed");
    }

    if (!opts.expectedStatuses.includes(response.status)) {
      if (response.status >= 200 && response.status < 300) {
        void response.body?.cancel().catch(() => {});
        throw new Error("invalid kernel response");
      }
      let raw = "";
      try {
        raw = await readBoundedText(response.body, MAX_ERROR_BODY_BYTES);
      } catch {
        if (this.#stopped) throw new StoppedError();
        if (opts.callerSignal?.aborted) throw opts.callerSignal.reason;
      }
      throw parseHttpRejection(response.status, raw, response.headers.get("Retry-After"));
    }
    return response;
  }

  async #doJson<T extends DescMessage>(
    method: string,
    path: string,
    schema: T,
    opts: { query?: URLSearchParams; body?: string; expectedStatuses: number[]; signal?: AbortSignal },
  ): Promise<MessageShape<T>> {
    const { ac, cleanup } = this.#linkAbort(opts.signal);
    try {
      const response = await this.#fetchResponse(method, path, {
        query: opts.query,
        body: opts.body,
        accept: "application/json",
        expectedStatuses: opts.expectedStatuses,
        ac,
        callerSignal: opts.signal,
      });
      const limit = this.#cfg.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
      let raw: string;
      try {
        raw = await readBoundedText(response.body, limit);
      } catch (err) {
        if (this.#stopped) throw new StoppedError();
        if (opts.signal?.aborted) throw opts.signal.reason;
        if (err instanceof Error && err.message === "HTTP response too large") throw err;
        throw new Error("kernel transport failed");
      }
      try {
        return strictFromJsonString(schema, raw);
      } catch {
        throw new Error("invalid kernel response");
      }
    } finally {
      cleanup();
    }
  }

  async #doEmpty(
    method: string,
    path: string,
    opts: { query?: URLSearchParams; body?: string; expectedStatuses: number[]; signal?: AbortSignal },
  ): Promise<void> {
    const { ac, cleanup } = this.#linkAbort(opts.signal);
    try {
      const response = await this.#fetchResponse(method, path, {
        query: opts.query,
        body: opts.body,
        accept: "application/json",
        expectedStatuses: opts.expectedStatuses,
        ac,
        callerSignal: opts.signal,
      });
      let bytes: Uint8Array;
      try {
        bytes = await readBoundedBytes(response.body, MAX_ERROR_BODY_BYTES);
      } catch {
        if (this.#stopped) throw new StoppedError();
        if (opts.signal?.aborted) throw opts.signal.reason;
        throw new Error("kernel transport failed");
      }
      if (bytes.byteLength !== 0) {
        throw new Error("invalid kernel response");
      }
    } finally {
      cleanup();
    }
  }

  #call(fn: () => void): void {
    try {
      fn();
    } catch (e) {
      const report = this.#cfg.onHandlerError;
      if (report) report(e);
      else
        queueMicrotask(() => {
          throw e;
        });
    }
  }

  #sleep(ms: number, signal: AbortSignal): Promise<void> {
    if (this.#stopped || signal.aborted) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(t);
        this.#timers.delete(done);
        signal.removeEventListener("abort", done);
        resolve();
      };
      const t = setTimeout(done, ms);
      this.#timers.add(done);
      signal.addEventListener("abort", done, { once: true });
    });
  }
}
