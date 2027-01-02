// Shared types, errors, and content helpers for the Yanshi v1 client SDK.

import type { MessageInitShape } from "@bufbuild/protobuf";
import type { ContentBlock, Event } from "./gen/yanshi/v1/event_pb.js";
import { ContentBlockSchema } from "./gen/yanshi/v1/event_pb.js";
import type { LiveDelta, StreamCancelled } from "./gen/yanshi/v1/control_pb.js";

export const VERSION = "0.2.0";

export interface ClientConfig {
  /** Gateway HTTP(S) base URL, e.g. "https://api.example.com" or "http://127.0.0.1:8080". */
  baseUrl: string;
  /**
   * Returns a nonempty business-line-issued bearer token on each request / stream attempt.
   * A failed refresh never falls back to static or anonymous access.
   */
  tokenSource?: () => string | Promise<string>;
  /** Static bearer token used only when tokenSource is omitted. */
  token?: string;
  /** Optional scope headers used only in local unrestricted dev mode. */
  businessLine?: string;
  endUser?: string;
  /** Custom Fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof globalThis.fetch;
  /** Maximum HTTP response / single SSE frame size in bytes (default: 8 MiB). */
  maxBodyBytes?: number;
  /** Handles exceptions thrown by subscription callbacks; defaults to rethrowing in a microtask. */
  onHandlerError?: (e: unknown) => void;
  /** Initial and maximum SSE reconnect backoff in milliseconds (defaults: 500 and 30000). */
  minBackoffMs?: number;
  maxBackoffMs?: number;
}

/** Callbacks for a session subscription. Invoked serially in arrival order. */
export interface SessionHandler {
  onEvent(e: Event): void;
  /** Live streaming delta: `snapshot` replaces the draft; `end` clears the uncommitted draft (see Draft). */
  onDelta?(d: LiveDelta): void;
  /** Text stream cancellation signal; forwarded to Draft to clear matching generations. */
  onStreamCancelled?(cancel: StreamCancelled): void;
  /** Invoked when the SSE stream connection is established (HTTP 200 text/event-stream). */
  onReady?(): void;
  /** Gateway closed the subscription: "not_found", "forbidden", "deleted", "unauthenticated", or "error". */
  onEnded?(reason: string): void;
}

/** Gateway rejected an HTTP request; `code` and `reason` carry validated machine classifications without leaking response text. */
export class RequestError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryAt?: Date,
    readonly reason = "",
    readonly status?: number,
  ) {
    super(code ? `${code}: ${message}` : message);
    this.name = "RequestError";
  }
}

/** Match a gateway error code and optionally an exact reason. */
export function isStatus(error: unknown, code: string, reason = ""): boolean {
  return !!code && error instanceof RequestError && error.code === code && (!reason || error.reason === reason);
}

/** Client has been stopped via `stop()`. */
export class StoppedError extends Error {
  constructor() {
    super("client stopped");
    this.name = "StoppedError";
  }
}

/** Recoverable signal emitted by `streamSession` when the gateway ends an SSE stream on token expiry. */
export class StreamTokenExpiredError extends Error {
  constructor(readonly lastSeq: bigint) {
    super("session stream token expired");
    this.name = "StreamTokenExpiredError";
  }
}

/** Signal emitted by `streamSession` when an SSE stream closes without a terminal gateway event. */
export class StreamClosedError extends Error {
  constructor(
    readonly lastSeq: bigint,
    message = "session stream closed unexpectedly",
  ) {
    super(message);
    this.name = "StreamClosedError";
  }
}

/** Raised when artifact metadata or downloaded bytes fail Fail-Closed integrity verification. */
export class ArtifactIntegrityError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ArtifactIntegrityError";
  }
}

/** Verified artifact payload downloaded from `GET /v1/artifacts/{id}`. */
export interface ArtifactDownloadResult {
  id: string;
  sessionId: string;
  name: string;
  mimeType: string;
  sha256: string;
  data: Uint8Array;
}

export interface RequestOptions {
  signal?: AbortSignal;
}

/** Outcome of submitting input to a session execution. */
export interface SubmitResult {
  execId: string;
  /** True when the input steered an active execution. */
  steered: boolean;
  /** True when an input with the same input ID was already accepted. */
  duplicate: boolean;
}

export type ContentBlockInit = MessageInitShape<typeof ContentBlockSchema>;

export interface StructuredContextInit {
  /** Schema URI identifying the structure of data (<= 256 chars). */
  schemaUri?: string;
  /** Media type of data (defaults to "application/json", <= 128 chars). */
  mediaType?: string;
  /** Structured context payload (<= 16384 bytes once encoded). */
  data: Uint8Array | string | Record<string, unknown>;
}

/** Creates a plain-text content block. */
export function text(s: string): ContentBlockInit {
  return { kind: { case: "text", value: { text: s } } };
}

/**
 * Creates a domain-neutral structured context block submitted alongside user input.
 * At most one structured context block is allowed per input and cannot be the sole block.
 */
export function structuredContext(c: StructuredContextInit): ContentBlockInit {
  const bytes =
    c.data instanceof Uint8Array ? c.data : new TextEncoder().encode(typeof c.data === "string" ? c.data : JSON.stringify(c.data));
  return {
    kind: {
      case: "context",
      value: {
        schemaUri: c.schemaUri ?? "",
        mediaType: c.mediaType ?? "application/json",
        data: bytes,
      },
    },
  };
}

/** Generates a random client-side input ID. */
export function newInputId(): string {
  const b = new Uint8Array(16);
  globalThis.crypto.getRandomValues(b);
  return "in_" + Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

/** Concatenates all plain text from a list of content blocks. */
export function textOf(blocks: readonly ContentBlock[]): string {
  return blocks.map((b) => (b.kind.case === "text" ? b.kind.value.text : "")).join("");
}
