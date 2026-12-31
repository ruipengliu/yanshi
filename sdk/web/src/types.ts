// Shared types, errors, and content helpers for the Yanshi v1 client SDK.

import type { MessageInitShape } from "@bufbuild/protobuf";
import type { ContentBlock, Event } from "./gen/yanshi/v1/event_pb.js";
import { ContentBlockSchema } from "./gen/yanshi/v1/event_pb.js";
import { type ClientRequestSchema, type LiveDelta, type StreamCancelled } from "./gen/yanshi/v1/node_pb.js";

export const VERSION = "0.1.0";

/** Minimal WebSocket subset supported by browsers and Node.js 22+. */
export interface WebSocketLike {
  binaryType: string;
  send(data: Uint8Array): void;
  close(code?: number, reason?: string): void;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onclose: ((ev: unknown) => void) | null;
  onerror: ((ev: unknown) => void) | null;
}

export type WebSocketFactory = (url: string) => WebSocketLike;

export interface ClientConfig {
  /** Gateway WebSocket URL, e.g. wss://example.com/v1/connect. */
  url: string;
  /** Persistent device ID (Hello.node_id) preserved across reloads. */
  deviceId: string;
  /**
   * Returns a nonempty business-line-issued end-user token on each connection
   * attempt. A failed refresh never falls back to static or anonymous access.
   */
  tokenSource?: () => string | Promise<string>;
  /** Static token used only when tokenSource is omitted (development). */
  token?: string;
  businessLine?: string;
  endUser?: string;
  /** Human-readable device label, e.g. "Chrome on MacBook". */
  label?: string;
  /** Device kind, e.g. "browser". */
  kind?: string;
  hostApp?: string;
  /** Custom WebSocket factory; defaults to the global WebSocket. */
  webSocket?: WebSocketFactory;
  /** Fetch implementation for HTTP input status queries. Defaults to global fetch. */
  fetch?: typeof globalThis.fetch;
  /** Invoked after each successful handshake with the gateway-assigned label. */
  onConnected?: (label: string) => void;
  /** Invoked when the connection drops (reconnect runs automatically). */
  onDisconnected?: (reason: unknown) => void;
  /** Handles exceptions thrown by callbacks; defaults to rethrowing in a microtask. */
  onHandlerError?: (e: unknown) => void;
  /** Initial and maximum reconnect backoff in milliseconds (defaults: 500 and 30000). */
  minBackoffMs?: number;
  maxBackoffMs?: number;
  /** Timeout in milliseconds waiting for the Welcome handshake frame (default: 10000). */
  handshakeTimeoutMs?: number;
}

/** Callbacks for a session subscription. Invoked serially in arrival order. */
export interface SessionHandler {
  onEvent(e: Event): void;
  /** Live streaming delta: `snapshot` replaces the draft; `end` clears the uncommitted draft (see Draft). */
  onDelta?(d: LiveDelta): void;
  /** Text stream cancellation signal; forwarded to Draft to clear matching generations. */
  onStreamCancelled?(cancel: StreamCancelled): void;
  /** Gateway closed the subscription: "not_found", "deleted", "limit", or "error". */
  onEnded?(reason: string): void;
}

/** Gateway rejected a request; `code` mirrors HTTP API status codes ("invalid", "not_found", "conflict", etc.). */
export class RequestError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryAt?: Date,
    readonly reason = "",
    readonly status?: number,
  ) {
    super(`${code}: ${message}`);
    this.name = "RequestError";
  }
}

/** Match a gateway code and optionally an exact reason. WebSocket errors carry only a code. */
export function isStatus(error: unknown, code: string, reason = ""): boolean {
  return !!code && error instanceof RequestError && error.code === code && (!reason || error.reason === reason);
}

/**
 * Request was sent before the connection dropped, so its outcome is unknown.
 * Submissions with an input ID retry automatically across reconnects.
 */
export class DisconnectedError extends Error {
  constructor() {
    super("connection lost before response; outcome unknown");
    this.name = "DisconnectedError";
  }
}

/** Client has been stopped via `stop()`. */
export class StoppedError extends Error {
  constructor() {
    super("client stopped");
    this.name = "StoppedError";
  }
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
export type ClientRequestInit = MessageInitShape<typeof ClientRequestSchema>;

export interface StructuredContextInit {
  /** Schema URI identifying the structure of data (<= 256 chars). */
  schemaUri?: string;
  /** Media type of data (defaults to "application/json", <= 128 chars). */
  mediaType?: string;
  /** Structured context payload (<= 16384 bytes once encoded). */
  data: Uint8Array | string | Record<string, unknown>;
}

export interface UIContextInit {
  /** Screen name in the host application. */
  screen?: string;
  /** Business object or URI associated with the screen. */
  ref?: string;
  /** Currently selected text. */
  selection?: string;
  /** Relevant visible screen content. */
  content?: string;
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

/**
 * Convenience helper encoding UI screen context into a domain-neutral StructuredContext block.
 */
export function uiContext(c: UIContextInit): ContentBlockInit {
  return structuredContext({
    schemaUri: "yanshi://context/ui/v1",
    mediaType: "application/json",
    data: c as Record<string, unknown>,
  });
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
