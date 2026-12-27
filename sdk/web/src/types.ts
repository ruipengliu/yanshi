// Shared types, errors, and content helpers for the Yanshi v2 client SDK.

import { create, type MessageInitShape } from "@bufbuild/protobuf";
import type { ContentBlock, Event } from "./gen/yanshi/v2/event_pb.js";
import { ContentBlockSchema } from "./gen/yanshi/v2/event_pb.js";
import {
  type ClientRequestSchema,
  type LiveDelta,
  type Presence,
  StreamFeaturesSchema,
  type StreamCancelled,
  type StreamFeatures,
} from "./gen/yanshi/v2/node_pb.js";

export const VERSION = "0.2.0";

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
  /** Gateway WebSocket URL, e.g. wss://example.com/v2/connect. */
  url: string;
  /** Persistent device ID (Hello.node_id) preserved across reloads for presence and notifications. */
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
  /**
   * Push channel and device token (e.g. Web Push). When set, registers this device for notifications.
   * `pushToken` is invoked on each connect attempt; returning an empty string skips registration.
   */
  pushPlatform?: string;
  pushToken?: () => string | Promise<string>;
  /** Enable when the host player can report actual consumed source sample watermarks. */
  renderedSampleAck?: boolean;
  /** Custom WebSocket factory; defaults to the global WebSocket. */
  webSocket?: WebSocketFactory;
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
  /** Connected viewers for this session: emitted on subscribe and on every change. */
  onPresence?(p: Presence): void;
  /** Gateway closed the subscription: "not_found", "deleted", "limit", or "error". */
  onEnded?(reason: string): void;
}

/** Gateway rejected a request; `code` mirrors HTTP API status codes ("invalid", "not_found", "conflict", etc.). */
export class RequestError extends Error {
  constructor(
    readonly code: string,
    message: string,
    /** Reset timestamp when `code` is "quota_exceeded". */
    readonly retryAt?: Date,
  ) {
    super(`${code}: ${message}`);
    this.name = "RequestError";
  }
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

export interface UIContextInit {
  /** Screen name in the host application (<= 100 chars). */
  screen?: string;
  /** Business object or URI associated with the screen (<= 500 chars). */
  ref?: string;
  /** Currently selected text (<= 2000 chars). */
  selection?: string;
  /** Relevant visible screen content (<= 8000 chars). */
  content?: string;
}

/** Creates a plain-text content block. */
export function text(s: string): ContentBlockInit {
  return { kind: { case: "text", value: { text: s } } };
}

/**
 * Creates a UI context content block submitted alongside user input.
 * At most one UI context block is allowed per input and cannot be the sole block.
 */
export function uiContext(c: UIContextInit): ContentBlockInit {
  return { kind: { case: "uiContext", value: c } };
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

export function intersectStreamFeatures(offer?: StreamFeatures, accepted?: StreamFeatures): StreamFeatures | undefined {
  if (!offer?.version || !accepted?.version) return undefined;
  return create(StreamFeaturesSchema, {
    version: Math.min(offer.version, accepted.version),
    receivedAck: offer.receivedAck && accepted.receivedAck,
    renderedSampleAck: offer.renderedSampleAck && accepted.renderedSampleAck,
  });
}
