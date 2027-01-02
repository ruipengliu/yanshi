// Standard Web Fetch HTTP v1 server for external Yanshi controlled effect adapters.
//
// Serves Yanshi's /v1/adapter/* ProtoJSON contract (compatible with Node.js, Deno, Bun, and Workers):
// - GET  /readyz
// - POST /v1/adapter/descriptors
// - POST /v1/adapter/prepare
// - POST /v1/adapter/controlled-dispatch (verified via ProofGuard before executing business logic)
// - POST /v1/adapter/reconcile
// - POST /v1/adapter/cancel
//
// Requests carrying non-JSON Content-Type (such as application/x-protobuf) receive
// 415 Unsupported Media Type so the kernel's httpadapter.Client automatically negotiates ProtoJSON.

import { create, isMessage, toJson, toJsonString, type DescMessage, type MessageInitShape, type MessageShape } from "@bufbuild/protobuf";
import {
  AdapterCapabilitySpecSchema,
  CancelEffectRequestSchema,
  CancelEffectResponseSchema,
  ControlledDispatchSchema,
  DispatchResponseSchema,
  PrepareRequestSchema,
  PrepareResponseSchema,
  ReconcileRequestSchema,
  ReconcileResponseSchema,
  type AdapterCapabilitySpec,
  type CancelEffectRequest,
  type CancelEffectResponse,
  type ControlledDispatch,
  type DispatchResponse,
  type PrepareRequest,
  type PrepareResponse,
  type ReconcileRequest,
  type ReconcileResponse,
} from "./gen/yanshi/v1/adapter_pb.js";
import {
  AdapterAuthError,
  ApprovalExpiredError,
  DispatchDeadlineError,
  ExecutionDeniedError,
  InvalidBindingError,
  InvalidTokenError,
  ReplayConflictError,
  textEncoder,
  type ControlledDecision,
  type ControlledExpectation,
} from "./adapter_common.js";
import type { ProofGuard } from "./adapter_proof.js";
import { readBoundedText } from "./http.js";
import { parseJsonRejectingDuplicateKeys } from "./jcs.js";
import { strictFromJsonString } from "./wire-json.js";

export const ADAPTER_TOKEN_HEADER = "x-yanshi-adapter-token";
export const DEFAULT_ADAPTER_MAX_BODY_BYTES = 2 * 1024 * 1024;

/** Full external adapter descriptor matching Go httpadapter.Client's wire format. */
export interface AdapterDescriptor {
  adapterId: string;
  receiverId: string;
  businessLines?: string[];
  recipient: string;
  resource: string;
  spec: AdapterCapabilitySpec | MessageInitShape<typeof AdapterCapabilitySpecSchema>;
}

/** Descriptor entry accepted by `AdapterApp`: either a full `AdapterDescriptor` or an `AdapterCapabilitySpec`. */
export type AdapterDescriptorInput = AdapterCapabilitySpec | MessageInitShape<typeof AdapterCapabilitySpecSchema> | AdapterDescriptor;

export type AdapterExpectationFn = (req: ControlledDispatch) => ControlledExpectation | Promise<ControlledExpectation>;

export type AdapterPrepareFn = (
  req: PrepareRequest,
) =>
  | PrepareResponse
  | MessageInitShape<typeof PrepareResponseSchema>
  | Promise<PrepareResponse | MessageInitShape<typeof PrepareResponseSchema>>;

export type AdapterDispatchFn = (
  req: ControlledDispatch,
  decision: ControlledDecision,
) =>
  | DispatchResponse
  | MessageInitShape<typeof DispatchResponseSchema>
  | Promise<DispatchResponse | MessageInitShape<typeof DispatchResponseSchema>>;

export type AdapterReconcileFn = (
  req: ReconcileRequest,
) =>
  | ReconcileResponse
  | MessageInitShape<typeof ReconcileResponseSchema>
  | Promise<ReconcileResponse | MessageInitShape<typeof ReconcileResponseSchema>>;

export type AdapterCancelFn = (
  req: CancelEffectRequest,
) =>
  | CancelEffectResponse
  | MessageInitShape<typeof CancelEffectResponseSchema>
  | Promise<CancelEffectResponse | MessageInitShape<typeof CancelEffectResponseSchema>>;

export interface AdapterAppOptions {
  /** Capability specs or full adapter descriptors served on `POST /v1/adapter/descriptors`. */
  descriptors: readonly AdapterDescriptorInput[];
  /** ProofGuard verifying approval proof, execution proof, online check, and replay protection. */
  guard: ProofGuard;
  /** Computes trusted receiver expectations independently of untrusted envelope claims. */
  expectation: AdapterExpectationFn;
  /** Executes the controlled effect strictly after `guard.authorizeControlled` succeeds. */
  onDispatch: AdapterDispatchFn;
  onPrepare?: AdapterPrepareFn;
  onReconcile?: AdapterReconcileFn;
  onCancel?: AdapterCancelFn;
  /** Optional shared bearer secret validated in constant time via `x-yanshi-adapter-token`. */
  token?: string;
  /** Maximum accepted request body size in bytes (default: 2 MiB). */
  maxBodyBytes?: number;
}

class RequestDecodeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RequestDecodeError";
  }
}

function constantTimeEqual(a: Uint8Array, b: Uint8Array): boolean {
  const maxLen = Math.max(a.byteLength, b.byteLength);
  let diff = a.byteLength ^ b.byteLength;
  for (let i = 0; i < maxLen; i++) {
    diff |= (a[i] ?? 0) ^ (b[i] ?? 0);
  }
  return diff === 0;
}

function parseMediaType(header: string | null): string {
  if (!header) return "";
  const semi = header.indexOf(";");
  return (semi >= 0 ? header.slice(0, semi) : header).trim().toLowerCase();
}

function jsonResponse(status: number, body: string, extraHeaders?: Record<string, string>): Response {
  return new Response(body, {
    status,
    headers: {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
      ...extraHeaders,
    },
  });
}

function jsonError(status: number, code: string, extraHeaders?: Record<string, string>): Response {
  return jsonResponse(status, JSON.stringify({ error: code }), extraHeaders);
}

function isAdapterDescriptor(item: AdapterDescriptorInput): item is AdapterDescriptor {
  return typeof item === "object" && item !== null && "spec" in item && item.spec !== undefined;
}

function normalizeSpec(spec: AdapterCapabilitySpec | MessageInitShape<typeof AdapterCapabilitySpecSchema>): AdapterCapabilitySpec {
  const msg = isMessage(spec, AdapterCapabilitySpecSchema) ? spec : create(AdapterCapabilitySpecSchema, spec);
  if (!msg.capabilityId.trim()) {
    throw new Error("adapter capability spec requires capabilityId");
  }
  return msg;
}

function serializeDescriptors(descriptors: readonly AdapterDescriptorInput[]): string {
  const items = descriptors.map((entry) => {
    if (isAdapterDescriptor(entry)) {
      const spec = normalizeSpec(entry.spec);
      const wire: Record<string, unknown> = {
        adapter_id: entry.adapterId,
        receiver_id: entry.receiverId,
        recipient: entry.recipient,
        resource: entry.resource,
        spec: toJson(AdapterCapabilitySpecSchema, spec),
      };
      if (entry.businessLines && entry.businessLines.length > 0) {
        wire.business_lines = [...entry.businessLines];
      }
      return wire;
    }
    return toJson(AdapterCapabilitySpecSchema, normalizeSpec(entry));
  });
  return JSON.stringify(items);
}

function encodeProto<T extends DescMessage>(schema: T, value: MessageShape<T> | MessageInitShape<T>): string {
  const msg = isMessage(value, schema) ? value : create(schema, value as MessageInitShape<T>);
  return toJsonString(schema, msg);
}

function decodeProto<T extends DescMessage>(schema: T, raw: string): MessageShape<T> {
  try {
    return strictFromJsonString(schema, raw);
  } catch {
    throw new RequestDecodeError("invalid request payload");
  }
}

async function readAdapterBody(request: Request, maxBytes: number): Promise<{ ok: true; text: string } | { ok: false; status: 400 | 413 }> {
  const cl = request.headers.get("content-length");
  if (cl !== null) {
    const trimmed = cl.trim();
    if (/^\d+$/.test(trimmed) && BigInt(trimmed) > BigInt(maxBytes)) {
      return { ok: false, status: 413 };
    }
  }
  if (!request.body) return { ok: true, text: "" };
  try {
    return { ok: true, text: await readBoundedText(request.body, maxBytes) };
  } catch (err) {
    if (err instanceof Error && err.message === "HTTP response too large") {
      return { ok: false, status: 413 };
    }
    return { ok: false, status: 400 };
  }
}

/**
 * Standard Fetch server exposing Yanshi's external HTTP v1 controlled effect adapter endpoints.
 * Compatible with Node.js, Deno, Bun, and Cloudflare Workers.
 */
export class AdapterApp {
  readonly #descriptorsJson: string;
  readonly #guard: ProofGuard;
  readonly #expectation: AdapterExpectationFn;
  readonly #onDispatch: AdapterDispatchFn;
  readonly #onPrepare?: AdapterPrepareFn;
  readonly #onReconcile?: AdapterReconcileFn;
  readonly #onCancel?: AdapterCancelFn;
  readonly #tokenBytes: Uint8Array;
  readonly #maxBodyBytes: number;

  constructor(opts: AdapterAppOptions) {
    const maxBodyBytes = opts.maxBodyBytes ?? DEFAULT_ADAPTER_MAX_BODY_BYTES;
    if (!Number.isSafeInteger(maxBodyBytes) || maxBodyBytes <= 0) {
      throw new Error("maxBodyBytes must be a positive safe integer");
    }
    this.#descriptorsJson = serializeDescriptors(opts.descriptors);
    this.#guard = opts.guard;
    this.#expectation = opts.expectation;
    this.#onDispatch = opts.onDispatch;
    this.#onPrepare = opts.onPrepare;
    this.#onReconcile = opts.onReconcile;
    this.#onCancel = opts.onCancel;
    this.#tokenBytes = opts.token ? textEncoder.encode(opts.token) : new Uint8Array(0);
    this.#maxBodyBytes = maxBodyBytes;
  }

  /** Standard Web Fetch entrypoint compatible with Node.js, Deno, Bun, and edge workers. */
  fetch = async (request: Request): Promise<Response> => {
    const url = new URL(request.url, "http://localhost");
    const path = url.pathname;

    if (request.method === "GET" && path === "/readyz") {
      return jsonResponse(200, '{"status":"ok"}');
    }
    if (!path.startsWith("/v1/adapter/")) {
      return jsonError(404, "not_found");
    }
    if (request.method !== "POST") {
      return jsonError(405, "method_not_allowed", { Allow: "POST" });
    }
    if (this.#tokenBytes.byteLength > 0) {
      const provided = request.headers.get(ADAPTER_TOKEN_HEADER);
      if (!provided || !constantTimeEqual(textEncoder.encode(provided), this.#tokenBytes)) {
        return jsonError(401, "unauthorized");
      }
    }

    const mediaType = parseMediaType(request.headers.get("content-type"));
    if (mediaType && mediaType !== "application/json") {
      return jsonError(415, "unsupported_media_type");
    }

    const read = await readAdapterBody(request, this.#maxBodyBytes);
    if (!read.ok) {
      return jsonError(read.status, read.status === 413 ? "payload_too_large" : "invalid_request");
    }
    const raw = read.text;
    const endpoint = path.slice("/v1/adapter/".length);

    if (endpoint === "descriptors") {
      if (raw.trim()) {
        try {
          const parsed = parseJsonRejectingDuplicateKeys(raw);
          if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
            return jsonError(400, "invalid_request");
          }
        } catch {
          return jsonError(400, "invalid_request");
        }
      }
      return jsonResponse(200, this.#descriptorsJson);
    }

    if (endpoint === "dispatch") {
      return jsonError(403, "legacy_dispatch_forbidden");
    }

    try {
      switch (endpoint) {
        case "prepare": {
          if (!this.#onPrepare) return jsonError(400, "prepare_not_supported");
          const req = decodeProto(PrepareRequestSchema, raw);
          const resp = await this.#onPrepare(req);
          return jsonResponse(200, encodeProto(PrepareResponseSchema, resp));
        }
        case "controlled-dispatch": {
          const req = decodeProto(ControlledDispatchSchema, raw);
          const expected = await this.#expectation(req);
          const decision = await this.#guard.authorizeControlled(req, expected);
          const resp = await this.#onDispatch(req, decision);
          return jsonResponse(200, encodeProto(DispatchResponseSchema, resp));
        }
        case "reconcile": {
          if (!this.#onReconcile) return jsonError(400, "reconcile_not_supported");
          const req = decodeProto(ReconcileRequestSchema, raw);
          const resp = await this.#onReconcile(req);
          return jsonResponse(200, encodeProto(ReconcileResponseSchema, resp));
        }
        case "cancel": {
          if (!this.#onCancel) return jsonError(400, "cancel_not_supported");
          const req = decodeProto(CancelEffectRequestSchema, raw);
          const resp = await this.#onCancel(req);
          return jsonResponse(200, encodeProto(CancelEffectResponseSchema, resp));
        }
        default:
          return jsonError(404, "not_found");
      }
    } catch (err) {
      if (err instanceof ReplayConflictError) return jsonError(409, "replay_conflict");
      if (err instanceof DispatchDeadlineError) return jsonError(410, "dispatch_deadline_exceeded");
      if (err instanceof InvalidTokenError || err instanceof ApprovalExpiredError) return jsonError(401, "invalid_token");
      if (err instanceof ExecutionDeniedError || err instanceof InvalidBindingError || err instanceof AdapterAuthError) {
        return jsonError(403, "execution_denied");
      }
      if (err instanceof RequestDecodeError) return jsonError(400, "invalid_request");
      return jsonError(500, "internal_error");
    }
  };
}
