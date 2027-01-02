import { fromJson } from "@bufbuild/protobuf";
import { ErrorResponseSchema } from "./gen/yanshi/v1/control_pb.js";
import { canonicalizeJSON } from "./jcs.js";
import { RequestError } from "./types.js";

export const DEFAULT_MAX_BODY_BYTES = 8 * 1024 * 1024;
export const MAX_ERROR_BODY_BYTES = 4096;

const CLASSIFICATION_RE = /^[a-z][a-z0-9_-]{0,63}$/;
const RETRY_AFTER_SECONDS_RE = /^\d+$/;

export async function readBoundedBytes(body: ReadableStream<Uint8Array> | null, limit: number): Promise<Uint8Array> {
  const reader = body?.getReader();
  if (!reader) return new Uint8Array(0);
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.byteLength;
      if (total > limit) throw new Error("HTTP response too large");
      chunks.push(value);
    }
  } catch (error) {
    void reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return merged;
}

export async function readBoundedText(body: ReadableStream<Uint8Array> | null, limit: number): Promise<string> {
  const bytes = await readBoundedBytes(body, limit);
  return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
}

export async function readBody(response: Response, limit: number): Promise<string> {
  if (!response.body) throw new Error("empty HTTP response");
  return readBoundedText(response.body, limit);
}

/** Validates an HTTP(S) base URL (forbidding userinfo) and appends an API path and optional query parameters. */
export function buildEndpointUrl(baseUrl: string, path: string, query?: URLSearchParams): string {
  const url = new URL(baseUrl);
  if ((url.protocol !== "http:" && url.protocol !== "https:") || url.username || url.password || !url.hostname) {
    throw new Error("invalid gateway baseUrl");
  }
  const prefix = url.pathname.replace(/\/+$/, "");
  url.pathname = prefix + path;
  url.hash = "";
  url.search = query && query.size > 0 ? query.toString() : "";
  return url.href;
}

/** Validates a non-empty path segment and returns its URL-encoded form. */
export function encodePathSegment(name: string, value: string): string {
  if (!value.trim() || value === "." || value === "..") {
    throw new Error(`${name} is required`);
  }
  return encodeURIComponent(value);
}

/** Parses Retry-After header (integer seconds or HTTP-date) into a Date if valid. */
export function parseRetryAfter(header: string | null | undefined, nowMs = Date.now()): Date | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (!trimmed) return undefined;
  if (RETRY_AFTER_SECONDS_RE.test(trimmed)) {
    const seconds = Number(trimmed);
    if (Number.isSafeInteger(seconds) && seconds >= 0) {
      return new Date(nowMs + seconds * 1000);
    }
    return undefined;
  }
  const parsed = Date.parse(trimmed);
  if (!Number.isNaN(parsed)) return new Date(parsed);
  return undefined;
}

/** Builds a Zero-PII RequestError from a non-2xx gateway HTTP response. */
export function parseHttpRejection(status: number, raw: string, retryAfterHeader?: string | null): RequestError {
  const message = `kernel HTTP status ${status}`;
  const retryAt = parseRetryAfter(retryAfterHeader);
  try {
    const { code, reason } = fromJson(ErrorResponseSchema, JSON.parse(canonicalizeJSON(raw)));
    if (CLASSIFICATION_RE.test(code)) {
      return new RequestError(code, message, retryAt, CLASSIFICATION_RE.test(reason) ? reason : "", status);
    }
  } catch {
    // Keep only HTTP status and Retry-After for unverified error bodies; never leak raw text.
  }
  return new RequestError("", message, retryAt, "", status);
}
