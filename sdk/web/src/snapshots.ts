// Step-token /v1/snapshots HTTP client for TypeScript/Node.js Deciders.

import { UploadSnapshotResponseSchema } from "./gen/yanshi/v1/control_pb.js";
import { readBoundedBytes, readBoundedText } from "./http.js";
import { strictFromJsonString } from "./wire-json.js";

export const MAX_SNAPSHOT_ARTIFACT_BYTES = 16 * 1024 * 1024;
const MAX_SNAPSHOT_RESPONSE_BYTES = 64 * 1024;
const MAX_SNAPSHOT_ERROR_BYTES = 16 * 1024;

export interface SnapshotErrorBody {
  code?: string;
  message?: string;
}

export class SnapshotError extends Error {
  constructor(
    readonly status: number,
    readonly code: string = "",
    readonly reason: string = "",
  ) {
    super(
      code
        ? reason
          ? `snapshot gateway error (status=${status}, code=${code}, reason=${reason})`
          : `snapshot gateway error (status=${status}, code=${code})`
        : `snapshot gateway HTTP status ${status}`,
    );
    this.name = "SnapshotError";
  }
}

export interface SnapshotCallOptions {
  traceparent?: string;
  signal?: AbortSignal;
}

async function decodeGatewayError(resp: Response, fallbackCode = ""): Promise<SnapshotError> {
  try {
    const raw = await readBoundedText(resp.body, MAX_SNAPSHOT_ERROR_BYTES);
    const body = JSON.parse(raw) as { error?: SnapshotErrorBody | string; code?: string; reason?: string };
    if (body && typeof body.code === "string" && body.code) {
      return new SnapshotError(resp.status, body.code, typeof body.reason === "string" ? body.reason : "");
    }
    if (body && typeof body.error === "object" && body.error) {
      return new SnapshotError(resp.status, body.error.code || fallbackCode, "");
    }
  } catch {
    // Ignore non-JSON or oversized error bodies to avoid leaking unverified content.
  }
  return new SnapshotError(resp.status, fallbackCode);
}

export class SnapshotClient {
  readonly #baseUrl: string;
  readonly #fetch: typeof fetch;

  constructor(gatewayUrl: string, fetchImpl: typeof fetch = globalThis.fetch) {
    this.#baseUrl = gatewayUrl.replace(/\/+$/, "");
    this.#fetch = fetchImpl;
  }

  async putSnapshot(stepToken: string, data: Uint8Array, opts: SnapshotCallOptions = {}): Promise<string> {
    if (!stepToken.trim()) throw new Error("stepToken is required");
    if (!data.byteLength || data.byteLength > MAX_SNAPSHOT_ARTIFACT_BYTES) {
      throw new Error("snapshot size out of bounds");
    }
    const headers: Record<string, string> = {
      "Content-Type": "application/octet-stream",
      Accept: "application/json",
      Authorization: `Bearer ${stepToken}`,
    };
    if (opts.traceparent) headers.traceparent = opts.traceparent;
    const resp = await this.#fetch(`${this.#baseUrl}/v1/snapshots`, {
      method: "POST",
      headers,
      body: data as BodyInit,
      redirect: "error",
      signal: opts.signal,
    });
    if (resp.status !== 200 && resp.status !== 201) {
      throw await decodeGatewayError(resp, "snapshot_upload_failed");
    }
    let body: { uri: string };
    try {
      const rawText = await readBoundedText(resp.body, MAX_SNAPSHOT_RESPONSE_BYTES);
      body = strictFromJsonString(UploadSnapshotResponseSchema, rawText);
    } catch {
      throw new SnapshotError(502, "invalid_snapshot_response", "gateway returned invalid snapshot response");
    }
    if (!body.uri || !body.uri.startsWith("artifact://") || body.uri === "artifact://") {
      throw new SnapshotError(502, "invalid_snapshot_uri", "gateway returned invalid snapshot artifact URI");
    }
    return body.uri;
  }

  async getSnapshot(stepToken: string, artifactRef: string, opts: SnapshotCallOptions = {}): Promise<Uint8Array> {
    if (!stepToken.trim()) throw new Error("stepToken is required");
    if (!artifactRef.startsWith("artifact://")) {
      throw new Error("invalid snapshot artifact reference");
    }
    const id = artifactRef.slice("artifact://".length);
    if (!id || /[/?#\\]/.test(id)) {
      throw new Error("invalid snapshot artifact reference");
    }
    const headers: Record<string, string> = {
      Accept: "application/octet-stream",
      Authorization: `Bearer ${stepToken}`,
    };
    if (opts.traceparent) headers.traceparent = opts.traceparent;
    const resp = await this.#fetch(`${this.#baseUrl}/v1/snapshots/${encodeURIComponent(id)}`, {
      method: "GET",
      headers,
      redirect: "error",
      signal: opts.signal,
    });
    if (resp.status !== 200) {
      throw await decodeGatewayError(resp, "snapshot_download_failed");
    }
    let buf: Uint8Array;
    try {
      buf = await readBoundedBytes(resp.body, MAX_SNAPSHOT_ARTIFACT_BYTES);
    } catch {
      throw new SnapshotError(413, "snapshot_too_large", "snapshot artifact exceeded maximum size");
    }
    return buf;
  }
}
