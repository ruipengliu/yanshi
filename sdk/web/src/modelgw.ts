// Managed /v2/model HTTP client for TypeScript/Node.js Deciders.

export const MAX_SNAPSHOT_ARTIFACT_BYTES = 16 * 1024 * 1024;
export const MAX_SPEECH_AUDIO_BYTES = 25 * 1024 * 1024;

export interface ModelGatewayErrorBody {
  code: string;
  message: string;
}

export class ModelGatewayError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code = "", message = "") {
    super(code ? `model gateway error (status=${status}, code=${code}): ${message}` : `model gateway HTTP status ${status}`);
    this.name = "ModelGatewayError";
    this.status = status;
    this.code = code;
  }
}

export interface ModelCallOptions {
  traceparent?: string;
  streamGeneration?: number;
  signal?: AbortSignal;
}

export interface ChatToolFunction {
  name?: string;
  arguments?: string;
}

export interface ChatToolCall {
  index?: number;
  id?: string;
  type?: string;
  function: ChatToolFunction;
}

export interface ChatMessage {
  role: string;
  content?: unknown;
  tool_calls?: ChatToolCall[];
  tool_call_id?: string;
}

export interface ChatToolDefinition {
  name: string;
  description?: string;
  parameters?: Record<string, unknown>;
}

export interface ChatTool {
  type: "function";
  function: ChatToolDefinition;
}

export interface ChatCompletionRequest {
  model: string;
  messages: ChatMessage[];
  tools?: ChatTool[];
  stream?: boolean;
  stream_options?: { include_usage: boolean };
  max_tokens?: number;
  max_completion_tokens?: number;
  temperature?: number;
  top_p?: number;
  stop?: string[];
  tool_choice?: unknown;
  response_format?: Record<string, unknown>;
  seed?: number;
}

export interface ChatCompletionUsage {
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
}

export interface ChatCompletionMessage {
  role?: string;
  content?: string | null;
  reasoning_content?: string;
  tool_calls?: ChatToolCall[];
}

export interface ChatCompletionChoice {
  index: number;
  message?: ChatCompletionMessage;
  delta?: ChatCompletionMessage;
  finish_reason: string | null;
}

export interface ChatCompletionResponse {
  id: string;
  object: string;
  created: number;
  model: string;
  choices: ChatCompletionChoice[];
  usage?: ChatCompletionUsage;
}

export interface ChatCompletionChunk {
  id: string;
  object: string;
  created: number;
  model: string;
  choices: ChatCompletionChoice[];
  usage?: ChatCompletionUsage;
  error?: ModelGatewayErrorBody;
}

async function decodeGatewayError(resp: Response, fallbackCode = ""): Promise<ModelGatewayError> {
  try {
    const body = (await resp.json()) as {
      error?: ModelGatewayErrorBody | string;
      code?: string;
    };
    if (body && typeof body.error === "object" && body.error !== null) {
      return new ModelGatewayError(resp.status, body.error.code || fallbackCode, body.error.message || "");
    }
    if (body && typeof body.error === "string") {
      return new ModelGatewayError(resp.status, body.code || fallbackCode, body.error);
    }
  } catch {
    // Ignore non-JSON error bodies to avoid surfacing raw upstream content.
  }
  return new ModelGatewayError(resp.status, fallbackCode);
}

function validateGatewayURL(raw: string): string {
  const parsed = new URL(raw);
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("gatewayUrl must use http:// or https://");
  }
  if (parsed.username || parsed.password) {
    throw new Error("gatewayUrl must not contain userinfo");
  }
  return raw.replace(/\/+$/, "");
}

function requireStepToken(token: string): string {
  if (!token || !token.trim()) {
    throw new Error("stepToken is required");
  }
  return token;
}

function callHeaders(stepToken: string, extra: Record<string, string>, opts?: ModelCallOptions): Headers {
  const headers = new Headers(extra);
  headers.set("Authorization", `Bearer ${requireStepToken(stepToken)}`);
  if (opts?.traceparent) {
    headers.set("traceparent", opts.traceparent);
  }
  if (opts?.streamGeneration && opts.streamGeneration > 0) {
    headers.set("X-Yanshi-Stream-Generation", String(opts.streamGeneration));
  }
  return headers;
}

export class ModelGatewayClient {
  readonly #baseUrl: string;
  readonly #fetch: typeof globalThis.fetch;

  constructor(gatewayUrl: string, options: { fetch?: typeof globalThis.fetch } = {}) {
    this.#baseUrl = validateGatewayURL(gatewayUrl);
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  async chatCompletions(stepToken: string, req: ChatCompletionRequest, opts?: ModelCallOptions): Promise<ChatCompletionResponse> {
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/chat/completions`, {
      method: "POST",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(
        stepToken,
        {
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        opts,
      ),
      body: JSON.stringify({ ...req, stream: false }),
    });
    if (!resp.ok) {
      throw await decodeGatewayError(resp);
    }
    return (await resp.json()) as ChatCompletionResponse;
  }

  async *streamChatCompletions(
    stepToken: string,
    req: ChatCompletionRequest,
    opts?: ModelCallOptions,
  ): AsyncGenerator<ChatCompletionChunk, void, undefined> {
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/chat/completions`, {
      method: "POST",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(
        stepToken,
        {
          "Content-Type": "application/json",
          Accept: "text/event-stream",
        },
        opts,
      ),
      body: JSON.stringify({ ...req, stream: true }),
    });
    if (!resp.ok) {
      throw await decodeGatewayError(resp);
    }
    if (!resp.body) {
      throw new ModelGatewayError(resp.status, "missing_body", "stream response body missing");
    }

    const reader = resp.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";
    let sawDone = false;
    try {
      while (!sawDone) {
        const { done, value } = await reader.read();
        if (done) {
          buffer += decoder.decode();
          break;
        }
        buffer += decoder.decode(value, { stream: true });
        for (;;) {
          const nl = buffer.indexOf("\n");
          if (nl < 0) break;
          const line = buffer.slice(0, nl).replace(/\r$/, "");
          buffer = buffer.slice(nl + 1);
          if (!line || line.startsWith(":") || !line.startsWith("data:")) {
            continue;
          }
          const data = line.slice(5).replace(/^ +/, "");
          if (data === "[DONE]") {
            sawDone = true;
            break;
          }
          const chunk = JSON.parse(data) as ChatCompletionChunk;
          if (chunk.error) {
            throw new ModelGatewayError(resp.status, chunk.error.code || "stream_error", chunk.error.message || "");
          }
          yield chunk;
        }
      }
      if (!sawDone) {
        const tail = buffer.replace(/\r$/, "");
        if (tail.startsWith("data:")) {
          const data = tail.slice(5).replace(/^ +/, "");
          if (data === "[DONE]") {
            sawDone = true;
          }
        }
      }
      if (!sawDone) {
        throw new ModelGatewayError(resp.status, "unexpected_eof", "model stream ended before [DONE]");
      }
    } finally {
      reader.releaseLock();
    }
  }

  async putSnapshot(stepToken: string, data: Uint8Array, opts?: ModelCallOptions): Promise<string> {
    if (data.byteLength === 0 || data.byteLength > MAX_SNAPSHOT_ARTIFACT_BYTES) {
      throw new Error("snapshot size out of bounds");
    }
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/snapshots`, {
      method: "POST",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(
        stepToken,
        {
          "Content-Type": "application/octet-stream",
          Accept: "application/json",
        },
        opts,
      ),
      body: new Blob([data as Uint8Array<ArrayBuffer>]),
    });
    if (!resp.ok) {
      throw await decodeGatewayError(resp, "snapshot_upload_failed");
    }
    const body = (await resp.json()) as { uri?: unknown };
    if (typeof body.uri !== "string" || !body.uri.startsWith("artifact://") || body.uri === "artifact://") {
      throw new ModelGatewayError(502, "invalid_snapshot_uri", "gateway returned invalid snapshot artifact URI");
    }
    return body.uri;
  }

  async getSnapshot(stepToken: string, artifactRef: string, opts?: ModelCallOptions): Promise<Uint8Array> {
    if (!artifactRef.startsWith("artifact://")) {
      throw new Error("invalid snapshot artifact reference");
    }
    const id = artifactRef.slice("artifact://".length);
    if (!id || /[/?#\\]/.test(id)) {
      throw new Error("invalid snapshot artifact reference");
    }
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/snapshots/${encodeURIComponent(id)}`, {
      method: "GET",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(stepToken, { Accept: "application/octet-stream" }, opts),
    });
    if (!resp.ok) {
      throw await decodeGatewayError(resp, "snapshot_download_failed");
    }
    const buf = new Uint8Array(await resp.arrayBuffer());
    if (buf.byteLength > MAX_SNAPSHOT_ARTIFACT_BYTES) {
      throw new ModelGatewayError(413, "snapshot_too_large", "snapshot artifact exceeded maximum size");
    }
    return buf;
  }

  async transcribe(stepToken: string, audio: Uint8Array, opts?: ModelCallOptions): Promise<string> {
    if (audio.byteLength === 0 || audio.byteLength > MAX_SPEECH_AUDIO_BYTES) {
      throw new Error("audio size out of bounds");
    }
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/speech/transcribe`, {
      method: "POST",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(
        stepToken,
        {
          "Content-Type": "application/octet-stream",
          Accept: "application/json",
        },
        opts,
      ),
      body: new Blob([audio as Uint8Array<ArrayBuffer>]),
    });
    if (!resp.ok) {
      throw await decodeGatewayError(resp, "transcribe_failed");
    }
    const body = (await resp.json()) as { text?: unknown };
    if (typeof body.text !== "string") {
      throw new ModelGatewayError(502, "invalid_transcribe_response", "gateway returned invalid transcription payload");
    }
    return body.text;
  }

  async synthesize(stepToken: string, text: string, opts?: ModelCallOptions): Promise<Uint8Array> {
    if (!text || !text.trim()) {
      throw new Error("text is required");
    }
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/speech/synthesize`, {
      method: "POST",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(
        stepToken,
        {
          "Content-Type": "application/json",
          Accept: "audio/wav",
        },
        opts,
      ),
      body: JSON.stringify({ text }),
    });
    if (!resp.ok) {
      throw await decodeGatewayError(resp, "synthesize_failed");
    }
    const buf = new Uint8Array(await resp.arrayBuffer());
    if (buf.byteLength > MAX_SPEECH_AUDIO_BYTES) {
      throw new ModelGatewayError(413, "audio_too_large", "synthesized audio exceeded maximum size");
    }
    return buf;
  }

  async cancelStream(stepToken: string, streamKey: string, generation: number, opts?: ModelCallOptions): Promise<void> {
    if (!streamKey || /[/?#\\]/.test(streamKey) || generation <= 0) {
      throw new Error("valid streamKey and positive generation are required");
    }
    const resp = await this.#fetch(`${this.#baseUrl}/v2/model/streams/${encodeURIComponent(streamKey)}/cancel`, {
      method: "POST",
      redirect: "error",
      signal: opts?.signal,
      headers: callHeaders(stepToken, {}, { ...opts, streamGeneration: generation }),
    });
    if (resp.status !== 204) {
      throw await decodeGatewayError(resp, "cancel_stream_failed");
    }
  }
}
