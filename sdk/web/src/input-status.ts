import { fromJson, type DescMessage, type JsonObject } from "@bufbuild/protobuf";
import { ErrorResponseSchema, InputStatusResponseSchema, type InputStatusResponse } from "./gen/yanshi/v1/control_pb.js";
import { readBody } from "./http.js";
import { canonicalizeJSON } from "./jcs.js";
import { RequestError, type ClientConfig } from "./types.js";

// ProtoJSON 会补齐默认值。先核对控制面要求的原始字段，避免将缺失的证据解释为零。
function checkEvidence(doc: JsonObject, schema: DescMessage): void {
  if (Object.keys(doc).some((name) => !schema.fields.some((field) => field.name === name))) throw new Error("unexpected evidence");
  for (const field of schema.fields) {
    const value = doc[field.name];
    if (field.name === "since_acceptance" && value === undefined) continue;
    if (value == null) throw new Error("missing evidence");
    if (field.fieldKind === "message") checkEvidence(value as JsonObject, field.message);
  }
}

function rejection(status: number, raw: string): RequestError {
  const tag = /^[a-z][a-z0-9_-]{0,63}$/;
  const message = `kernel HTTP status ${status}`;
  try {
    const { code, reason } = fromJson(ErrorResponseSchema, JSON.parse(canonicalizeJSON(raw)));
    if (tag.test(code)) return new RequestError(code, message, undefined, tag.test(reason) ? reason : "", status);
  } catch {
    // 无法验证的分类只保留 HTTP 状态。
  }
  return new RequestError("", message, undefined, "", status);
}

export async function queryInputStatus(
  cfg: ClientConfig,
  sessionId: string,
  inputId: string,
  token: string,
  signal?: AbortSignal,
): Promise<InputStatusResponse> {
  if (!sessionId.trim() || sessionId === "." || sessionId === ".." || !inputId) throw new Error("sessionId and inputId are required");
  let response: Response;
  let raw: string;
  try {
    const url = new URL(cfg.url);
    if (!["wss:", "ws:"].includes(url.protocol) || url.username || url.password || !url.pathname.endsWith("/v1/connect")) throw new Error();
    url.protocol = url.protocol === "wss:" ? "https:" : "http:";
    url.pathname = url.pathname.replace(/connect$/, `sessions/${encodeURIComponent(sessionId)}/inputs`);
    url.hash = "";
    url.search = new URLSearchParams({ input_id: inputId }).toString();
    const headers: Record<string, string> = { Accept: "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    if (cfg.businessLine) headers["X-Business-Line"] = cfg.businessLine;
    if (cfg.endUser) headers["X-End-User"] = cfg.endUser;
    const fetchFn = cfg.fetch ?? globalThis.fetch;
    response = await fetchFn(url.href, { method: "GET", headers, redirect: "error", credentials: "omit", cache: "no-store", signal });
    raw = await readBody(response, response.status === 200 ? 65536 : 4096);
  } catch {
    signal?.throwIfAborted();
    throw new Error("kernel transport failed");
  }
  if (!response.ok) throw rejection(response.status, raw);
  try {
    const doc: JsonObject = JSON.parse(canonicalizeJSON(raw));
    if (response.status !== 200 || typeof doc.found !== "boolean" || doc.as_of_seq == null) throw new Error();
    const result = fromJson(InputStatusResponseSchema, doc);
    if (result.found) {
      checkEvidence(doc, InputStatusResponseSchema);
      if (
        result.inputId !== inputId ||
        !result.execId ||
        !result.eventId ||
        result.acceptedSeq === 0n ||
        result.acceptedSeq > result.asOfSeq
      )
        throw new Error();
    } else if (Object.keys(doc).length !== 2) throw new Error();
    return result;
  } catch {
    throw new Error("invalid input status response");
  }
}
