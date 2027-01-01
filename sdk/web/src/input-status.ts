import { fromJson, type JsonObject } from "@bufbuild/protobuf";
import { ErrorResponseSchema, InputStatusResponseSchema, type InputStatusResponse } from "./gen/yanshi/v1/control_pb.js";
import { readBody } from "./http.js";
import { canonicalizeJSON } from "./jcs.js";
import { RequestError, type ClientConfig } from "./types.js";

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

// 直接依赖 proto3 optional 存在性核对证据字段，避免误把缺失值当作零。
function isValidInputStatus(result: InputStatusResponse, inputId: string): boolean {
  if (result.found === undefined || result.asOfSeq === undefined) return false;
  if (!result.found) {
    return (
      result.inputId === undefined &&
      result.execId === undefined &&
      result.eventId === undefined &&
      result.acceptedSeq === undefined &&
      result.acceptanceKind === undefined &&
      result.execStatus === undefined &&
      result.execEpoch === undefined &&
      result.calls === undefined &&
      result.sinceAcceptance === undefined
    );
  }
  if (
    result.inputId !== inputId ||
    !result.execId ||
    !result.eventId ||
    result.acceptedSeq === undefined ||
    result.acceptedSeq === 0n ||
    result.acceptedSeq > result.asOfSeq ||
    result.acceptanceKind === undefined ||
    result.execStatus === undefined ||
    result.execEpoch === undefined ||
    !isValidCalls(result.calls)
  ) {
    return false;
  }
  if (result.sinceAcceptance !== undefined) {
    if (result.sinceAcceptance.attemptsWithoutPriorSuspend === undefined || !isValidCalls(result.sinceAcceptance.calls)) {
      return false;
    }
  }
  return true;
}

function isValidCalls(calls: InputStatusResponse["calls"]): boolean {
  return (
    calls !== undefined &&
    calls.writesWithoutResult !== undefined &&
    calls.writesWithError !== undefined &&
    calls.resumesWithPendingWrites !== undefined
  );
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
    if (response.status !== 200) throw new Error();
    const result = fromJson(InputStatusResponseSchema, doc);
    if (!isValidInputStatus(result, inputId)) throw new Error();
    return result;
  } catch {
    throw new Error("invalid input status response");
  }
}
