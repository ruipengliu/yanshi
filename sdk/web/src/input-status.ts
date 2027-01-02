import { fromJson, type JsonObject } from "@bufbuild/protobuf";
import { InputStatusResponseSchema, type InputStatusResponse } from "./gen/yanshi/v1/control_pb.js";
import { buildEndpointUrl, encodePathSegment, MAX_ERROR_BODY_BYTES, parseHttpRejection, readBody, readBoundedText } from "./http.js";
import { canonicalizeJSON } from "./jcs.js";
import type { ClientConfig } from "./types.js";

// Rely directly on proto3 optional presence to verify evidence fields without confusing missing values with zero.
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
      result.effects === undefined &&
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
    !isValidEffects(result.effects)
  ) {
    return false;
  }
  if (result.sinceAcceptance !== undefined) {
    if (result.sinceAcceptance.attemptsWithoutPriorSuspend === undefined || !isValidEffects(result.sinceAcceptance.effects)) {
      return false;
    }
  }
  return true;
}

function isValidEffects(effects: InputStatusResponse["effects"]): boolean {
  return (
    effects !== undefined &&
    effects.dispatchedPending !== undefined &&
    effects.succeeded !== undefined &&
    effects.failedConfirmed !== undefined &&
    effects.outcomeUnknown !== undefined &&
    effects.conflictedReview !== undefined &&
    effects.resumesWithPendingEffects !== undefined
  );
}

export async function queryInputStatus(
  cfg: ClientConfig,
  sessionId: string,
  inputId: string,
  token: string,
  signal?: AbortSignal,
): Promise<InputStatusResponse> {
  if (!sessionId.trim() || sessionId === "." || sessionId === ".." || !inputId) {
    throw new Error("sessionId and inputId are required");
  }
  let response: Response;
  let raw: string;
  try {
    const endpoint = buildEndpointUrl(
      cfg.baseUrl,
      `/v1/sessions/${encodePathSegment("sessionId", sessionId)}/inputs`,
      new URLSearchParams({ input_id: inputId }),
    );
    const headers: Record<string, string> = { Accept: "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    if (cfg.businessLine) headers["X-Business-Line"] = cfg.businessLine;
    if (cfg.endUser) headers["X-End-User"] = cfg.endUser;
    const fetchFn = cfg.fetch ?? globalThis.fetch;
    response = await fetchFn(endpoint, { method: "GET", headers, redirect: "error", credentials: "omit", cache: "no-store", signal });
    raw = response.status === 200 ? await readBody(response, 65536) : await readBoundedText(response.body, MAX_ERROR_BODY_BYTES);
  } catch {
    signal?.throwIfAborted();
    throw new Error("kernel transport failed");
  }
  if (!response.ok) throw parseHttpRejection(response.status, raw, response.headers.get("Retry-After"));
  try {
    if (response.status !== 200) throw new Error();
    const doc: JsonObject = JSON.parse(canonicalizeJSON(raw));
    const result = fromJson(InputStatusResponseSchema, doc);
    if (!isValidInputStatus(result, inputId)) throw new Error();
    return result;
  } catch {
    throw new Error("invalid input status response");
  }
}
