// Online execution checker and ProofGuard for Yanshi v1 controlled adapters.

import { fromJson, isMessage, toJson, type JsonValue } from "@bufbuild/protobuf";
import { ControlledDispatchSchema, IdempotencyMode, type ControlledDispatch } from "./gen/yanshi/v1/adapter_pb.js";
import {
  DEFAULT_MAX_CHECK_WINDOW_MS,
  DispatchDeadlineError,
  ExecutionDeniedError,
  InvalidBindingError,
  InvalidTokenError,
  ReplayConflictError,
  normalizeExecutionCheckResponse,
  normalizeIdempotencyMode,
  parseRfc3339Parts,
  parseUint64Safe,
  type ControlledDecision,
  type ControlledExpectation,
  type ExecutionCheckRequest,
  type ExecutionCheckResponse,
  type ExecutionChecker,
  type ReceiptDeduper,
} from "./adapter_common.js";
import { computeDataLabelsSha256, computeDigestBinding } from "./adapter_digest.js";
import type { JwksVerifier } from "./adapter_jwks.js";

/** HTTP client calling Yanshi's POST /v1/internal/effects/check-execution endpoint. */
export class HttpExecutionChecker implements ExecutionChecker {
  readonly #url: string;
  readonly #token: string;
  readonly #fetchFn: typeof globalThis.fetch;

  constructor(url: string, token: string, fetchFn: typeof globalThis.fetch = globalThis.fetch.bind(globalThis)) {
    this.#url = url;
    this.#token = token;
    this.#fetchFn = fetchFn;
  }

  async checkExecution(req: ExecutionCheckRequest): Promise<ExecutionCheckResponse> {
    const resp = await this.#fetchFn(this.#url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${this.#token}`,
      },
      body: JSON.stringify(req),
      redirect: "error",
    });
    if (!resp.ok) throw new ExecutionDeniedError(`execution check rejected with HTTP ${resp.status}`);
    return normalizeExecutionCheckResponse(await resp.json());
  }
}

export class ProofGuard {
  readonly #verifier: JwksVerifier;
  readonly #checker: ExecutionChecker;
  readonly #nowMs: () => number;
  readonly #maxCheckWindowMs: number;
  readonly #deduper?: ReceiptDeduper;

  constructor(
    verifier: JwksVerifier,
    checker: ExecutionChecker,
    nowMs: () => number = () => Date.now(),
    maxCheckWindowMs = DEFAULT_MAX_CHECK_WINDOW_MS,
    deduper?: ReceiptDeduper,
  ) {
    this.#verifier = verifier;
    this.#checker = checker;
    this.#nowMs = nowMs;
    this.#maxCheckWindowMs = maxCheckWindowMs > 0 ? maxCheckWindowMs : DEFAULT_MAX_CHECK_WINDOW_MS;
    this.#deduper = deduper;
  }

  async authorizeControlled(
    rawDispatch: ControlledDispatch | Record<string, unknown>,
    expected: ControlledExpectation,
  ): Promise<ControlledDecision> {
    let dispatch: Record<string, unknown>;
    if (isMessage(rawDispatch, ControlledDispatchSchema)) {
      dispatch = toJson(ControlledDispatchSchema, rawDispatch) as Record<string, unknown>;
    } else {
      try {
        fromJson(ControlledDispatchSchema, rawDispatch as JsonValue, { ignoreUnknownFields: false });
      } catch (err) {
        throw new InvalidTokenError(`invalid controlled dispatch: ${err instanceof Error ? err.message : String(err)}`);
      }
      dispatch = rawDispatch;
    }
    if (dispatch.protocolVersion !== 1) {
      throw new InvalidTokenError("expected controlled dispatch protocolVersion 1");
    }
    const req = dispatch.request as Record<string, unknown>;
    const cmd = dispatch.command as Record<string, unknown>;
    const auth = dispatch.authorization as Record<string, unknown>;
    if (!req || !cmd || !auth) throw new InvalidTokenError("malformed controlled dispatch");
    const idemMode = normalizeIdempotencyMode(expected.spec.idempotencyMode);
    if (
      expected.adapterId !== cmd.adapterId ||
      expected.receiverId !== cmd.receiverId ||
      expected.spec.capabilityId !== req.capabilityId ||
      expected.spec.capabilityVersion !== req.capabilityVersion ||
      expected.spec.canonicalizerVersion !== cmd.canonicalizerVersion ||
      (expected.policyVersion && expected.policyVersion !== cmd.policyVersion) ||
      (expected.expectedOperation && expected.expectedOperation !== cmd.operation) ||
      (expected.expectedRecipient && expected.expectedRecipient !== cmd.recipient) ||
      (expected.allowedBusinessLines?.length && !expected.allowedBusinessLines.includes(String(cmd.businessLine)))
    ) {
      throw new InvalidBindingError("dispatch identity mismatch");
    }
    const digests = await computeDigestBinding(cmd, !!expected.spec.requiresPrepare, {
      sessionId: String(cmd.sessionId ?? ""),
      effectId: String(req.effectId ?? ""),
      capabilityId: String(req.capabilityId ?? ""),
      recipient: String(cmd.recipient ?? ""),
    });
    if (digests.paramsSha256 !== req.paramsSha256 || digests.projectionSha256 !== cmd.projectionSha256) {
      throw new InvalidBindingError("digest binding mismatch");
    }
    const dlParts = parseRfc3339Parts(String(req.deadline ?? ""));
    const deadlineMs = dlParts.seconds * 1000 + Math.floor(dlParts.nanos / 1_000_000);
    if (!Number.isFinite(deadlineMs) || this.#nowMs() >= dlParts.seconds * 1000 + dlParts.nanos / 1_000_000) {
      throw new DispatchDeadlineError("dispatch deadline passed");
    }
    const hasApproved = Object.prototype.hasOwnProperty.call(auth, "approved") && auth.approved !== undefined && auth.approved !== null;
    const hasExempt = Object.prototype.hasOwnProperty.call(auth, "exempt") && auth.exempt !== undefined && auth.exempt !== null;
    if (hasApproved === hasExempt) {
      throw new InvalidTokenError("authorization must specify exactly one of approved or exempt");
    }
    const approved = hasApproved ? (auth.approved as { approvalProof: string; approver: string }) : undefined;
    if (expected.requireApproval && !approved) throw new InvalidTokenError("approval proof required");
    const revEpoch = parseUint64Safe(auth.revocationEpoch, "revocationEpoch");
    const dispatchEpoch = parseUint64Safe(req.dispatchEpoch, "dispatchEpoch");
    const deliveryNo = parseUint64Safe(req.deliveryNo, "deliveryNo");
    const sessionSeq = parseUint64Safe(cmd.sessionSeq, "sessionSeq");
    let approvalJti = "";
    let approvalExpMs = Infinity;
    if (approved) {
      const life = await this.#verifier.verifyApprovalProof(approved.approvalProof, expected.domain, {
        audience: expected.audience,
        effectId: String(req.effectId),
        capabilityVersion: String(req.capabilityVersion),
        resource: String(cmd.resource),
        paramsSha256: digests.paramsSha256,
        projectionSha256: digests.projectionSha256,
        approver: approved.approver,
        revocationEpoch: revEpoch,
      });
      approvalJti = life.jti;
      approvalExpMs = life.expiresAtMs;
    }
    const labelsSha = await computeDataLabelsSha256(cmd.dataLabels as string[] | undefined);
    const execProof = String(auth.executionProof ?? "");
    const execLife = await this.#verifier.verifyExecutionProof(execProof, expected.domain, {
      protocolVersion: 1,
      audience: expected.audience,
      businessLine: String(cmd.businessLine),
      endUser: String(cmd.endUser),
      sessionId: String(cmd.sessionId),
      execId: String(cmd.execId),
      effectId: String(req.effectId),
      adapterId: String(cmd.adapterId),
      receiverId: String(cmd.receiverId),
      recipient: String(cmd.recipient),
      resource: String(cmd.resource),
      operation: String(cmd.operation),
      capabilityId: String(req.capabilityId),
      capabilityVersion: String(req.capabilityVersion),
      canonicalizerVersion: String(cmd.canonicalizerVersion),
      paramsSha256: digests.paramsSha256,
      projectionSha256: digests.projectionSha256,
      policyVersion: String(cmd.policyVersion),
      dataLabelsSha256: labelsSha,
      dispatchEpoch,
      deliveryNo,
      sessionSeq,
      revocationEpoch: revEpoch,
      deadlineSeconds: dlParts.seconds,
      deadlineNanos: dlParts.nanos,
      approvalRequired: !!approved,
      approvalJti,
    });
    if (execLife.expiresAtMs > dlParts.seconds * 1000 || (approved && execLife.expiresAtMs > approvalExpMs)) {
      throw new InvalidTokenError("execution proof exceeds deadline or approval lifetime");
    }
    const requestId = expected.requestId || `chk:${String(req.effectId)}:${deliveryNo}`;
    const check = normalizeExecutionCheckResponse(
      await this.#checker.checkExecution({
        requestId,
        sessionId: String(cmd.sessionId),
        effectId: String(req.effectId),
        dispatchEpoch,
        deliveryNo,
        executionProof: execProof,
      }),
    );
    const checkedAtMs = this.#nowMs();
    if (check.requestId !== requestId || !check.authorized || check.rejectionCode || check.revocationEpoch !== revEpoch) {
      throw new ExecutionDeniedError("authority rejected execution check");
    }
    const validUntilMs = Math.min(execLife.expiresAtMs, Date.parse(check.validUntil), checkedAtMs + this.#maxCheckWindowMs);
    if (!Number.isFinite(validUntilMs) || checkedAtMs >= validUntilMs) {
      throw new DispatchDeadlineError("execution check window elapsed");
    }
    let replay = false;
    if (this.#deduper) {
      const claimed = await this.#deduper.claimExecution(String(req.effectId), execLife.jti);
      if (!claimed) throw new ReplayConflictError();
      if (approved && approvalJti && this.#deduper.claimApprovalMode) {
        replay = await this.#deduper.claimApprovalMode(String(req.effectId), approvalJti, idemMode);
      } else if (!approved && idemMode === IdempotencyMode.KEYED_RETRY && this.#deduper.claimEffectMode) {
        replay = await this.#deduper.claimEffectMode(
          String(req.effectId),
          `effect:${String(cmd.sessionId)}:${String(req.effectId)}`,
          idemMode,
        );
      }
      if (this.#nowMs() >= validUntilMs) throw new DispatchDeadlineError("execution check window elapsed");
    }
    return { executionJti: execLife.jti, approvalJti, revocationEpoch: revEpoch, validUntilMs, replay };
  }
}
