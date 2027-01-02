package effect

import (
	"time"
)

// InitializeEffect 规范化并校验新创建的效果账本行（纯函数，零 I/O）。
func InitializeEffect(e Effect, now time.Time) (Effect, error) {
	now = storageTime(now)
	e.ReconcileUntil = storageTime(e.ReconcileUntil)
	if err := validateNewEffect(e, now); err != nil {
		return Effect{}, err
	}
	e.OutcomeKnowledge, e.CancelDisposition = Pending, CancelNone
	e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, e.ApprovalRevocationEpoch, e.ApprovalConsumed = "", "", "", 0, false
	e.AuthorizationEpoch, e.ConsumedDeliveryNo = 1, 0
	e.ExecutionProofID, e.ExecutionProofExpiresAt = "", time.Time{}
	e.DeliveryNo, e.DispatchEpoch, e.ReconcileClaim, e.LastRetryClaim = 0, 0, 0, 0
	e.DispatchedAt, e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}, time.Time{}
	e.CreatedAt, e.UpdatedAt = now, now
	return e, nil
}

// ApplyApprove 在验证审批凭证后推进尚未派发的效果至 Ready（纯函数，零 I/O）。
func ApplyApprove(e *Effect, proof VerifiedApproval, now time.Time) error {
	stage, err := ApproveDispatchStage(e.DispatchStage)
	if err != nil || e.CancelDisposition != CancelNone {
		return ErrTransition
	}
	if err := proof.matches(*e, approvalStage, now); err != nil {
		return err
	}
	e.DispatchStage, e.ApprovalProofID = stage, proof.life.JTI
	e.ApprovalProofToken, e.ApprovalApprover, e.ApprovalRevocationEpoch = proof.token, proof.target.Approver, proof.target.RevocationEpoch
	return nil
}

// ApplyDispatchStarted 校验并推进首次派发或去重窗口内的合法重投（纯函数，零 I/O）。
func ApplyDispatchStarted(e *Effect, d Dispatch, now time.Time) error {
	if e.CancelDisposition != CancelNone || e.OutcomeKnowledge != Pending || !now.Before(e.ReconcileUntil) {
		return ErrTransition
	}
	if e.ApprovalProofID != "" {
		if err := d.Proof.matches(*e, dispatchStage, now); err != nil {
			return err
		}
	}
	switch e.DispatchStage {
	case Ready:
		if d.Claim != 0 {
			return ErrClaimLost
		}
		e.DispatchStage, e.DispatchedAt = DispatchStarted, now
		e.DispatchEpoch++
		e.NextReconcileAt = boundedReconcileAt(d.ReconcileAt, now, e.ReconcileUntil)
	case DispatchStarted:
		if err := checkClaim(*e, d.Claim, now); err != nil {
			return err
		}
		if !canRetryEffect(*e, now) || e.LastRetryClaim == d.Claim {
			return ErrTransition
		}
		e.LastRetryClaim = d.Claim
	default:
		return ErrTransition
	}
	e.DeliveryNo++
	return nil
}

// ApplyConsumeApproval 校验并消费旧审批凭证（纯函数，零 I/O）。
func ApplyConsumeApproval(e *Effect, proof VerifiedApproval, now time.Time) error {
	if e.DispatchStage != DispatchStarted || e.ApprovalProofID == "" {
		return ErrTransition
	}
	if err := proof.matches(*e, executionStage, now); err != nil {
		return err
	}
	if e.ApprovalConsumed {
		if !canRetryEffect(*e, now) || e.DeliveryNo < 2 {
			return ErrReplay
		}
		return nil
	}
	if e.CancelDisposition != CancelNone || e.OutcomeKnowledge != Pending || !now.Before(e.ReconcileUntil) {
		return ErrTransition
	}
	e.ApprovalConsumed = true
	return nil
}

// ApplyConsumeExecution 校验并消费当次投递的执行许可（纯函数，零 I/O）。
func ApplyConsumeExecution(e *Effect, permit VerifiedExecution, now time.Time) error {
	if e.DispatchStage != DispatchStarted || e.CancelDisposition != CancelNone ||
		e.OutcomeKnowledge != Pending || !now.Before(e.ReconcileUntil) {
		return ErrTransition
	}
	if err := permit.matches(*e, now); err != nil {
		return err
	}
	if e.ConsumedDeliveryNo >= e.DeliveryNo {
		return ErrDeliveryConsumed
	}
	if e.DeliveryNo >= 2 && !canRetryEffect(*e, now) {
		if e.ApprovalProofID != "" && e.ApprovalConsumed {
			return ErrReplay
		}
		return ErrTransition
	}
	if e.ApprovalProofID != "" {
		e.ApprovalConsumed = true
	}
	e.ConsumedDeliveryNo = e.DeliveryNo
	e.ExecutionProofID = permit.ExecutionJTI()
	e.ExecutionProofExpiresAt = storageTime(permit.ExecutionExpiresAt())
	return nil
}

// ApplyBumpAuthorizationEpoch 递增授权代次以使旧许可失效（纯函数，零 I/O）。
func ApplyBumpAuthorizationEpoch(e *Effect) error {
	if e.OutcomeKnowledge.Terminal() {
		return ErrTransition
	}
	e.AuthorizationEpoch++
	return nil
}

// ApplyRequestCancel 请求取消效果；未派发时直接收敛至 CancelledBeforeDispatch/FailedConfirmed（纯函数，零 I/O）。
func ApplyRequestCancel(e *Effect, now time.Time) {
	if e.CancelDisposition != CancelNone {
		return
	}
	if e.DispatchStage != DispatchStarted {
		e.CancelDisposition, e.OutcomeKnowledge = CancelledBeforeDispatch, FailedConfirmed
		clearEffectPayload(e)
		return
	}
	e.CancelDisposition = CancelRequested
	if !e.OutcomeKnowledge.Terminal() && now.Before(e.ReconcileUntil) {
		e.NextReconcileAt, e.ReconcileLeaseUntil = now, time.Time{}
	}
}

// ApplyCompleteOutput 纯计算本地输出效果的单次派发+回执完结结果（零 I/O）。
func ApplyCompleteOutput(expected Effect, proof VerifiedApproval, receiptID string, now time.Time) (Effect, Receipt, error) {
	if expected.AdapterID != OutputAdapterID {
		return Effect{}, Receipt{}, ErrInvalid
	}
	now = storageTime(now)
	updated := expected
	if err := ApplyDispatchStarted(&updated, Dispatch{Proof: proof}, now); err != nil {
		return Effect{}, Receipt{}, err
	}
	ev := Evidence{
		Key: updated.Key, AdapterID: OutputAdapterID, Recipient: updated.Recipient, ParamsSHA256: updated.ParamsSHA256,
		DispatchEpoch: updated.DispatchEpoch, ReceiverReceiptID: receiptID, Outcome: Succeeded,
	}
	var rcpt Receipt
	inserted, err := ApplyRecordEvidence(&updated, ev, func(_ string, r Receipt, _ time.Time) (bool, error) {
		rcpt = r
		return true, nil
	}, now)
	if err != nil {
		return Effect{}, Receipt{}, err
	}
	if !inserted {
		return Effect{}, Receipt{}, ErrConflict
	}
	updated.UpdatedAt = now
	return updated, rcpt, nil
}

// PreviewEvidence 在不修改原始行且不执行存储 I/O 的前提下预览证据归并结果。
// existing 为 nil 表示尚无同 receiver_receipt_id 的历史回执。
func PreviewEvidence(row Effect, existing *Receipt, ev Evidence, now time.Time) (updated Effect, rcpt Receipt, inserted bool, err error) {
	now = storageTime(now)
	updated = row
	inserted, err = ApplyRecordEvidence(&updated, ev, func(_ string, incoming Receipt, _ time.Time) (bool, error) {
		if existing != nil {
			if *existing != incoming {
				return false, ErrConflict
			}
			return false, nil
		}
		rcpt = incoming
		return true, nil
	}, now)
	if err != nil {
		return Effect{}, Receipt{}, false, err
	}
	if updated != row {
		updated.UpdatedAt = now
	}
	return updated, rcpt, inserted, nil
}

// ApplyRecordEvidence 在给定的回执去重回调下将证据归并到效果行（纯函数，零存储 I/O）。
func ApplyRecordEvidence(e *Effect, evidence Evidence, put PutReceipt, now time.Time) (bool, error) {
	if e.DispatchStage != DispatchStarted || (evidence.AfterClose && !e.AcceptsLateEvidence) {
		return false, ErrTransition
	}
	if evidence.ReceiverReceiptID == "" || evidence.DispatchEpoch != e.DispatchEpoch ||
		evidence.AdapterID != e.AdapterID || evidence.Recipient != e.Recipient || evidence.ParamsSHA256 != e.ParamsSHA256 {
		return false, ErrInvalid
	}
	switch evidence.Outcome {
	case Pending, Succeeded, FailedConfirmed, Unknown:
	default:
		return false, ErrInvalid
	}
	cancel := CancelNone
	if evidence.CancellationVerified {
		if evidence.Outcome != FailedConfirmed || evidence.EvidenceRef == "" ||
			(e.CancelDisposition != CancelRequested && e.CancelDisposition != CancellationAcknowledged) {
			return false, ErrInvalid
		}
		cancel = CancellationAcknowledged
	}
	receipt, err := evidence.receipt(cancel)
	if err != nil {
		return false, err
	}
	inserted, err := put(evidence.ReceiverReceiptID, receipt, now)
	if err != nil {
		return false, normalizeErr(err)
	}
	if !inserted {
		return false, nil
	}
	if e.OutcomeKnowledge == Unknown && !e.AcceptsLateEvidence {
		return false, ErrTransition
	}
	if cancel == CancellationAcknowledged {
		e.CancelDisposition = cancel
	}
	switch {
	case e.OutcomeKnowledge == ConflictedReview:
	case e.AdapterID == NodeAdapterID && e.OutcomeKnowledge == Pending && evidence.Outcome == Unknown:
		e.OutcomeKnowledge = Unknown
		e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}
	case e.OutcomeKnowledge.Terminal() && evidence.Outcome.Terminal() && e.OutcomeKnowledge != evidence.Outcome:
		e.OutcomeKnowledge = ConflictedReview
	case !e.OutcomeKnowledge.Terminal() && evidence.Outcome.Terminal():
		e.OutcomeKnowledge = evidence.Outcome
	}
	if e.OutcomeKnowledge.Terminal() {
		e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}
		clearEffectPayload(e)
	}
	return true, nil
}

// ApplyFinishReconcile 结束本轮对账认领：next 为零值时诚实收敛到 Unknown（纯函数，零 I/O）。
func ApplyFinishReconcile(e *Effect, claim int64, next, now time.Time) error {
	if err := checkClaim(*e, claim, now); err != nil {
		return err
	}
	e.ReconcileLeaseUntil = time.Time{}
	// 等待行锁时若跨过截止点，仍将任务排在截止点，供下一次认领立即处理。
	if next.IsZero() {
		e.OutcomeKnowledge, e.NextReconcileAt = Unknown, time.Time{}
		return nil
	}
	e.NextReconcileAt = boundedReconcileAt(next, now, e.ReconcileUntil)
	return nil
}
