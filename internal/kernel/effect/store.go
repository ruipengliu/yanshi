package effect

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type ProposalReceipts = storage.ProposalStore

type Effects interface {
	ReconcileStats(context.Context) (ReconcileStats, error)
	SessionChecker
	Create(context.Context, Effect) (Effect, error)
	Get(context.Context, Key) (Effect, error)
	Approve(context.Context, Key, VerifiedApproval) (Effect, error)
	MarkDispatchStarted(context.Context, Key, Dispatch) (Effect, error)
	// CompleteOutput 将已审核的本地输出与成功回执一次入账。必须与交付事件处于同一事务。
	CompleteOutput(context.Context, Effect, VerifiedApproval, string) (Effect, error)
	ConsumeApproval(context.Context, Key, VerifiedApproval) error
	ConsumeExecution(context.Context, Key, VerifiedExecution) (Effect, error)
	BumpAuthorizationEpoch(context.Context, Key) (Effect, error)
	RequestCancel(context.Context, Key) (Effect, error)
	RecordEvidence(context.Context, Evidence) (Effect, bool, error)
	// limit 是整次认领的上限。有部分成功时，即使有错误也要处理已返回的认领。
	ClaimDueReconciles(ctx context.Context, lease time.Duration, limit int) ([]Effect, error)
	// next 为零才提交 Unknown。非零只安排下次检查，不可绕过会话的未知事件事务。
	FinishReconcile(ctx context.Context, key Key, claim int64, next time.Time) (Effect, error)
	DeleteSession(context.Context, string) error
}

// SessionChecker 直接检查物理账本记录，删除墓碑不能掩盖残留。
type SessionChecker = storage.SessionChecker

// Backend 将转移与证据插入放在同一把行锁或内存锁下。Update 的回调失败时须回滚。
type Backend = storage.EffectBackend

type PutReceipt = storage.PutEffectReceipt

type Ledger struct {
	backend Backend
	clock   clock.Clock
	deleted lifecycle.Deletions
}

func NewLedger(backend Backend, clk clock.Clock, deleted lifecycle.Deletions) *Ledger {
	return &Ledger{backend: backend, clock: clk, deleted: deleted}
}

// Backend 返回底层持久化契约（供 spi/storage.CoreStores 统一暴露）。
func (l *Ledger) Backend() Backend { return l.backend }

type Proposals struct {
	backend ProposalReceipts
	clock   clock.Clock
	deleted lifecycle.Deletions
}

func NewProposals(backend ProposalReceipts, clk clock.Clock, deleted lifecycle.Deletions) *Proposals {
	return &Proposals{backend: backend, clock: clk, deleted: deleted}
}

// Backend 返回底层提案持久化契约（供 spi/storage.CoreStores 统一暴露）。
func (p *Proposals) Backend() ProposalReceipts { return p.backend }

func (p *Proposals) GetProposalReceipt(ctx context.Context, sid, id string) (ProposalReceipt, error) {
	return p.backend.GetProposalReceipt(ctx, sid, id)
}

func (p *Proposals) DeleteSession(ctx context.Context, sid string) error {
	return p.backend.DeleteSession(ctx, sid)
}

func (p *Proposals) HasSession(ctx context.Context, sid string) (bool, error) {
	return p.backend.HasSession(ctx, sid)
}

func validProposalReceipt(r ProposalReceipt) bool {
	return sameSlot(r.SessionID, r.ProposalID) && validDigest(r.ProposalDigest) && r.AcceptedSeq > 0 && json.Valid(r.ResultJSON)
}

func (p *Proposals) PutProposalReceipt(ctx context.Context, r ProposalReceipt) (ProposalReceipt, error) {
	if !validProposalReceipt(r) {
		return ProposalReceipt{}, ErrInvalid
	}
	if err := checkDeleted(ctx, p.deleted, r.SessionID); err != nil {
		return ProposalReceipt{}, err
	}
	r.CreatedAt = storageTime(p.clock.Now())
	stored, err := p.backend.PutProposalReceipt(ctx, r)
	if err := recheck(ctx, p.deleted, r.SessionID, p.DeleteSession, err); err != nil {
		return ProposalReceipt{}, err
	}
	return stored, nil
}

func storageTime(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

func checkDeleted(ctx context.Context, d lifecycle.Deletions, sid string) error {
	if d == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, d, sid)
	if gone {
		return ErrDeleted
	}
	return err
}

func recheck(ctx context.Context, d lifecycle.Deletions, sid string, withdraw func(context.Context, string) error, writeErr error) error {
	gone, err := lifecycle.Recheck(context.WithoutCancel(ctx), d, sid, func(ctx context.Context) error {
		return withdraw(ctx, sid)
	})
	if gone {
		if err == nil {
			return ErrDeleted
		}
		return errors.Join(ErrDeleted, err)
	}
	return errors.Join(writeErr, err)
}

func initializeEffect(e Effect, now time.Time) (Effect, error) {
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

func (l *Ledger) Create(ctx context.Context, row Effect) (Effect, error) {
	e, err := initializeEffect(row, storageTime(l.clock.Now()))
	if err != nil {
		return Effect{}, err
	}
	if err := checkDeleted(ctx, l.deleted, e.SessionID); err != nil {
		return Effect{}, err
	}
	if err := recheck(ctx, l.deleted, e.SessionID, l.DeleteSession, l.backend.Insert(ctx, e)); err != nil {
		return Effect{}, err
	}
	return e, nil
}

func (l *Ledger) Get(ctx context.Context, key Key) (Effect, error) {
	return l.backend.Get(ctx, key)
}

func (l *Ledger) DeleteSession(ctx context.Context, sid string) error {
	return l.backend.DeleteSession(ctx, sid)
}

func (l *Ledger) HasSession(ctx context.Context, sid string) (bool, error) {
	return l.backend.HasSession(ctx, sid)
}

func (l *Ledger) update(ctx context.Context, key Key, f func(*Effect, PutReceipt, time.Time) error) (Effect, error) {
	if err := checkDeleted(ctx, l.deleted, key.SessionID); err != nil {
		return Effect{}, err
	}
	e, err := l.backend.Update(ctx, key, func(e *Effect, put PutReceipt) error {
		now := storageTime(l.clock.Now())
		before := *e
		if err := f(e, put, now); err != nil {
			return err
		}
		if *e != before {
			e.UpdatedAt = now
		}
		return nil
	})
	if err := recheck(ctx, l.deleted, key.SessionID, l.DeleteSession, err); err != nil {
		return Effect{}, err
	}
	return e, nil
}

func (l *Ledger) Approve(ctx context.Context, key Key, proof VerifiedApproval) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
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
	})
}

func (l *Ledger) MarkDispatchStarted(ctx context.Context, key Key, d Dispatch) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
		return startDispatch(e, d, now)
	})
}

func startDispatch(e *Effect, d Dispatch, now time.Time) error {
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

// CheckRetryHandoff 要求投递已记在当前领取轮次上。查询目录或等待策略回调不能延长租约与去重窗口。
func CheckRetryHandoff(e Effect, now time.Time) error {
	if err := checkClaim(e, e.ReconcileClaim, now); err != nil {
		return err
	}
	if e.DispatchStage != DispatchStarted || e.DeliveryNo < 2 || e.LastRetryClaim != e.ReconcileClaim || !canRetryEffect(e, now) {
		return ErrTransition
	}
	return nil
}

func checkClaim(e Effect, claim int64, now time.Time) error {
	if claim <= 0 || e.ReconcileClaim != claim || !now.Before(e.ReconcileLeaseUntil) || e.OutcomeKnowledge.Terminal() {
		return ErrClaimLost
	}
	return nil
}

func (l *Ledger) ConsumeApproval(ctx context.Context, key Key, proof VerifiedApproval) error {
	_, err := l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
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
	})
	return err
}

// ConsumeExecution 在同一把锁内复核许可和账本状态，并消费本次投递。
func (l *Ledger) ConsumeExecution(ctx context.Context, key Key, permit VerifiedExecution) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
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
	})
}

// BumpAuthorizationEpoch 使此前签发的执行许可失效，保留已消费投递的记录。
func (l *Ledger) BumpAuthorizationEpoch(ctx context.Context, key Key) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, _ time.Time) error {
		if e.OutcomeKnowledge.Terminal() {
			return ErrTransition
		}
		e.AuthorizationEpoch++
		return nil
	})
}

func clearEffectPayload(e *Effect) {
	e.ParamsJSON, e.SafetyProjectionProto, e.ApprovalProofToken = "", "", ""
	e.PreparedCommand, e.DisplayManifestJCS = "", ""
}

func (l *Ledger) RequestCancel(ctx context.Context, key Key) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
		if e.CancelDisposition != CancelNone {
			return nil
		}
		if e.DispatchStage != DispatchStarted {
			e.CancelDisposition, e.OutcomeKnowledge = CancelledBeforeDispatch, FailedConfirmed
			clearEffectPayload(e)
			return nil
		}
		e.CancelDisposition = CancelRequested
		if !e.OutcomeKnowledge.Terminal() && now.Before(e.ReconcileUntil) {
			e.NextReconcileAt, e.ReconcileLeaseUntil = now, time.Time{}
		}
		return nil
	})
}

func (l *Ledger) RecordEvidence(ctx context.Context, evidence Evidence) (Effect, bool, error) {
	var inserted bool
	effect, err := l.update(ctx, evidence.Key, func(e *Effect, put PutReceipt, now time.Time) error {
		var err error
		inserted, err = recordEffectEvidence(e, evidence, put, now)
		return err
	})
	return effect, inserted && err == nil, err
}

// 本地输出没有外部调用窗口。持锁比较审核时的整行，派发、回执与清理共用一次更新。
// 不能用于外部适配器，它们必须先持久化派发状态才能发出请求。
func (l *Ledger) CompleteOutput(ctx context.Context, expected Effect, proof VerifiedApproval, receiptID string) (Effect, error) {
	if expected.AdapterID != OutputAdapterID {
		return Effect{}, ErrInvalid
	}
	if fast, ok := l.backend.(interface {
		CompleteOutputFast(context.Context, Effect, Effect, string, time.Time) error
	}); ok {
		if err := checkDeleted(ctx, l.deleted, expected.SessionID); err != nil {
			return Effect{}, err
		}
		now := storageTime(l.clock.Now())
		updated := expected
		if err := startDispatch(&updated, Dispatch{Proof: proof}, now); err == nil {
			inserted, recErr := recordEffectEvidence(&updated, Evidence{
				Key: updated.Key, AdapterID: OutputAdapterID, Recipient: updated.Recipient, ParamsSHA256: updated.ParamsSHA256,
				DispatchEpoch: updated.DispatchEpoch, ReceiverReceiptID: receiptID, Outcome: Succeeded,
			}, func(string, Receipt, time.Time) (bool, error) { return true, nil }, now)
			if recErr == nil && inserted {
				updated.UpdatedAt = now
				err := fast.CompleteOutputFast(ctx, expected, updated, receiptID, now)
				if err := recheck(ctx, l.deleted, expected.SessionID, l.DeleteSession, err); err != nil {
					return Effect{}, err
				}
				return updated, nil
			}
		}
	}
	return l.update(ctx, expected.Key, func(e *Effect, put PutReceipt, now time.Time) error {
		if *e != expected {
			return ErrConflict
		}
		if err := startDispatch(e, Dispatch{Proof: proof}, now); err != nil {
			return err
		}
		inserted, err := recordEffectEvidence(e, Evidence{
			Key: e.Key, AdapterID: OutputAdapterID, Recipient: e.Recipient, ParamsSHA256: e.ParamsSHA256,
			DispatchEpoch: e.DispatchEpoch, ReceiverReceiptID: receiptID, Outcome: Succeeded,
		}, put, now)
		if err != nil {
			return err
		}
		if !inserted {
			return ErrConflict
		}
		return nil
	})
}

func recordEffectEvidence(e *Effect, evidence Evidence, put PutReceipt, now time.Time) (bool, error) {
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
	if err != nil || !inserted {
		return false, err
	}
	if e.OutcomeKnowledge == Unknown && !e.AcceptsLateEvidence {
		return false, ErrTransition
	}
	if cancel == CancellationAcknowledged {
		e.CancelDisposition = cancel
	}
	switch {
	case e.OutcomeKnowledge == ConflictedReview:
	case (e.AdapterID == NodeAdapterID || e.AdapterID == SandboxAdapterID) && e.OutcomeKnowledge == Pending && evidence.Outcome == Unknown:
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

// ReconcileOrder 只用于比较模拟队列的顺序。实际返回动作仍须经过认领和删除复查。
type ReconcileOrder struct {
	key Key
	at  time.Time
}

func (a ReconcileOrder) Compare(b ReconcileOrder) int {
	if c := a.at.Compare(b.at); c != 0 {
		return c
	}
	if c := strings.Compare(a.key.SessionID, b.key.SessionID); c != 0 {
		return c
	}
	return strings.Compare(a.key.EffectID, b.key.EffectID)
}

// ReconcilePeeker 不改变认领次数或租约。只在单线程确定性模拟中由分片路由使用。
type ReconcilePeeker interface {
	PeekDueReconcile(context.Context) (ReconcileOrder, error)
}

func (l *Ledger) PeekDueReconcile(ctx context.Context) (ReconcileOrder, error) {
	k, at, err := l.backend.PeekDue(ctx, storageTime(l.clock.Now()))
	return ReconcileOrder{key: k, at: at}, err
}

func (l *Ledger) ClaimDueReconciles(ctx context.Context, lease time.Duration, limit int) ([]Effect, error) {
	if lease < time.Microsecond || limit <= 0 {
		return nil, ErrInvalid
	}
	now := storageTime(l.clock.Now())
	rows, err := l.backend.Claim(ctx, now, storageTime(now.Add(lease)), limit)
	errs := []error{err}
	kept := rows[:0]
	for _, e := range rows {
		if err := recheck(ctx, l.deleted, e.SessionID, l.DeleteSession, nil); err == nil {
			kept = append(kept, e)
		} else if !errors.Is(err, ErrDeleted) {
			errs = append(errs, err)
		}
	}
	return kept, errors.Join(errs...)
}

func (l *Ledger) FinishReconcile(ctx context.Context, key Key, claim int64, next time.Time) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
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
	})
}

func boundedReconcileAt(next, now, until time.Time) time.Time {
	if !next.After(now) {
		next = now
	}
	return minTime(storageTime(next), until)
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// ReconcileStats 按派发时间统计未结清效果。采样不参与调度。
type ReconcileStats = storage.EffectReconcileStats

func (l *Ledger) ReconcileStats(ctx context.Context) (ReconcileStats, error) {
	return l.backend.ReconcileStats(ctx)
}
