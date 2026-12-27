package effect

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type ProposalReceipts interface {
	SessionChecker
	GetProposalReceipt(context.Context, string, string) (ProposalReceipt, error)
	PutProposalReceipt(context.Context, ProposalReceipt) (ProposalReceipt, error)
	DeleteSession(context.Context, string) error
}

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
type SessionChecker interface {
	HasSession(context.Context, string) (bool, error)
}

// Backend 将转移与证据插入放在同一把行锁或内存锁下。Update 的回调失败时须回滚。
type Backend interface {
	ReconcileStats(context.Context) (ReconcileStats, error)
	SessionChecker
	Insert(context.Context, Effect) error
	Get(context.Context, Key) (Effect, error)
	Update(context.Context, Key, func(*Effect, PutReceipt) error) (Effect, error)
	Claim(context.Context, time.Time, time.Time, int) ([]Effect, error)
	// PeekDue 只读最早到期的排序键，供确定性模拟使用。无候选时返回 ErrNotFound。
	PeekDue(context.Context, time.Time) (Key, time.Time, error)
	DeleteSession(context.Context, string) error
}

type PutReceipt func(string, Receipt, time.Time) (inserted bool, err error)

type Ledger struct {
	backend Backend
	clock   clock.Clock
	deleted lifecycle.Deletions
}

func NewLedger(backend Backend, clk clock.Clock, deleted lifecycle.Deletions) *Ledger {
	return &Ledger{backend: backend, clock: clk, deleted: deleted}
}

type Proposals struct {
	backend ProposalReceipts
	clock   clock.Clock
	deleted lifecycle.Deletions
}

func NewProposals(backend ProposalReceipts, clk clock.Clock, deleted lifecycle.Deletions) *Proposals {
	return &Proposals{backend: backend, clock: clk, deleted: deleted}
}

func (p *Proposals) GetProposalReceipt(ctx context.Context, sid, id string) (ProposalReceipt, error) {
	return p.backend.GetProposalReceipt(ctx, sid, id)
}

func (p *Proposals) DeleteSession(ctx context.Context, sid string) error {
	return p.backend.DeleteSession(ctx, sid)
}

func (p *Proposals) HasSession(ctx context.Context, sid string) (bool, error) {
	return p.backend.HasSession(ctx, sid)
}

func (p *Proposals) Backend() ProposalReceipts { return p.backend }

func (p *Proposals) PutProposalReceipt(ctx context.Context, r ProposalReceipt) (ProposalReceipt, error) {
	if !sameSlot(r.SessionID, r.ProposalID) || !validDigest(r.ProposalDigest) || r.AcceptedSeq <= 0 || !json.Valid(r.ResultJSON) {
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

func (l *Ledger) Create(ctx context.Context, e Effect) (Effect, error) {
	now := storageTime(l.clock.Now())
	e.ReconcileUntil = storageTime(e.ReconcileUntil)
	if err := e.validateNew(now); err != nil {
		return Effect{}, err
	}
	if err := checkDeleted(ctx, l.deleted, e.SessionID); err != nil {
		return Effect{}, err
	}
	e.OutcomeKnowledge, e.CancelDisposition = Pending, CancelNone
	e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, e.ApprovalRevocationEpoch, e.ApprovalConsumed = "", "", "", 0, false
	e.AuthorizationEpoch, e.ConsumedDeliveryNo = 1, 0
	e.ExecutionProofID, e.ExecutionProofExpiresAt = "", time.Time{}
	e.DeliveryNo, e.DispatchEpoch, e.ReconcileClaim, e.LastRetryClaim = 0, 0, 0, 0
	e.DispatchedAt, e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}, time.Time{}
	e.CreatedAt, e.UpdatedAt = now, now
	if err := recheck(ctx, l.deleted, e.SessionID, l.DeleteSession, l.backend.Insert(ctx, e)); err != nil {
		return Effect{}, err
	}
	return e, nil
}

// CreateMany 在单事务内批量创建多条效果；后端实现 InsertMany 时合并为一次 Batch 往返。
func (l *Ledger) CreateMany(ctx context.Context, rows []Effect) ([]Effect, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	if len(rows) == 1 {
		created, err := l.Create(ctx, rows[0])
		if err != nil {
			return nil, err
		}
		return []Effect{created}, nil
	}
	now := storageTime(l.clock.Now())
	out := make([]Effect, len(rows))
	checked := make(map[string]bool, 1)
	for i, e := range rows {
		e.ReconcileUntil = storageTime(e.ReconcileUntil)
		if err := e.validateNew(now); err != nil {
			return nil, err
		}
		if !checked[e.SessionID] {
			checked[e.SessionID] = true
			if err := checkDeleted(ctx, l.deleted, e.SessionID); err != nil {
				return nil, err
			}
		}
		e.OutcomeKnowledge, e.CancelDisposition = Pending, CancelNone
		e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, e.ApprovalRevocationEpoch, e.ApprovalConsumed = "", "", "", 0, false
		e.AuthorizationEpoch, e.ConsumedDeliveryNo = 1, 0
		e.ExecutionProofID, e.ExecutionProofExpiresAt = "", time.Time{}
		e.DeliveryNo, e.DispatchEpoch, e.ReconcileClaim, e.LastRetryClaim = 0, 0, 0, 0
		e.DispatchedAt, e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}, time.Time{}
		e.CreatedAt, e.UpdatedAt = now, now
		out[i] = e
	}
	var err error
	if batcher, ok := l.backend.(interface {
		InsertMany(context.Context, []Effect) error
	}); ok {
		err = batcher.InsertMany(ctx, out)
	} else {
		for _, e := range out {
			if err = l.backend.Insert(ctx, e); err != nil {
				break
			}
		}
	}
	for sid := range checked {
		if rerr := recheck(ctx, l.deleted, sid, l.DeleteSession, err); rerr != nil {
			return nil, rerr
		}
		err = nil
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CreateWithProposalReceipt 在同事务同批往返内写入提案回执并批量创建效果；若后端不支持合并则顺序执行。
func (l *Ledger) CreateWithProposalReceipt(ctx context.Context, proposals ProposalReceipts, rows []Effect, r ProposalReceipt) ([]Effect, ProposalReceipt, error) {
	if !sameSlot(r.SessionID, r.ProposalID) || !validDigest(r.ProposalDigest) || r.AcceptedSeq <= 0 || !json.Valid(r.ResultJSON) {
		return nil, ProposalReceipt{}, ErrInvalid
	}
	if len(rows) == 0 {
		stored, err := proposals.PutProposalReceipt(ctx, r)
		return nil, stored, err
	}
	now := storageTime(l.clock.Now())
	r.CreatedAt = now
	out := make([]Effect, len(rows))
	checked := make(map[string]bool, 1)
	checked[r.SessionID] = true
	if err := checkDeleted(ctx, l.deleted, r.SessionID); err != nil {
		return nil, ProposalReceipt{}, err
	}
	for i, e := range rows {
		e.ReconcileUntil = storageTime(e.ReconcileUntil)
		if err := e.validateNew(now); err != nil {
			return nil, ProposalReceipt{}, err
		}
		if !checked[e.SessionID] {
			checked[e.SessionID] = true
			if err := checkDeleted(ctx, l.deleted, e.SessionID); err != nil {
				return nil, ProposalReceipt{}, err
			}
		}
		e.OutcomeKnowledge, e.CancelDisposition = Pending, CancelNone
		e.ApprovalProofID, e.ApprovalProofToken, e.ApprovalApprover, e.ApprovalRevocationEpoch, e.ApprovalConsumed = "", "", "", 0, false
		e.AuthorizationEpoch, e.ConsumedDeliveryNo = 1, 0
		e.ExecutionProofID, e.ExecutionProofExpiresAt = "", time.Time{}
		e.DeliveryNo, e.DispatchEpoch, e.ReconcileClaim, e.LastRetryClaim = 0, 0, 0, 0
		e.DispatchedAt, e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}, time.Time{}
		e.CreatedAt, e.UpdatedAt = now, now
		out[i] = e
	}
	if pStd, ok := proposals.(*Proposals); ok {
		if batcher, ok := l.backend.(interface {
			InsertWithProposalReceipt(context.Context, ProposalReceipts, []Effect, ProposalReceipt) (ProposalReceipt, bool, error)
		}); ok {
			stored, handled, err := batcher.InsertWithProposalReceipt(ctx, pStd.Backend(), out, r)
			if handled {
				for sid := range checked {
					if rerr := recheck(ctx, l.deleted, sid, func(ctx context.Context, sid string) error {
						return errors.Join(pStd.DeleteSession(ctx, sid), l.DeleteSession(ctx, sid))
					}, err); rerr != nil {
						return nil, ProposalReceipt{}, rerr
					}
					err = nil
				}
				return out, stored, nil
			}
		}
	}
	stored, err := proposals.PutProposalReceipt(ctx, r)
	if err != nil {
		return nil, ProposalReceipt{}, err
	}
	created, err := l.CreateMany(ctx, rows)
	if err != nil {
		return nil, ProposalReceipt{}, err
	}
	return created, stored, nil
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
		return e.startDispatch(d, now)
	})
}

func (e *Effect) startDispatch(d Dispatch, now time.Time) error {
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
		if err := e.checkClaim(d.Claim, now); err != nil {
			return err
		}
		if !e.canRetry(now) || e.LastRetryClaim == d.Claim {
			return ErrTransition
		}
		e.LastRetryClaim = d.Claim
	default:
		return ErrTransition
	}
	e.DeliveryNo++
	return nil
}

func (e Effect) checkClaim(claim int64, now time.Time) error {
	if claim <= 0 || e.ReconcileClaim != claim || !now.Before(e.ReconcileLeaseUntil) || e.OutcomeKnowledge.terminal() {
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
			if !e.canRetry(now) || e.DeliveryNo < 2 {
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
		if e.DeliveryNo >= 2 && !e.canRetry(now) {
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
		if e.OutcomeKnowledge.terminal() {
			return ErrTransition
		}
		e.AuthorizationEpoch++
		return nil
	})
}

func (e *Effect) clearPayload() {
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
			e.clearPayload()
			return nil
		}
		e.CancelDisposition = CancelRequested
		if !e.OutcomeKnowledge.terminal() && now.Before(e.ReconcileUntil) {
			e.NextReconcileAt, e.ReconcileLeaseUntil = now, time.Time{}
		}
		return nil
	})
}

func (l *Ledger) RecordEvidence(ctx context.Context, evidence Evidence) (Effect, bool, error) {
	var inserted bool
	effect, err := l.update(ctx, evidence.Key, func(e *Effect, put PutReceipt, now time.Time) error {
		var err error
		inserted, err = e.recordEvidence(evidence, put, now)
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
		if err := updated.startDispatch(Dispatch{Proof: proof}, now); err == nil {
			inserted, recErr := updated.recordEvidence(Evidence{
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
		if err := e.startDispatch(Dispatch{Proof: proof}, now); err != nil {
			return err
		}
		inserted, err := e.recordEvidence(Evidence{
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

func (e *Effect) recordEvidence(evidence Evidence, put PutReceipt, now time.Time) (bool, error) {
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
	inserted, err := put(evidence.ReceiverReceiptID, Receipt{evidence.DispatchEpoch, evidence.Outcome, cancel, evidence.EvidenceRef}, now)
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
	case e.OutcomeKnowledge.terminal() && evidence.Outcome.terminal() && e.OutcomeKnowledge != evidence.Outcome:
		e.OutcomeKnowledge = ConflictedReview
	case !e.OutcomeKnowledge.terminal() && evidence.Outcome.terminal():
		e.OutcomeKnowledge = evidence.Outcome
	}
	if e.OutcomeKnowledge.terminal() {
		e.NextReconcileAt, e.ReconcileLeaseUntil = time.Time{}, time.Time{}
		e.clearPayload()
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
		if err := e.checkClaim(claim, now); err != nil {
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
type ReconcileStats struct {
	Pending, Unknown int64
	Oldest           time.Time
}

func (l *Ledger) ReconcileStats(ctx context.Context) (ReconcileStats, error) {
	return l.backend.ReconcileStats(ctx)
}
