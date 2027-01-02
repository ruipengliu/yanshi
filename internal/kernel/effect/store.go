package effect

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// ProposalReceipts is the proposal-receipt subset satisfied by storage.EffectBackend.
type ProposalReceipts interface {
	HasSession(ctx context.Context, sessionID string) (bool, error)
	GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (ProposalReceipt, error)
	PutProposalReceipt(ctx context.Context, receipt ProposalReceipt) (ProposalReceipt, error)
	DeleteSession(ctx context.Context, sessionID string) error
}

type Effects interface {
	ReconcileStats(context.Context) (ReconcileStats, error)
	HasSession(ctx context.Context, sessionID string) (bool, error)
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

// Backend 将转移与证据插入放在同一把行锁或内存锁下。Update 的回调失败时须回滚。
type Backend = storage.EffectBackend

type PutReceipt = storage.PutEffectReceipt

type Ledger struct {
	backend Backend
	clock   clock.Clock
	deleted lifecycle.TombstoneReader
}

func NewLedger(backend Backend, clk clock.Clock, deleted lifecycle.TombstoneReader) *Ledger {
	return &Ledger{backend: backend, clock: clk, deleted: deleted}
}

// Backend 返回底层持久化契约（供 spi/storage.CoreStores 统一暴露）。
func (l *Ledger) Backend() Backend { return l.backend }

type Proposals struct {
	backend ProposalReceipts
	clock   clock.Clock
	deleted lifecycle.TombstoneReader
}

func NewProposals(backend ProposalReceipts, clk clock.Clock, deleted lifecycle.TombstoneReader) *Proposals {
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

func normalizeErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrProposalDigestConflict) && !errors.Is(err, ErrProposalDigestConflict) {
		return errors.Join(ErrProposalDigestConflict, err)
	}
	if errors.Is(err, storage.ErrConflict) && !errors.Is(err, ErrConflict) {
		return errors.Join(ErrConflict, err)
	}
	return err
}

func (p *Proposals) PutProposalReceipt(ctx context.Context, r ProposalReceipt) (ProposalReceipt, error) {
	if !validProposalReceipt(r) {
		return ProposalReceipt{}, ErrInvalid
	}
	if err := checkDeleted(ctx, p.deleted, r.SessionID); err != nil {
		return ProposalReceipt{}, err
	}
	r.CreatedAt = storageTime(p.clock.Now())
	out, err := p.backend.PutProposalReceipt(ctx, r)
	return out, normalizeErr(err)
}

func storageTime(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

func checkDeleted(ctx context.Context, d lifecycle.TombstoneReader, sid string) error {
	if d == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, d, sid)
	if gone {
		return ErrDeleted
	}
	return err
}

func recheck(ctx context.Context, d lifecycle.TombstoneReader, sid string, withdraw func(context.Context, string) error, writeErr error) error {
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

func (l *Ledger) Create(ctx context.Context, row Effect) (Effect, error) {
	e, err := InitializeEffect(row, l.clock.Now())
	if err != nil {
		return Effect{}, err
	}
	if err := checkDeleted(ctx, l.deleted, e.SessionID); err != nil {
		return Effect{}, err
	}
	if err := l.backend.Insert(ctx, e); err != nil {
		return Effect{}, normalizeErr(err)
	}
	if l.deleted != nil {
		if err := recheck(ctx, l.deleted, e.SessionID, l.backend.DeleteSession, nil); err != nil {
			return Effect{}, err
		}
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
	out, err := l.backend.Update(ctx, key, func(e *Effect, put PutReceipt) error {
		now := storageTime(l.clock.Now())
		before := *e
		if err := f(e, func(id string, r Receipt, at time.Time) (bool, error) {
			ins, err := put(id, r, at)
			return ins, normalizeErr(err)
		}, now); err != nil {
			return err
		}
		if *e != before {
			e.UpdatedAt = now
		}
		return nil
	})
	return out, normalizeErr(err)
}

func (l *Ledger) Approve(ctx context.Context, key Key, proof VerifiedApproval) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
		return ApplyApprove(e, proof, now)
	})
}

func (l *Ledger) MarkDispatchStarted(ctx context.Context, key Key, d Dispatch) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
		return ApplyDispatchStarted(e, d, now)
	})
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
		return ApplyConsumeApproval(e, proof, now)
	})
	return err
}

// ConsumeExecution 在同一把锁内复核许可和账本状态，并消费本次投递。
func (l *Ledger) ConsumeExecution(ctx context.Context, key Key, permit VerifiedExecution) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
		return ApplyConsumeExecution(e, permit, now)
	})
}

// BumpAuthorizationEpoch 使此前签发的执行许可失效，保留已消费投递的记录。
func (l *Ledger) BumpAuthorizationEpoch(ctx context.Context, key Key) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, _ time.Time) error {
		return ApplyBumpAuthorizationEpoch(e)
	})
}

func clearEffectPayload(e *Effect) {
	e.ParamsJSON, e.SafetyProjectionProto, e.ApprovalProofToken = "", "", ""
	e.PreparedCommand, e.DisplayManifestJCS = "", ""
}

func (l *Ledger) RequestCancel(ctx context.Context, key Key) (Effect, error) {
	return l.update(ctx, key, func(e *Effect, _ PutReceipt, now time.Time) error {
		ApplyRequestCancel(e, now)
		return nil
	})
}

func (l *Ledger) RecordEvidence(ctx context.Context, evidence Evidence) (Effect, bool, error) {
	var inserted bool
	effect, err := l.update(ctx, evidence.Key, func(e *Effect, put PutReceipt, now time.Time) error {
		var err error
		inserted, err = ApplyRecordEvidence(e, evidence, put, now)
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
	return l.update(ctx, expected.Key, func(e *Effect, put PutReceipt, now time.Time) error {
		if *e != expected {
			return ErrConflict
		}
		if err := ApplyDispatchStarted(e, Dispatch{Proof: proof}, now); err != nil {
			return err
		}
		inserted, err := ApplyRecordEvidence(e, Evidence{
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
		return ApplyFinishReconcile(e, claim, next, now)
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
