package wiring

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// CheckScopeTombstone 同时核验会话与 EndUser 墓碑，命中时返回 effect.ErrDeleted。
func CheckScopeTombstone(ctx context.Context, d lifecycle.Deletions, scope storage.Scope) error {
	if d == nil {
		return nil
	}
	blocked, err := lifecycle.Blocked(ctx, d, scope)
	if blocked {
		return effect.ErrDeleted
	}
	return err
}

type proposalBatchWriter interface {
	InsertWithProposalReceipt(context.Context, effect.ProposalReceipts, []effect.Effect, effect.ProposalReceipt) error
}

type outputFastCompleter interface {
	CompleteOutputFast(context.Context, effect.Effect, effect.Effect, string, time.Time) error
}

// GuardSessionTx 为单会话事务内的 TxStores 施加统一作用域与生命周期约束：
//   - 事务结束后拒绝一切读写（防过期上下文或保留句柄泄漏）；
//   - 拒绝跨会话读写与跨 EndUser 写入；
//   - 拒绝事务内调用 Deletions 写方法、Log.Delete、Log.Wait 与 Effects 全局扫描；
//   - 透传底层只读加速接口（ProjectionLoader、LiveHeadReader、DeletionGuard、InsertWithProposalReceipt），
//     保证单次往返（RTT）热路径零退化；
//   - 可选在首次交互索引写入前回调 onInteractionWrite（用于内存后端惰性快照回滚）。
func GuardSessionTx(scope storage.Scope, closed *atomic.Bool, tx storage.TxStores, onInteractionWrite func()) storage.TxStores {
	g := &sessionTxGuard{
		scope:              scope,
		closed:             closed,
		onInteractionWrite: onInteractionWrite,
	}
	out := storage.TxStores{}
	if tx.DeletionGuard != nil {
		out.DeletionGuard = guardedDeletionGuard{inner: tx.DeletionGuard}
	}
	if tx.Log != nil {
		base := guardedTxLog{g: g, inner: tx.Log}
		pl, hasPL := tx.Log.(eventlog.ProjectionLoader)
		lhr, hasLHR := tx.Log.(eventlog.LiveHeadReader)
		switch {
		case hasPL && hasLHR:
			out.Log = guardedTxFullLog{guardedTxLog: base, pl: pl, lhr: lhr}
		case hasPL:
			out.Log = guardedTxProjectionLog{guardedTxLog: base, pl: pl}
		case hasLHR:
			out.Log = guardedTxLiveHeadLog{guardedTxLog: base, lhr: lhr}
		default:
			out.Log = base
		}
	}
	if tx.Waking != nil {
		out.Waking = guardedTxWaking{g: g, inner: tx.Waking}
	}
	if tx.Effects != nil {
		base := guardedTxEffects{g: g, inner: tx.Effects}
		pw, hasPW := tx.Effects.(proposalBatchWriter)
		fc, hasFC := tx.Effects.(outputFastCompleter)
		switch {
		case hasPW && hasFC:
			out.Effects = guardedTxFullEffects{guardedTxEffects: base, pw: pw, fc: fc}
		case hasPW:
			out.Effects = guardedTxBatchEffects{guardedTxEffects: base, pw: pw}
		case hasFC:
			out.Effects = guardedTxFastOutputEffects{guardedTxEffects: base, fc: fc}
		default:
			out.Effects = base
		}
	}
	if tx.Proposals != nil {
		out.Proposals = guardedTxProposals{g: g, inner: tx.Proposals}
	}
	if tx.Deletions != nil {
		out.Deletions = guardedTxDeletions{g: g, inner: tx.Deletions}
	}
	if tx.Interactions != nil {
		out.Interactions = guardedTxInteractions{g: g, inner: tx.Interactions}
	}
	return out
}

func unwrapDeletions(d lifecycle.Deletions) lifecycle.Deletions {
	if gd, ok := d.(guardedTxDeletions); ok {
		return gd.inner
	}
	return d
}

type guardedDeletionGuard struct {
	inner storage.DeletionGuard
}

func (g guardedDeletionGuard) CoversDeletions(d storage.DeletionStore) bool {
	return g.inner.CoversDeletions(unwrapDeletions(d))
}

type sessionTxGuard struct {
	scope              storage.Scope
	closed             *atomic.Bool
	onInteractionWrite func()
}

func (g *sessionTxGuard) checkOpen() error {
	if g == nil || g.closed == nil || g.closed.Load() {
		return fmt.Errorf("%w: session transaction closed", storage.ErrInvalid)
	}
	return nil
}

func (g *sessionTxGuard) checkSession(sid string) error {
	if err := g.checkOpen(); err != nil {
		return err
	}
	if sid == "" || sid != g.scope.SessionID {
		return fmt.Errorf("%w: transaction belongs to another session", storage.ErrInvalid)
	}
	return nil
}

func (g *sessionTxGuard) checkScope(sc storage.Scope) error {
	if err := g.checkSession(sc.SessionID); err != nil {
		return err
	}
	if err := sc.Validate(); err != nil {
		return err
	}
	if g.scope.EndUser != "" && sc.EndUser != "" && (sc.EndUser != g.scope.EndUser || sc.BusinessLine != g.scope.BusinessLine) {
		return fmt.Errorf("%w: transaction scope mismatch", storage.ErrInvalid)
	}
	return nil
}

type guardedTxLog struct {
	g     *sessionTxGuard
	inner storage.EventLog
}

func (l guardedTxLog) Append(ctx context.Context, scope storage.Scope, expectedSeq uint64, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := l.g.checkScope(scope); err != nil {
		return 0, err
	}
	return l.inner.Append(ctx, scope, expectedSeq, envelopes, events...)
}

func (l guardedTxLog) Read(ctx context.Context, sessionID string, afterSeq uint64, limit int) ([]*v1.Event, error) {
	if err := l.g.checkSession(sessionID); err != nil {
		return nil, err
	}
	return l.inner.Read(ctx, sessionID, afterSeq, limit)
}

func (l guardedTxLog) Wait(context.Context, string, uint64) (uint64, error) {
	return 0, fmt.Errorf("%w: cannot wait on event log inside session transaction", storage.ErrInvalid)
}

func (l guardedTxLog) Delete(context.Context, string) error {
	return fmt.Errorf("%w: cannot delete event log inside session transaction", storage.ErrInvalid)
}

func (l guardedTxLog) UnwrapLog() eventlog.Log { return l.inner }

func (l guardedTxLog) CoversDeletions(d lifecycle.Deletions) bool {
	if dg, ok := l.inner.(eventlog.DeletionGuard); ok {
		return dg.CoversDeletions(unwrapDeletions(d))
	}
	return false
}

type guardedTxProjectionLog struct {
	guardedTxLog
	pl eventlog.ProjectionLoader
}

var _ eventlog.ProjectionLoader = guardedTxProjectionLog{}

func (l guardedTxProjectionLog) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (eventlog.Projection, error) {
	if err := l.g.checkSession(sessionID); err != nil {
		return eventlog.Projection{}, err
	}
	return l.pl.LoadProjection(ctx, sessionID, includeSnapshot, skipIfDeleted)
}

func (l guardedTxProjectionLog) SyncProjection(ctx context.Context, scope lifecycle.Scope, afterSeq uint64) (eventlog.ProjectionDelta, error) {
	if err := l.g.checkScope(scope); err != nil {
		return eventlog.ProjectionDelta{}, err
	}
	return l.pl.SyncProjection(ctx, scope, afterSeq)
}

type guardedTxLiveHeadLog struct {
	guardedTxLog
	lhr eventlog.LiveHeadReader
}

var _ eventlog.LiveHeadReader = guardedTxLiveHeadLog{}

func (l guardedTxLiveHeadLog) CheckLiveHead(ctx context.Context, scope lifecycle.Scope, expected uint64) (bool, error) {
	if err := l.g.checkScope(scope); err != nil {
		return false, err
	}
	return l.lhr.CheckLiveHead(ctx, scope, expected)
}

type guardedTxFullLog struct {
	guardedTxLog
	pl  eventlog.ProjectionLoader
	lhr eventlog.LiveHeadReader
}

var (
	_ eventlog.ProjectionLoader = guardedTxFullLog{}
	_ eventlog.LiveHeadReader   = guardedTxFullLog{}
)

func (l guardedTxFullLog) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (eventlog.Projection, error) {
	if err := l.g.checkSession(sessionID); err != nil {
		return eventlog.Projection{}, err
	}
	return l.pl.LoadProjection(ctx, sessionID, includeSnapshot, skipIfDeleted)
}

func (l guardedTxFullLog) SyncProjection(ctx context.Context, scope lifecycle.Scope, afterSeq uint64) (eventlog.ProjectionDelta, error) {
	if err := l.g.checkScope(scope); err != nil {
		return eventlog.ProjectionDelta{}, err
	}
	return l.pl.SyncProjection(ctx, scope, afterSeq)
}

func (l guardedTxFullLog) CheckLiveHead(ctx context.Context, scope lifecycle.Scope, expected uint64) (bool, error) {
	if err := l.g.checkScope(scope); err != nil {
		return false, err
	}
	return l.lhr.CheckLiveHead(ctx, scope, expected)
}

type guardedTxWaking struct {
	g     *sessionTxGuard
	inner storage.WakingLog
}

func (w guardedTxWaking) AppendAndEnqueue(ctx context.Context, scope storage.Scope, expectedSeq uint64, wake storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := w.g.checkScope(scope); err != nil {
		return 0, err
	}
	return w.inner.AppendAndEnqueue(ctx, scope, expectedSeq, wake, envelopes, events...)
}

func (w guardedTxWaking) CoversDeletions(d lifecycle.Deletions) bool {
	if dg, ok := w.inner.(eventlog.DeletionGuard); ok {
		return dg.CoversDeletions(unwrapDeletions(d))
	}
	return false
}

type guardedTxEffects struct {
	g     *sessionTxGuard
	inner storage.EffectBackend
}

func (e guardedTxEffects) ReconcileStats(context.Context) (storage.EffectReconcileStats, error) {
	return storage.EffectReconcileStats{}, fmt.Errorf("%w: cannot query global reconcile stats inside session transaction", storage.ErrInvalid)
}

func (e guardedTxEffects) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := e.g.checkSession(sessionID); err != nil {
		return false, err
	}
	return e.inner.HasSession(ctx, sessionID)
}

func (e guardedTxEffects) Insert(ctx context.Context, row storage.Effect) error {
	if err := e.g.checkSession(row.Key.SessionID); err != nil {
		return err
	}
	return e.inner.Insert(ctx, row)
}

func (e guardedTxEffects) Get(ctx context.Context, key storage.EffectKey) (storage.Effect, error) {
	if err := e.g.checkSession(key.SessionID); err != nil {
		return storage.Effect{}, err
	}
	return e.inner.Get(ctx, key)
}

func (e guardedTxEffects) Update(ctx context.Context, key storage.EffectKey, fn func(*storage.Effect, storage.PutEffectReceipt) error) (storage.Effect, error) {
	if err := e.g.checkSession(key.SessionID); err != nil {
		return storage.Effect{}, err
	}
	return e.inner.Update(ctx, key, fn)
}

func (e guardedTxEffects) Claim(context.Context, time.Time, time.Time, int) ([]storage.Effect, error) {
	return nil, fmt.Errorf("%w: cannot claim reconciles inside session transaction", storage.ErrInvalid)
}

func (e guardedTxEffects) PeekDue(context.Context, time.Time) (storage.EffectKey, time.Time, error) {
	return storage.EffectKey{}, time.Time{}, fmt.Errorf("%w: cannot peek global reconciles inside session transaction", storage.ErrInvalid)
}

func (e guardedTxEffects) DeleteSession(ctx context.Context, sessionID string) error {
	if err := e.g.checkSession(sessionID); err != nil {
		return err
	}
	return e.inner.DeleteSession(ctx, sessionID)
}

type guardedTxBatchEffects struct {
	guardedTxEffects
	pw proposalBatchWriter
}

func (e guardedTxBatchEffects) InsertWithProposalReceipt(ctx context.Context, other effect.ProposalReceipts, rows []effect.Effect, in effect.ProposalReceipt) error {
	if err := e.g.checkSession(in.SessionID); err != nil {
		return err
	}
	for _, row := range rows {
		if err := e.g.checkSession(row.SessionID); err != nil {
			return err
		}
	}
	if gp, ok := other.(guardedTxProposals); ok {
		other = gp.inner
	}
	return e.pw.InsertWithProposalReceipt(ctx, other, rows, in)
}

type guardedTxFastOutputEffects struct {
	guardedTxEffects
	fc outputFastCompleter
}

func (e guardedTxFastOutputEffects) CompleteOutputFast(ctx context.Context, expected, updated effect.Effect, receiptID string, now time.Time) error {
	if err := e.g.checkSession(expected.SessionID); err != nil {
		return err
	}
	if err := e.g.checkSession(updated.SessionID); err != nil {
		return err
	}
	return e.fc.CompleteOutputFast(ctx, expected, updated, receiptID, now)
}

type guardedTxFullEffects struct {
	guardedTxEffects
	pw proposalBatchWriter
	fc outputFastCompleter
}

func (e guardedTxFullEffects) InsertWithProposalReceipt(ctx context.Context, other effect.ProposalReceipts, rows []effect.Effect, in effect.ProposalReceipt) error {
	if err := e.g.checkSession(in.SessionID); err != nil {
		return err
	}
	for _, row := range rows {
		if err := e.g.checkSession(row.SessionID); err != nil {
			return err
		}
	}
	if gp, ok := other.(guardedTxProposals); ok {
		other = gp.inner
	}
	return e.pw.InsertWithProposalReceipt(ctx, other, rows, in)
}

func (e guardedTxFullEffects) CompleteOutputFast(ctx context.Context, expected, updated effect.Effect, receiptID string, now time.Time) error {
	if err := e.g.checkSession(expected.SessionID); err != nil {
		return err
	}
	if err := e.g.checkSession(updated.SessionID); err != nil {
		return err
	}
	return e.fc.CompleteOutputFast(ctx, expected, updated, receiptID, now)
}

type guardedTxProposals struct {
	g     *sessionTxGuard
	inner storage.ProposalStore
}

func (p guardedTxProposals) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := p.g.checkSession(sessionID); err != nil {
		return false, err
	}
	return p.inner.HasSession(ctx, sessionID)
}

func (p guardedTxProposals) GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (storage.ProposalReceipt, error) {
	if err := p.g.checkSession(sessionID); err != nil {
		return storage.ProposalReceipt{}, err
	}
	return p.inner.GetProposalReceipt(ctx, sessionID, proposalID)
}

func (p guardedTxProposals) PutProposalReceipt(ctx context.Context, receipt storage.ProposalReceipt) (storage.ProposalReceipt, error) {
	if err := p.g.checkSession(receipt.SessionID); err != nil {
		return storage.ProposalReceipt{}, err
	}
	return p.inner.PutProposalReceipt(ctx, receipt)
}

func (p guardedTxProposals) DeleteSession(ctx context.Context, sessionID string) error {
	if err := p.g.checkSession(sessionID); err != nil {
		return err
	}
	return p.inner.DeleteSession(ctx, sessionID)
}

type guardedTxDeletions struct {
	g     *sessionTxGuard
	inner storage.DeletionStore
}

func errTxDeletionWrite() error {
	return fmt.Errorf("%w: cannot mutate deletions inside session transaction", storage.ErrInvalid)
}

func (d guardedTxDeletions) Get(ctx context.Context, sessionID string) (*storage.SessionTombstone, error) {
	if err := d.g.checkSession(sessionID); err != nil {
		return nil, err
	}
	return d.inner.Get(ctx, sessionID)
}

func (d guardedTxDeletions) GetEndUser(ctx context.Context, businessLine, endUser string) (*storage.EndUserTombstone, error) {
	if err := d.g.checkOpen(); err != nil {
		return nil, err
	}
	if d.g.scope.BusinessLine != "" && (businessLine != d.g.scope.BusinessLine || endUser != d.g.scope.EndUser) {
		return nil, fmt.Errorf("%w: transaction belongs to another end user", storage.ErrInvalid)
	}
	return d.inner.GetEndUser(ctx, businessLine, endUser)
}

func (d guardedTxDeletions) MarkEndUser(context.Context, *storage.EndUserTombstone) (*storage.EndUserTombstone, error) {
	return nil, errTxDeletionWrite()
}
func (d guardedTxDeletions) AddEndUserSessions(context.Context, *storage.EndUserTombstone, []string) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) SealEndUser(context.Context, *storage.EndUserTombstone) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) PendingEndUsers(context.Context, int) ([]*storage.EndUserTombstone, error) {
	return nil, errTxDeletionWrite()
}
func (d guardedTxDeletions) CompleteEndUser(context.Context, *storage.EndUserTombstone, time.Time, time.Time) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) PruneEndUsers(context.Context, time.Time, int, func(context.Context, string, string) error) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) ConfirmCreationReplay(context.Context, string) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) WithdrawCreation(context.Context, *storage.SessionTombstone) (bool, error) {
	return false, errTxDeletionWrite()
}
func (d guardedTxDeletions) Mark(context.Context, *storage.SessionTombstone) (bool, error) {
	return false, errTxDeletionWrite()
}
func (d guardedTxDeletions) Complete(context.Context, string, time.Time) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) Pending(context.Context, int) ([]string, error) {
	return nil, errTxDeletionWrite()
}
func (d guardedTxDeletions) CreateRequest(context.Context, *storage.DeletionRequest) error {
	return errTxDeletionWrite()
}
func (d guardedTxDeletions) Request(ctx context.Context, id string) (*storage.DeletionRequest, error) {
	if err := d.g.checkOpen(); err != nil {
		return nil, err
	}
	return d.inner.Request(ctx, id)
}

type guardedTxInteractions struct {
	g     *sessionTxGuard
	inner storage.InteractionIndexStore
}

func (i guardedTxInteractions) Lookup(ctx context.Context, sid, id string, through uint64) (storage.InteractionRecord, error) {
	if err := i.g.checkSession(sid); err != nil {
		return storage.InteractionRecord{}, err
	}
	return i.inner.Lookup(ctx, sid, id, through)
}

func (i guardedTxInteractions) Watermark(ctx context.Context, sid string) (uint64, error) {
	if err := i.g.checkSession(sid); err != nil {
		return 0, err
	}
	return i.inner.Watermark(ctx, sid)
}

func (i guardedTxInteractions) IndexAppend(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := i.g.checkSession(sid); err != nil {
		return err
	}
	if i.g.onInteractionWrite != nil {
		i.g.onInteractionWrite()
	}
	return i.inner.IndexAppend(ctx, sid, after, events)
}

func (i guardedTxInteractions) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := i.g.checkSession(sid); err != nil {
		return err
	}
	if i.g.onInteractionWrite != nil {
		i.g.onInteractionWrite()
	}
	return i.inner.BackfillPage(ctx, sid, after, events)
}

func (i guardedTxInteractions) DeleteSession(ctx context.Context, sid string) error {
	if err := i.g.checkSession(sid); err != nil {
		return err
	}
	if i.g.onInteractionWrite != nil {
		i.g.onInteractionWrite()
	}
	return i.inner.DeleteSession(ctx, sid)
}

func (i guardedTxInteractions) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := i.g.checkSession(sid); err != nil {
		return false, err
	}
	return i.inner.HasSession(ctx, sid)
}
