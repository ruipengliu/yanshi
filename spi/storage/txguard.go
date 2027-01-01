package storage

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// GuardTx wraps TxStores with unified single-session transaction confinement:
//   - rejects all reads/writes once closed is set (prevents leaked tx handles);
//   - rejects cross-session and cross-end-user operations;
//   - blocks Log.Delete and global Effects operations inside transactions;
//   - enforces compile-time read-only tombstones via TombstoneReader;
//   - preserves optional single-RTT fast paths (ProjectionLoader, LiveHeadReader,
//     ProposalBatchWriter, OutputFastCompleter, TombstoneBlocker) transparently;
//   - optionally invokes onInteractionWrite before the first interaction mutation.
func GuardTx(scope Scope, closed *atomic.Bool, tx TxStores, onInteractionWrite func()) TxStores {
	g := &txGuard{
		scope:              scope,
		closed:             closed,
		onInteractionWrite: onInteractionWrite,
	}
	out := TxStores{}
	if tx.DeletionGuard != nil {
		out.DeletionGuard = guardedDeletionGuard{inner: tx.DeletionGuard}
	}
	if tx.Log != nil {
		out.Log = wrapTxLog(g, tx.Log)
	}
	if tx.Waking != nil {
		out.Waking = guardedTxWaking{g: g, inner: tx.Waking}
	}
	if tx.Effects != nil {
		out.Effects = wrapTxEffects(g, tx.Effects)
	}
	if tx.Proposals != nil {
		out.Proposals = guardedTxProposals{g: g, inner: tx.Proposals}
	}
	if tx.Deletions != nil {
		out.Deletions = wrapTxDeletions(g, tx.Deletions)
	}
	if tx.Interactions != nil {
		out.Interactions = guardedTxInteractions{g: g, inner: tx.Interactions}
	}
	return out
}

func unwrapTombstones(d TombstoneReader) TombstoneReader {
	for d != nil {
		u, ok := d.(TombstoneUnwrapper)
		if !ok {
			return d
		}
		next := u.UnwrapTombstones()
		if next == nil || next == d {
			return d
		}
		d = next
	}
	return nil
}

type guardedDeletionGuard struct {
	inner DeletionGuard
}

func (g guardedDeletionGuard) CoversDeletions(d TombstoneReader) bool {
	return g.inner.CoversDeletions(unwrapTombstones(d))
}

type txGuard struct {
	scope              Scope
	closed             *atomic.Bool
	onInteractionWrite func()
}

func (g *txGuard) checkOpen() error {
	if g == nil || g.closed == nil || g.closed.Load() {
		return fmt.Errorf("%w: session transaction closed", ErrInvalid)
	}
	return nil
}

func (g *txGuard) checkSession(sid string) error {
	if err := g.checkOpen(); err != nil {
		return err
	}
	if sid == "" || sid != g.scope.SessionID {
		return fmt.Errorf("%w: transaction belongs to another session", ErrInvalid)
	}
	return nil
}

func (g *txGuard) checkScope(sc Scope) error {
	if err := g.checkSession(sc.SessionID); err != nil {
		return err
	}
	if err := sc.Validate(); err != nil {
		return err
	}
	if g.scope.EndUser != "" && sc.EndUser != "" && (sc.EndUser != g.scope.EndUser || sc.BusinessLine != g.scope.BusinessLine) {
		return fmt.Errorf("%w: transaction scope mismatch", ErrInvalid)
	}
	return nil
}

// --- EventLog & optional fast-path mixins ---

func wrapTxLog(g *txGuard, inner EventLog) EventLog {
	base := guardedTxLog{g: g, inner: inner}
	pl, hasPL := inner.(ProjectionLoader)
	lhr, hasLHR := inner.(LiveHeadReader)
	switch {
	case hasPL && hasLHR:
		return struct {
			guardedTxLog
			guardedProjectionLoader
			guardedLiveHeadReader
		}{base, guardedProjectionLoader{g: g, pl: pl}, guardedLiveHeadReader{g: g, lhr: lhr}}
	case hasPL:
		return struct {
			guardedTxLog
			guardedProjectionLoader
		}{base, guardedProjectionLoader{g: g, pl: pl}}
	case hasLHR:
		return struct {
			guardedTxLog
			guardedLiveHeadReader
		}{base, guardedLiveHeadReader{g: g, lhr: lhr}}
	default:
		return base
	}
}

type guardedTxLog struct {
	g     *txGuard
	inner EventLog
}

func (l guardedTxLog) Append(ctx context.Context, scope Scope, expectedSeq uint64, envelopes []OutboxEnvelope, events ...*v1.Event) (uint64, error) {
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

func (l guardedTxLog) Wait(ctx context.Context, sessionID string, afterSeq uint64) (uint64, error) {
	if err := l.g.checkSession(sessionID); err != nil {
		return 0, err
	}
	return l.inner.Wait(ctx, sessionID, afterSeq)
}

func (l guardedTxLog) Delete(context.Context, string) error {
	return fmt.Errorf("%w: cannot delete event log inside session transaction", ErrInvalid)
}

func (l guardedTxLog) UnwrapLog() EventLog { return l.inner }

func (l guardedTxLog) CoversDeletions(d TombstoneReader) bool {
	if dg, ok := l.inner.(DeletionGuard); ok {
		return dg.CoversDeletions(unwrapTombstones(d))
	}
	return false
}

type guardedProjectionLoader struct {
	g  *txGuard
	pl ProjectionLoader
}

func (l guardedProjectionLoader) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (LogProjection, error) {
	if err := l.g.checkSession(sessionID); err != nil {
		return LogProjection{}, err
	}
	return l.pl.LoadProjection(ctx, sessionID, includeSnapshot, skipIfDeleted)
}

func (l guardedProjectionLoader) SyncProjection(ctx context.Context, scope Scope, afterSeq uint64) (LogProjectionDelta, error) {
	if err := l.g.checkScope(scope); err != nil {
		return LogProjectionDelta{}, err
	}
	return l.pl.SyncProjection(ctx, scope, afterSeq)
}

type guardedLiveHeadReader struct {
	g   *txGuard
	lhr LiveHeadReader
}

func (l guardedLiveHeadReader) CheckLiveHead(ctx context.Context, scope Scope, expected uint64) (bool, error) {
	if err := l.g.checkScope(scope); err != nil {
		return false, err
	}
	return l.lhr.CheckLiveHead(ctx, scope, expected)
}

// --- WakingLog ---

type guardedTxWaking struct {
	g     *txGuard
	inner WakingLog
}

func (w guardedTxWaking) AppendAndEnqueue(ctx context.Context, scope Scope, expectedSeq uint64, wake Wake, envelopes []OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := w.g.checkScope(scope); err != nil {
		return 0, err
	}
	return w.inner.AppendAndEnqueue(ctx, scope, expectedSeq, wake, envelopes, events...)
}

func (w guardedTxWaking) CoversDeletions(d TombstoneReader) bool {
	if dg, ok := w.inner.(DeletionGuard); ok {
		return dg.CoversDeletions(unwrapTombstones(d))
	}
	return false
}

// --- EffectBackend & optional fast-path mixins ---

func wrapTxEffects(g *txGuard, inner EffectBackend) EffectBackend {
	base := guardedTxEffects{g: g, inner: inner}
	pw, hasPW := inner.(ProposalBatchWriter)
	fc, hasFC := inner.(OutputFastCompleter)
	switch {
	case hasPW && hasFC:
		return struct {
			guardedTxEffects
			guardedProposalBatchWriter
			guardedOutputFastCompleter
		}{base, guardedProposalBatchWriter{g: g, pw: pw}, guardedOutputFastCompleter{g: g, fc: fc}}
	case hasPW:
		return struct {
			guardedTxEffects
			guardedProposalBatchWriter
		}{base, guardedProposalBatchWriter{g: g, pw: pw}}
	case hasFC:
		return struct {
			guardedTxEffects
			guardedOutputFastCompleter
		}{base, guardedOutputFastCompleter{g: g, fc: fc}}
	default:
		return base
	}
}

type guardedTxEffects struct {
	g     *txGuard
	inner EffectBackend
}

func (e guardedTxEffects) ReconcileStats(context.Context) (EffectReconcileStats, error) {
	return EffectReconcileStats{}, fmt.Errorf("%w: cannot query global reconcile stats inside session transaction", ErrInvalid)
}

func (e guardedTxEffects) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := e.g.checkSession(sessionID); err != nil {
		return false, err
	}
	return e.inner.HasSession(ctx, sessionID)
}

func (e guardedTxEffects) Insert(ctx context.Context, row Effect) error {
	if err := e.g.checkSession(row.SessionID); err != nil {
		return err
	}
	return e.inner.Insert(ctx, row)
}

func (e guardedTxEffects) Get(ctx context.Context, key EffectKey) (Effect, error) {
	if err := e.g.checkSession(key.SessionID); err != nil {
		return Effect{}, err
	}
	return e.inner.Get(ctx, key)
}

func (e guardedTxEffects) Update(ctx context.Context, key EffectKey, fn func(*Effect, PutEffectReceipt) error) (Effect, error) {
	if err := e.g.checkSession(key.SessionID); err != nil {
		return Effect{}, err
	}
	return e.inner.Update(ctx, key, fn)
}

func (e guardedTxEffects) Claim(context.Context, time.Time, time.Time, int) ([]Effect, error) {
	return nil, fmt.Errorf("%w: cannot claim reconciles inside session transaction", ErrInvalid)
}

func (e guardedTxEffects) PeekDue(context.Context, time.Time) (EffectKey, time.Time, error) {
	return EffectKey{}, time.Time{}, fmt.Errorf("%w: cannot peek global reconciles inside session transaction", ErrInvalid)
}

func (e guardedTxEffects) DeleteSession(ctx context.Context, sessionID string) error {
	if err := e.g.checkSession(sessionID); err != nil {
		return err
	}
	return e.inner.DeleteSession(ctx, sessionID)
}

type guardedProposalBatchWriter struct {
	g  *txGuard
	pw ProposalBatchWriter
}

func (e guardedProposalBatchWriter) InsertWithProposalReceipt(ctx context.Context, other ProposalStore, rows []Effect, in ProposalReceipt) error {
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

type guardedOutputFastCompleter struct {
	g  *txGuard
	fc OutputFastCompleter
}

func (e guardedOutputFastCompleter) CompleteOutputFast(ctx context.Context, expected, updated Effect, receiptID string, now time.Time) error {
	if err := e.g.checkSession(expected.SessionID); err != nil {
		return err
	}
	if err := e.g.checkSession(updated.SessionID); err != nil {
		return err
	}
	return e.fc.CompleteOutputFast(ctx, expected, updated, receiptID, now)
}

// --- ProposalStore ---

type guardedTxProposals struct {
	g     *txGuard
	inner ProposalStore
}

func (p guardedTxProposals) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := p.g.checkSession(sessionID); err != nil {
		return false, err
	}
	return p.inner.HasSession(ctx, sessionID)
}

func (p guardedTxProposals) GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (ProposalReceipt, error) {
	if err := p.g.checkSession(sessionID); err != nil {
		return ProposalReceipt{}, err
	}
	return p.inner.GetProposalReceipt(ctx, sessionID, proposalID)
}

func (p guardedTxProposals) PutProposalReceipt(ctx context.Context, receipt ProposalReceipt) (ProposalReceipt, error) {
	if err := p.g.checkSession(receipt.SessionID); err != nil {
		return ProposalReceipt{}, err
	}
	return p.inner.PutProposalReceipt(ctx, receipt)
}

func (p guardedTxProposals) DeleteSession(ctx context.Context, sessionID string) error {
	if err := p.g.checkSession(sessionID); err != nil {
		return err
	}
	return p.inner.DeleteSession(ctx, sessionID)
}

// --- TombstoneReader (compile-time read-only inside session tx) ---

func wrapTxDeletions(g *txGuard, inner TombstoneReader) TombstoneReader {
	base := guardedTxTombstones{g: g, inner: inner}
	if b, ok := inner.(TombstoneBlocker); ok {
		return struct {
			guardedTxTombstones
			guardedTombstoneBlocker
		}{base, guardedTombstoneBlocker{g: g, blocker: b}}
	}
	return base
}

type guardedTxTombstones struct {
	g     *txGuard
	inner TombstoneReader
}

func (d guardedTxTombstones) UnwrapTombstones() TombstoneReader { return d.inner }

func (d guardedTxTombstones) Get(ctx context.Context, sessionID string) (*SessionTombstone, error) {
	if err := d.g.checkSession(sessionID); err != nil {
		return nil, err
	}
	return d.inner.Get(ctx, sessionID)
}

func (d guardedTxTombstones) GetEndUser(ctx context.Context, businessLine, endUser string) (*EndUserTombstone, error) {
	if err := d.g.checkOpen(); err != nil {
		return nil, err
	}
	if d.g.scope.BusinessLine != "" && (businessLine != d.g.scope.BusinessLine || endUser != d.g.scope.EndUser) {
		return nil, fmt.Errorf("%w: transaction belongs to another end user", ErrInvalid)
	}
	return d.inner.GetEndUser(ctx, businessLine, endUser)
}

func (d guardedTxTombstones) Request(ctx context.Context, id string) (*DeletionRequest, error) {
	if err := d.g.checkOpen(); err != nil {
		return nil, err
	}
	return d.inner.Request(ctx, id)
}

type guardedTombstoneBlocker struct {
	g       *txGuard
	blocker TombstoneBlocker
}

func (b guardedTombstoneBlocker) Blocked(ctx context.Context, scope Scope) (bool, error) {
	if err := b.g.checkScope(scope); err != nil {
		return false, err
	}
	return b.blocker.Blocked(ctx, scope)
}

// --- InteractionIndexStore ---

type guardedTxInteractions struct {
	g     *txGuard
	inner InteractionIndexStore
}

func (i guardedTxInteractions) Lookup(ctx context.Context, sid, id string, through uint64) (InteractionRecord, error) {
	if err := i.g.checkSession(sid); err != nil {
		return InteractionRecord{}, err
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

var (
	_ ProjectionLoader = struct {
		guardedTxLog
		guardedProjectionLoader
	}{}
	_ LiveHeadReader = struct {
		guardedTxLog
		guardedLiveHeadReader
	}{}
	_ ProposalBatchWriter = struct {
		guardedTxEffects
		guardedProposalBatchWriter
	}{}
	_ OutputFastCompleter = struct {
		guardedTxEffects
		guardedOutputFastCompleter
	}{}
	_ TombstoneBlocker = struct {
		guardedTxTombstones
		guardedTombstoneBlocker
	}{}
	_ LogUnwrapper       = guardedTxLog{}
	_ TombstoneUnwrapper = guardedTxTombstones{}
)
