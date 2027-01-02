package memstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type effectBackend struct{ e *Engine }

var _ storage.EffectBackend = effectBackend{}

func (b effectBackend) Insert(ctx context.Context, row storage.Effect) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := b.e.lockSessionCtx(ctx, row.SessionID)
	b.e.mu.Lock()
	if b.e.blockedLocked(storage.Scope{SessionID: row.SessionID}) {
		b.e.mu.Unlock()
		unlock()
		return storage.ErrGone
	}
	if _, exists := b.e.effects[row.Key]; exists {
		b.e.mu.Unlock()
		unlock()
		return storage.ErrConflict
	}
	if err := b.e.persistLocked(walOpInsertEffect, row); err != nil {
		b.e.mu.Unlock()
		unlock()
		return err
	}
	b.e.effects[row.Key] = row
	compact := b.e.prepareCompactLocked()
	b.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (b effectBackend) Get(ctx context.Context, key storage.Key) (storage.Effect, error) {
	if err := ctx.Err(); err != nil {
		return storage.Effect{}, err
	}
	b.e.mu.Lock()
	defer b.e.mu.Unlock()
	row, ok := b.e.effects[key]
	if !ok {
		return storage.Effect{}, storage.ErrNotFound
	}
	return row, nil
}

func (b effectBackend) GetReceipt(ctx context.Context, key storage.Key, receiptID string) (storage.EffectReceipt, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.EffectReceipt{}, false, err
	}
	b.e.mu.Lock()
	defer b.e.mu.Unlock()
	rec, ok := b.e.effectReceipts[key][receiptID]
	return rec, ok, nil
}

func (b effectBackend) Update(ctx context.Context, key storage.Key, fn func(*storage.Effect, storage.PutEffectReceipt) error) (storage.Effect, error) {
	if err := ctx.Err(); err != nil {
		return storage.Effect{}, err
	}
	_, unlock := b.e.lockSessionCtx(ctx, key.SessionID)
	b.e.mu.Lock()
	if b.e.blockedLocked(storage.Scope{SessionID: key.SessionID}) {
		b.e.mu.Unlock()
		unlock()
		return storage.Effect{}, storage.ErrGone
	}
	row, ok := b.e.effects[key]
	if !ok {
		b.e.mu.Unlock()
		unlock()
		return storage.Effect{}, storage.ErrNotFound
	}
	cur := row
	var staged []walReceiptWrite
	put := func(id string, rec storage.EffectReceipt, createdAt time.Time) (bool, error) {
		if old, exists := b.e.effectReceipts[key][id]; exists {
			if old != rec {
				return false, storage.ErrConflict
			}
			return false, nil
		}
		for _, s := range staged {
			if s.ReceiptID == id {
				if s.Receipt != rec {
					return false, storage.ErrConflict
				}
				return false, nil
			}
		}
		staged = append(staged, walReceiptWrite{Key: key, ReceiptID: id, Receipt: rec, CreatedAt: createdAt})
		return true, nil
	}
	if err := fn(&cur, put); err != nil {
		b.e.mu.Unlock()
		unlock()
		return storage.Effect{}, err
	}
	if err := b.e.persistLocked(walOpUpdateEffect, walUpdateEffect{Effect: cur, Receipts: staged}); err != nil {
		b.e.mu.Unlock()
		unlock()
		return storage.Effect{}, err
	}
	b.e.applyEffectWriteLocked(cur, staged)
	compact := b.e.prepareCompactLocked()
	b.e.mu.Unlock()
	unlock()
	compact.run()
	return cur, nil
}

func (e *Engine) applyEffectWriteLocked(row storage.Effect, receipts []walReceiptWrite) {
	e.effects[row.Key] = row
	if len(receipts) > 0 {
		if e.effectReceipts[row.Key] == nil {
			e.effectReceipts[row.Key] = map[string]storage.EffectReceipt{}
		}
		for _, r := range receipts {
			e.effectReceipts[row.Key][r.ReceiptID] = r.Receipt
		}
	}
}

func (b effectBackend) Claim(ctx context.Context, now, leaseUntil time.Time, limit int) ([]storage.Effect, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.e.mu.Lock()
	var due []storage.Effect
	for _, row := range b.e.effects {
		if row.DispatchStage != storage.EffectDispatchStarted || row.NextReconcileAt.IsZero() || row.NextReconcileAt.After(now) {
			continue
		}
		if !row.ReconcileLeaseUntil.IsZero() && row.ReconcileLeaseUntil.After(now) {
			continue
		}
		if b.e.blockedLocked(storage.Scope{SessionID: row.SessionID}) {
			continue
		}
		due = append(due, row)
	}
	slices.SortFunc(due, func(x, y storage.Effect) int {
		if c := x.NextReconcileAt.Compare(y.NextReconcileAt); c != 0 {
			return c
		}
		if c := strings.Compare(x.SessionID, y.SessionID); c != 0 {
			return c
		}
		return strings.Compare(x.EffectID, y.EffectID)
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	if len(due) == 0 {
		b.e.mu.Unlock()
		return nil, nil
	}
	keys := make([]storage.Key, len(due))
	for i, row := range due {
		keys[i] = row.Key
	}
	if err := b.e.persistLocked(walOpClaimEffects, walClaimEffects{Keys: keys, Now: now, LeaseUntil: leaseUntil}); err != nil {
		b.e.mu.Unlock()
		return nil, err
	}
	out := make([]storage.Effect, len(due))
	for i, row := range due {
		row.ReconcileClaim++
		row.ReconcileLeaseUntil = leaseUntil
		row.UpdatedAt = now
		b.e.effects[row.Key] = row
		out[i] = row
	}
	compact := b.e.prepareCompactLocked()
	b.e.mu.Unlock()
	compact.run()
	return out, nil
}

func (b effectBackend) ReconcileStats(ctx context.Context) (storage.EffectReconcileStats, error) {
	if err := ctx.Err(); err != nil {
		return storage.EffectReconcileStats{}, err
	}
	b.e.mu.Lock()
	defer b.e.mu.Unlock()
	var st storage.EffectReconcileStats
	for _, row := range b.e.effects {
		if row.DispatchStage != storage.EffectDispatchStarted {
			continue
		}
		if row.OutcomeKnowledge == storage.EffectUnknown {
			st.Unknown++
		}
		if !row.NextReconcileAt.IsZero() {
			st.Pending++
			if !row.DispatchedAt.IsZero() && (st.Oldest.IsZero() || row.DispatchedAt.Before(st.Oldest)) {
				st.Oldest = row.DispatchedAt
			}
		}
	}
	return st, nil
}

func (b effectBackend) GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (storage.ProposalReceipt, error) {
	if err := ctx.Err(); err != nil {
		return storage.ProposalReceipt{}, err
	}
	b.e.mu.Lock()
	defer b.e.mu.Unlock()
	rec, ok := b.e.proposals[[2]string{sessionID, proposalID}]
	if !ok {
		return storage.ProposalReceipt{}, storage.ErrNotFound
	}
	rec.ResultJSON = slices.Clone(rec.ResultJSON)
	return rec, nil
}

func (b effectBackend) PutProposalReceipt(ctx context.Context, rec storage.ProposalReceipt) (storage.ProposalReceipt, error) {
	if err := ctx.Err(); err != nil {
		return storage.ProposalReceipt{}, err
	}
	_, unlock := b.e.lockSessionCtx(ctx, rec.SessionID)
	b.e.mu.Lock()
	if b.e.blockedLocked(storage.Scope{SessionID: rec.SessionID}) {
		b.e.mu.Unlock()
		unlock()
		return storage.ProposalReceipt{}, storage.ErrGone
	}
	k := [2]string{rec.SessionID, rec.ProposalID}
	if old, ok := b.e.proposals[k]; ok {
		b.e.mu.Unlock()
		unlock()
		if old.ProposalDigest != rec.ProposalDigest {
			return storage.ProposalReceipt{}, storage.ErrProposalDigestConflict
		}
		old.ResultJSON = slices.Clone(old.ResultJSON)
		return old, nil
	}
	cp := rec
	cp.ResultJSON = slices.Clone(rec.ResultJSON)
	if err := b.e.persistLocked(walOpPutProposal, cp); err != nil {
		b.e.mu.Unlock()
		unlock()
		return storage.ProposalReceipt{}, err
	}
	b.e.proposals[k] = cp
	compact := b.e.prepareCompactLocked()
	b.e.mu.Unlock()
	unlock()
	compact.run()
	return cp, nil
}

func (b effectBackend) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := b.e.lockSessionCtx(ctx, sessionID)
	b.e.mu.Lock()
	if err := b.e.persistLocked(walOpDeleteEffects, sessionID); err != nil {
		b.e.mu.Unlock()
		unlock()
		return err
	}
	b.e.applyDeleteEffectsLocked(sessionID)
	compact := b.e.prepareCompactLocked()
	b.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (e *Engine) applyDeleteEffectsLocked(sessionID string) {
	for k := range e.effects {
		if k.SessionID == sessionID {
			delete(e.effects, k)
		}
	}
	for k := range e.effectReceipts {
		if k.SessionID == sessionID {
			delete(e.effectReceipts, k)
		}
	}
	for k := range e.proposals {
		if k[0] == sessionID {
			delete(e.proposals, k)
		}
	}
}

func (b effectBackend) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	b.e.mu.Lock()
	defer b.e.mu.Unlock()
	for k := range b.e.effects {
		if k.SessionID == sessionID {
			return true, nil
		}
	}
	for k := range b.e.effectReceipts {
		if k.SessionID == sessionID {
			return true, nil
		}
	}
	for k := range b.e.proposals {
		if k[0] == sessionID {
			return true, nil
		}
	}
	return false, nil
}

// --- Declarative single-session SessionTx with O(touched) COW undo log ---

type sessionTx struct {
	e      *Engine
	log    storage.EventLog
	waking storage.WakingLog
}

var _ storage.SessionTx = sessionTx{}

func (t sessionTx) WithLogOverride(log storage.EventLog, waking storage.WakingLog) storage.SessionTx {
	cp := t
	if log != nil {
		if own, ok := log.(eventLog); ok && own.e == t.e {
			cp.log = nil
		} else {
			cp.log = log
		}
	}
	if waking != nil {
		if own, ok := waking.(wakingLog); ok && own.e == t.e {
			cp.waking = nil
		} else {
			cp.waking = waking
		}
	}
	return cp
}

type sessionView struct {
	e     *Engine
	scope storage.Scope
	log   storage.EventLog
}

func (v sessionView) Scope() storage.Scope { return v.scope }

func (v sessionView) LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	if v.log != nil {
		if pl, ok := v.log.(storage.ProjectionLoader); ok {
			return pl.LoadProjection(ctx, v.scope.SessionID, includeSnapshot, skipIfDeleted)
		}
		events, err := v.log.Read(ctx, v.scope.SessionID, 0, 0)
		if err != nil {
			return storage.LogProjection{}, err
		}
		v.e.mu.Lock()
		_, deleted := v.e.tombstones[v.scope.SessionID]
		v.e.mu.Unlock()
		return storage.LogProjection{Events: events, Visibility: storage.Visibility{Deleted: deleted}}, nil
	}
	v.e.mu.Lock()
	defer v.e.mu.Unlock()
	return v.e.loadProjectionLocked(v.scope.SessionID, includeSnapshot, skipIfDeleted)
}

func (v sessionView) SyncProjection(ctx context.Context, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if v.log != nil {
		if pl, ok := v.log.(storage.ProjectionLoader); ok {
			return pl.SyncProjection(ctx, v.scope, afterSeq)
		}
		return storage.LogProjectionDelta{AnchorOK: false}, nil
	}
	v.e.mu.Lock()
	defer v.e.mu.Unlock()
	return v.e.syncProjectionLocked(v.scope, afterSeq)
}

func (v sessionView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	if v.log != nil {
		return v.log.Read(ctx, v.scope.SessionID, after, limit)
	}
	return (eventLog{v.e}).Read(ctx, v.scope.SessionID, after, limit)
}

func (v sessionView) GetEffect(ctx context.Context, effectID string) (storage.Effect, error) {
	return (effectBackend{v.e}).Get(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID})
}

func (v sessionView) GetEffectReceipt(ctx context.Context, effectID, receiptID string) (storage.EffectReceipt, bool, error) {
	return (effectBackend{v.e}).GetReceipt(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID}, receiptID)
}

func (v sessionView) GetProposalReceipt(ctx context.Context, proposalID string) (storage.ProposalReceipt, error) {
	return (effectBackend{v.e}).GetProposalReceipt(ctx, v.scope.SessionID, proposalID)
}

func (v sessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (storage.InteractionRecord, error) {
	return (interactionIndexStore{v.e}).Lookup(ctx, v.scope.SessionID, interactionID, throughSeq)
}

func (v sessionView) Blocked(ctx context.Context) (bool, error) {
	return (deletionStore{v.e}).Blocked(ctx, v.scope)
}

func (t sessionTx) Transact(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	res, compact, err := t.transactLocked(ctx, scope, fn)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	compact.run()
	return res, nil
}

func (t sessionTx) transactLocked(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, pendingCompaction, error) {
	if err := scope.Validate(); err != nil {
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	txCtx, err := storage.EnterSessionTxContext(ctx, scope.SessionID)
	if err != nil {
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	// Hold only this session's shard lock across planning and commit so unrelated sessions proceed concurrently.
	txCtx, unlock := t.e.lockSessionCtx(txCtx, scope.SessionID)
	defer unlock()

	closed := &atomic.Bool{}
	view := sessionView{e: t.e, scope: scope, log: t.log}
	commit, err := fn(txCtx, storage.GuardSessionView(closed, view))
	closed.Store(true)
	if err != nil {
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	effectiveScope, err := storage.ResolveCommitScope(scope, commit.Scope)
	if err != nil {
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	if err := storage.ValidateSessionCommit(effectiveScope, commit); err != nil {
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	if commit.Empty() {
		t.e.mu.Lock()
		blocked := t.e.blockedLocked(effectiveScope)
		t.e.mu.Unlock()
		if blocked {
			return storage.SessionCommitResult{}, pendingCompaction{}, storage.ErrGone
		}
		return storage.SessionCommitResult{}, pendingCompaction{}, nil
	}
	// External log override path (used by fault-injection test wrappers in sim/e2e).
	if t.log != nil || t.waking != nil {
		res, err := t.transactWithOverride(txCtx, effectiveScope, commit)
		return res, pendingCompaction{}, err
	}

	var clones []*v1.Event
	if len(commit.Events) > 0 {
		clones = make([]*v1.Event, len(commit.Events))
		for i, ev := range commit.Events {
			cp, err := v1.CloneEvent(ev)
			if err != nil {
				return storage.SessionCommitResult{}, pendingCompaction{}, err
			}
			cp.SessionId = effectiveScope.SessionID
			cp.Seq = commit.ExpectedSeq + uint64(i) + 1
			clones[i] = cp
		}
	}

	t.e.mu.Lock()
	if err := errIfClosed(t.e.closed); err != nil {
		t.e.mu.Unlock()
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	if t.e.blockedLocked(effectiveScope) {
		t.e.mu.Unlock()
		return storage.SessionCommitResult{}, pendingCompaction{}, storage.ErrGone
	}
	head, compact, err := t.e.applySessionCommitLocked(effectiveScope, commit, clones)
	t.e.mu.Unlock()
	if err != nil {
		return storage.SessionCommitResult{}, pendingCompaction{}, err
	}
	for i, ev := range commit.Events {
		ev.SessionId = effectiveScope.SessionID
		ev.Seq = commit.ExpectedSeq + uint64(i) + 1
	}
	if len(commit.Events) > 0 {
		t.e.notify(eventbus.TopicEvents, eventbus.EventTopicKey(effectiveScope.SessionID))
	}
	if commit.Wake != nil {
		t.e.notify(eventbus.TopicWork, "sessions")
	}
	if len(commit.Outbox) > 0 {
		t.e.notify(eventbus.TopicOutbox, "")
	}
	return storage.SessionCommitResult{HeadSeq: head}, compact, nil
}

// applySessionCommitLocked executes all mutations in commit with O(touched) undo rollback.
func (e *Engine) applySessionCommitLocked(scope storage.Scope, commit storage.SessionCommit, clones []*v1.Event) (uint64, pendingCompaction, error) {
	// 1. Validate log head, outbox envelopes, and admission before mutating anything.
	if len(clones) > 0 {
		if err := e.validateEnvelopesLocked(scope, commit.ExpectedSeq, len(clones), commit.Outbox); err != nil {
			return 0, pendingCompaction{}, err
		}
		var head uint64
		if s := e.logs[scope.SessionID]; s != nil {
			head = s.baseSeq + uint64(len(s.events))
		}
		if head != commit.ExpectedSeq {
			return 0, pendingCompaction{}, storage.ErrConflict
		}
		if commit.Wake != nil {
			if err := e.checkAdmissionLocked(e.queue, scope.SessionID, *commit.Wake); err != nil {
				return 0, pendingCompaction{}, err
			}
		}
	}

	// 2. Plan proposal and effect writes using O(touched) backups.
	var propWrite *storage.ProposalReceipt
	var newEffects []storage.Effect
	if commit.Proposal != nil {
		rec := commit.Proposal.Receipt
		k := [2]string{rec.SessionID, rec.ProposalID}
		if old, exists := e.proposals[k]; exists {
			if old.ProposalDigest != rec.ProposalDigest {
				return 0, pendingCompaction{}, storage.ErrProposalDigestConflict
			}
			if old.AcceptedSeq != rec.AcceptedSeq {
				return 0, pendingCompaction{}, storage.ErrConflict
			}
		} else {
			cp := rec
			cp.ResultJSON = slices.Clone(rec.ResultJSON)
			propWrite = &cp
		}
		newEffects = make([]storage.Effect, len(commit.Proposal.Effects))
		seenEffects := make(map[storage.Key]bool, len(commit.Proposal.Effects))
		for i, eff := range commit.Proposal.Effects {
			if seenEffects[eff.Key] {
				return 0, pendingCompaction{}, storage.ErrConflict
			}
			if _, exists := e.effects[eff.Key]; exists {
				return 0, pendingCompaction{}, storage.ErrConflict
			}
			seenEffects[eff.Key] = true
			newEffects[i] = eff
		}
	}

	// Track touched keys only so unrelated rows are never copied.
	stagedEffects := make(map[storage.Key]storage.Effect, len(commit.Effects)+len(newEffects))
	var stagedReceipts []walReceiptWrite
	lookupEffect := func(k storage.Key) (storage.Effect, bool) {
		if v, ok := stagedEffects[k]; ok {
			return v, true
		}
		v, ok := e.effects[k]
		return v, ok
	}
	for _, eff := range newEffects {
		stagedEffects[eff.Key] = eff
	}
	for _, mut := range commit.Effects {
		key := storage.Key{SessionID: scope.SessionID, EffectID: mut.EffectID}
		if mut.FastCAS != nil {
			cur, ok := lookupEffect(key)
			if !ok {
				return 0, pendingCompaction{}, storage.ErrNotFound
			}
			if cur != mut.FastCAS.Expected {
				return 0, pendingCompaction{}, storage.ErrConflict
			}
			stagedEffects[key] = mut.FastCAS.Updated
			if old, exists := e.effectReceipts[key][mut.FastCAS.ReceiptID]; exists {
				if old != mut.FastCAS.Receipt {
					return 0, pendingCompaction{}, storage.ErrConflict
				}
			} else {
				stagedReceipts = append(stagedReceipts, walReceiptWrite{
					Key: key, ReceiptID: mut.FastCAS.ReceiptID, Receipt: mut.FastCAS.Receipt, CreatedAt: mut.FastCAS.Now,
				})
			}
			continue
		}
		cur, ok := lookupEffect(key)
		if !ok {
			return 0, pendingCompaction{}, storage.ErrNotFound
		}
		put := func(id string, rec storage.EffectReceipt, createdAt time.Time) (bool, error) {
			if old, exists := e.effectReceipts[key][id]; exists {
				if old != rec {
					return false, storage.ErrConflict
				}
				return false, nil
			}
			for _, sr := range stagedReceipts {
				if sr.Key == key && sr.ReceiptID == id {
					if sr.Receipt != rec {
						return false, storage.ErrConflict
					}
					return false, nil
				}
			}
			stagedReceipts = append(stagedReceipts, walReceiptWrite{Key: key, ReceiptID: id, Receipt: rec, CreatedAt: createdAt})
			return true, nil
		}
		if err := mut.Apply(&cur, put); err != nil {
			return 0, pendingCompaction{}, err
		}
		stagedEffects[key] = cur
	}

	// 3. Persist single atomic WAL frame before mutating memory.
	if e.wal != nil {
		rawEvents := make([][]byte, len(clones))
		for i, ev := range clones {
			b, err := v1.MarshalEvent(ev)
			if err != nil {
				return 0, pendingCompaction{}, err
			}
			rawEvents[i] = b
		}
		effList := make([]storage.Effect, 0, len(stagedEffects))
		for _, eff := range stagedEffects {
			effList = append(effList, eff)
		}
		if err := e.persistLocked(walOpSessionCommit, walSessionCommit{
			Scope:       scope,
			ExpectedSeq: commit.ExpectedSeq,
			Events:      rawEvents,
			Outbox:      commit.Outbox,
			Wake:        commit.Wake,
			Proposal:    propWrite,
			EffectList:  effList,
			Receipts:    stagedReceipts,
		}); err != nil {
			return 0, pendingCompaction{}, err
		}
	}

	// 4. Commit atomically to memory (cannot fail).
	if propWrite != nil {
		e.proposals[[2]string{propWrite.SessionID, propWrite.ProposalID}] = *propWrite
	}
	for k, eff := range stagedEffects {
		e.effects[k] = eff
	}
	for _, sr := range stagedReceipts {
		if e.effectReceipts[sr.Key] == nil {
			e.effectReceipts[sr.Key] = map[string]storage.EffectReceipt{}
		}
		e.effectReceipts[sr.Key][sr.ReceiptID] = sr.Receipt
	}
	var head uint64
	if len(clones) > 0 {
		head = e.applyAppendLocked(scope, commit.ExpectedSeq, commit.Wake, commit.Outbox, clones)
	}
	return head, e.prepareCompactLocked(), nil
}

// transactWithOverride preserves rollback across custom test EventLog/WakingLog wrappers.
func (t sessionTx) transactWithOverride(ctx context.Context, scope storage.Scope, commit storage.SessionCommit) (storage.SessionCommitResult, error) {
	t.e.mu.Lock()
	if t.e.blockedLocked(scope) {
		t.e.mu.Unlock()
		return storage.SessionCommitResult{}, storage.ErrGone
	}
	// Backup only touched keys for O(touched) rollback.
	hadProp := false
	var propKey [2]string
	var oldProp storage.ProposalReceipt
	touchedEffects := map[storage.Key]*storage.Effect{}
	touchedReceipts := map[storage.Key]map[string]storage.EffectReceipt{}
	backupEffect := func(k storage.Key) {
		if _, seen := touchedEffects[k]; seen {
			return
		}
		if v, ok := t.e.effects[k]; ok {
			cp := v
			touchedEffects[k] = &cp
		} else {
			touchedEffects[k] = nil
		}
	}
	backupReceipt := func(k storage.Key) {
		if _, seen := touchedReceipts[k]; seen {
			return
		}
		touchedReceipts[k] = cloneMap(t.e.effectReceipts[k])
	}
	restore := func() {
		if hadProp {
			delete(t.e.proposals, propKey)
		}
		for k, old := range touchedEffects {
			if old == nil {
				delete(t.e.effects, k)
			} else {
				t.e.effects[k] = *old
			}
		}
		for k, old := range touchedReceipts {
			if old == nil {
				delete(t.e.effectReceipts, k)
			} else {
				t.e.effectReceipts[k] = old
			}
		}
		_ = oldProp
	}
	if commit.Proposal != nil {
		rec := commit.Proposal.Receipt
		propKey = [2]string{rec.SessionID, rec.ProposalID}
		if old, exists := t.e.proposals[propKey]; exists {
			if old.ProposalDigest != rec.ProposalDigest {
				t.e.mu.Unlock()
				return storage.SessionCommitResult{}, storage.ErrProposalDigestConflict
			}
			if old.AcceptedSeq != rec.AcceptedSeq {
				t.e.mu.Unlock()
				return storage.SessionCommitResult{}, storage.ErrConflict
			}
		} else {
			hadProp = true
			cp := rec
			cp.ResultJSON = slices.Clone(rec.ResultJSON)
			t.e.proposals[propKey] = cp
		}
		seenEffects := make(map[storage.Key]bool, len(commit.Proposal.Effects))
		for _, eff := range commit.Proposal.Effects {
			if seenEffects[eff.Key] {
				restore()
				t.e.mu.Unlock()
				return storage.SessionCommitResult{}, storage.ErrConflict
			}
			if _, exists := t.e.effects[eff.Key]; exists {
				restore()
				t.e.mu.Unlock()
				return storage.SessionCommitResult{}, storage.ErrConflict
			}
			seenEffects[eff.Key] = true
			backupEffect(eff.Key)
			t.e.effects[eff.Key] = eff
		}
	}
	for _, mut := range commit.Effects {
		key := storage.Key{SessionID: scope.SessionID, EffectID: mut.EffectID}
		cur, ok := t.e.effects[key]
		if !ok {
			restore()
			t.e.mu.Unlock()
			return storage.SessionCommitResult{}, storage.ErrNotFound
		}
		backupEffect(key)
		if mut.FastCAS != nil {
			if cur != mut.FastCAS.Expected {
				restore()
				t.e.mu.Unlock()
				return storage.SessionCommitResult{}, storage.ErrConflict
			}
			t.e.effects[key] = mut.FastCAS.Updated
			backupReceipt(key)
			if t.e.effectReceipts[key] == nil {
				t.e.effectReceipts[key] = map[string]storage.EffectReceipt{}
			}
			if old, exists := t.e.effectReceipts[key][mut.FastCAS.ReceiptID]; exists && old != mut.FastCAS.Receipt {
				restore()
				t.e.mu.Unlock()
				return storage.SessionCommitResult{}, storage.ErrConflict
			}
			t.e.effectReceipts[key][mut.FastCAS.ReceiptID] = mut.FastCAS.Receipt
			continue
		}
		put := func(id string, rec storage.EffectReceipt, _ time.Time) (bool, error) {
			backupReceipt(key)
			if old, exists := t.e.effectReceipts[key][id]; exists {
				if old != rec {
					return false, storage.ErrConflict
				}
				return false, nil
			}
			if t.e.effectReceipts[key] == nil {
				t.e.effectReceipts[key] = map[string]storage.EffectReceipt{}
			}
			t.e.effectReceipts[key][id] = rec
			return true, nil
		}
		if err := mut.Apply(&cur, put); err != nil {
			restore()
			t.e.mu.Unlock()
			return storage.SessionCommitResult{}, err
		}
		t.e.effects[key] = cur
	}
	t.e.mu.Unlock()

	var head uint64
	if len(commit.Events) > 0 {
		var err error
		if commit.Wake != nil {
			w := t.waking
			if w == nil {
				w = wakingLog{t.e}
			}
			head, err = w.AppendAndEnqueue(ctx, scope, commit.ExpectedSeq, *commit.Wake, commit.Outbox, commit.Events...)
		} else {
			l := t.log
			if l == nil {
				l = eventLog{t.e}
			}
			head, err = l.Append(ctx, scope, commit.ExpectedSeq, commit.Outbox, commit.Events...)
		}
		if err != nil {
			t.e.mu.Lock()
			restore()
			t.e.mu.Unlock()
			return storage.SessionCommitResult{}, err
		}
	}
	// Suppress unused json warning if json is needed later.
	var _ = json.Valid
	var _ = fmt.Sprintf
	var _ = errors.Is
	return storage.SessionCommitResult{HeadSeq: head}, nil
}
