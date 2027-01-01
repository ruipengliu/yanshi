package effect

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func NewMem(clk clock.Clock, deleted lifecycle.TombstoneReader) (*Ledger, *Proposals) {
	ledger, proposals, _ := NewMemWithTx(clk, deleted)
	return ledger, proposals
}

// NewMemWithTx 让效果账本与提案回执共享同一事务锁。
func NewMemWithTx(clk clock.Clock, deleted lifecycle.TombstoneReader) (*Ledger, *Proposals, *MemTx) {
	tx := &MemTx{}
	tx.proposals = &memProposals{tx: tx, receipts: map[[2]string]ProposalReceipt{}, deleted: deleted}
	tx.effects = &memEffects{tx: tx, effects: map[Key]Effect{}, receipts: map[Key]map[string]Receipt{}, proposals: tx.proposals, deleted: deleted}
	return NewLedger(tx.effects, clk, deleted), NewProposals(tx.proposals, clk, deleted), tx
}

// MemTx 是内存效果账本与提案回执的共享事务。
type MemTx struct {
	mu        sync.Mutex
	effects   *memEffects
	proposals *memProposals
}

type memTxKey struct{}

type memTxScope struct {
	tx        *MemTx
	sid       string
	closed    atomic.Bool
	effects   map[Key]priorEffect
	proposals map[[2]string]priorProposal
}

type priorEffect struct {
	row      Effect
	exists   bool
	receipts map[string]Receipt
}

type priorProposal struct {
	row    ProposalReceipt
	exists bool
}

// 只在首次写入前保留旧值。只读事务不扫描或复制其他执行的账本。
func (m *memEffects) remember(ctx context.Context, key Key) {
	scope, _ := ctx.Value(memTxKey{}).(*memTxScope)
	if scope == nil {
		return
	}
	if _, seen := scope.effects[key]; seen {
		return
	}
	if scope.effects == nil {
		scope.effects = make(map[Key]priorEffect)
	}
	row, exists := m.effects[key]
	scope.effects[key] = priorEffect{row, exists, maps.Clone(m.receipts[key])}
}

func (m *memProposals) remember(ctx context.Context, key [2]string) {
	scope, _ := ctx.Value(memTxKey{}).(*memTxScope)
	if scope == nil {
		return
	}
	if _, seen := scope.proposals[key]; seen {
		return
	}
	if scope.proposals == nil {
		scope.proposals = make(map[[2]string]priorProposal)
	}
	// ResultJSON 在读写边界复制，存储内的切片不会被原地修改。
	row, exists := m.receipts[key]
	scope.proposals[key] = priorProposal{row, exists}
}

func (s *memTxScope) rollback() {
	for key, old := range s.effects {
		if old.exists {
			s.tx.effects.effects[key] = old.row
		} else {
			delete(s.tx.effects.effects, key)
		}
		if old.receipts != nil {
			s.tx.effects.receipts[key] = old.receipts
		} else {
			delete(s.tx.effects.receipts, key)
		}
	}
	for key, old := range s.proposals {
		if old.exists {
			s.tx.proposals.receipts[key] = old.row
		} else {
			delete(s.tx.proposals.receipts, key)
		}
	}
}

// Run 串行执行单个 Session 的写入，失败时恢复该 Session 的账本与回执。
// 回调须同步使用事务上下文，并在末尾追加事件、信封与唤醒。
func (m *MemTx) Run(ctx context.Context, sid string, fn func(context.Context) error) error {
	if txscope.RequireOutside(ctx) != nil {
		return fmt.Errorf("%w: nested memory execution transaction", ErrInvalid)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	scope := &memTxScope{tx: m, sid: sid}
	committed := false
	defer func() {
		scope.closed.Store(true)
		if !committed {
			scope.rollback()
		}
		scope.effects, scope.proposals = nil, nil
	}()
	err := fn(context.WithValue(txscope.Bind(ctx, sid), memTxKey{}, scope))
	committed = err == nil
	return err
}

// CheckStore 供分片路由核对事务归属，事务外不限制合法路由。
func (m *MemTx) CheckStore(ctx context.Context) error {
	scope, ok := ctx.Value(memTxKey{}).(*memTxScope)
	if !ok {
		return txscope.RequireOutside(ctx)
	}
	if scope.closed.Load() || scope.tx != m {
		return fmt.Errorf("%w: memory transaction expired or belongs to another store", ErrInvalid)
	}
	return nil
}

func (m *MemTx) lock(ctx context.Context, sid string) (func(), error) {
	if err := m.CheckStore(ctx); err != nil {
		return nil, err
	}
	if scope, ok := ctx.Value(memTxKey{}).(*memTxScope); ok {
		if sid == "" || scope.sid != sid {
			return nil, fmt.Errorf("%w: memory transaction belongs to another session", ErrInvalid)
		}
		return func() {}, nil
	}
	m.mu.Lock()
	return m.mu.Unlock, nil
}

type memEffects struct {
	tx        *MemTx
	effects   map[Key]Effect
	receipts  map[Key]map[string]Receipt
	proposals *memProposals
	deleted   lifecycle.TombstoneReader
}

func (m *memEffects) Insert(ctx context.Context, e Effect) error {
	unlock, err := m.tx.lock(ctx, e.SessionID)
	if err != nil {
		return err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := checkDeleted(context.WithoutCancel(ctx), m.deleted, e.SessionID); err != nil {
		return err
	}
	if _, ok := m.effects[e.Key]; ok {
		return ErrConflict
	}
	m.remember(ctx, e.Key)
	m.effects[e.Key] = e
	return nil
}

func (m *memEffects) Get(ctx context.Context, key Key) (Effect, error) {
	unlock, err := m.tx.lock(ctx, key.SessionID)
	if err != nil {
		return Effect{}, err
	}
	defer unlock()
	e, ok := m.effects[key]
	if !ok {
		return Effect{}, ErrNotFound
	}
	return e, nil
}

func (m *memEffects) GetReceipt(ctx context.Context, key Key, receiptID string) (Receipt, bool, error) {
	unlock, err := m.tx.lock(ctx, key.SessionID)
	if err != nil {
		return Receipt{}, false, err
	}
	defer unlock()
	r, ok := m.receipts[key][receiptID]
	return r, ok, nil
}

func (m *memEffects) Update(ctx context.Context, key Key, f func(*Effect, PutReceipt) error) (Effect, error) {
	unlock, err := m.tx.lock(ctx, key.SessionID)
	if err != nil {
		return Effect{}, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return Effect{}, err
	}
	e, ok := m.effects[key]
	if !ok {
		return Effect{}, ErrNotFound
	}
	// 每次转移最多吸收一张回执，随状态一起提交。
	var id string
	var receipt Receipt
	err = f(&e, func(receiptID string, incoming Receipt, _ time.Time) (bool, error) {
		if prior, ok := m.receipts[key][receiptID]; ok {
			if prior != incoming {
				return false, ErrConflict
			}
			return false, nil
		}
		id, receipt = receiptID, incoming
		return true, nil
	})
	if err != nil {
		return Effect{}, err
	}
	if id == "" && e == m.effects[key] {
		return e, nil
	}
	m.remember(ctx, key)
	if id != "" {
		if m.receipts[key] == nil {
			m.receipts[key] = map[string]Receipt{}
		}
		m.receipts[key][id] = receipt
	}
	m.effects[key] = e
	return e, nil
}

func effectReconcileDue(e Effect, now time.Time) bool {
	return e.DispatchStage == DispatchStarted && !e.NextReconcileAt.IsZero() &&
		!now.Before(e.NextReconcileAt) && !now.Before(e.ReconcileLeaseUntil)
}

type reconcileOrder struct {
	key Key
	at  time.Time
}

func (a reconcileOrder) compare(b reconcileOrder) int {
	if c := a.at.Compare(b.at); c != 0 {
		return c
	}
	if c := strings.Compare(a.key.SessionID, b.key.SessionID); c != 0 {
		return c
	}
	return strings.Compare(a.key.EffectID, b.key.EffectID)
}

func effectReconcileOrder(e Effect) reconcileOrder {
	return reconcileOrder{key: e.Key, at: e.NextReconcileAt}
}

func (m *memEffects) GetProposalReceipt(ctx context.Context, sid, id string) (ProposalReceipt, error) {
	return m.proposals.GetProposalReceipt(ctx, sid, id)
}

func (m *memEffects) PutProposalReceipt(ctx context.Context, r ProposalReceipt) (ProposalReceipt, error) {
	return m.proposals.PutProposalReceipt(ctx, r)
}

func (m *memEffects) Claim(ctx context.Context, now, until time.Time, limit int) ([]Effect, error) {
	unlock, err := m.tx.lock(ctx, "")
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var rows []Effect
	for _, e := range m.effects {
		if effectReconcileDue(e, now) {
			rows = append(rows, e)
		}
	}
	slices.SortFunc(rows, func(a, b Effect) int {
		return effectReconcileOrder(a).compare(effectReconcileOrder(b))
	})
	rows = rows[:min(limit, len(rows))]
	for i := range rows {
		e := &rows[i]
		e.ReconcileClaim++
		e.ReconcileLeaseUntil, e.UpdatedAt = until, now
		m.effects[e.Key] = *e
	}
	return rows, nil
}

func (m *memEffects) DeleteSession(ctx context.Context, sid string) error {
	unlock, err := m.tx.lock(ctx, sid)
	if err != nil {
		return err
	}
	defer unlock()
	for key := range m.effects {
		if key.SessionID == sid {
			m.remember(ctx, key)
			delete(m.effects, key)
			delete(m.receipts, key)
		}
	}
	if m.proposals != nil {
		m.proposals.deleteSessionLocked(ctx, sid)
	}
	return nil
}

func (m *memEffects) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	unlock, err := m.tx.lock(ctx, sid)
	if err != nil {
		return false, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for key := range m.effects {
		if key.SessionID == sid {
			return true, nil
		}
	}
	for key, receipts := range m.receipts {
		if key.SessionID == sid && len(receipts) > 0 {
			return true, nil
		}
	}
	if m.proposals != nil {
		for key := range m.proposals.receipts {
			if key[0] == sid {
				return true, nil
			}
		}
	}
	return false, nil
}

type memProposals struct {
	tx       *MemTx
	receipts map[[2]string]ProposalReceipt
	deleted  lifecycle.TombstoneReader
}

func (m *memProposals) GetProposalReceipt(ctx context.Context, sid, id string) (ProposalReceipt, error) {
	unlock, err := m.tx.lock(ctx, sid)
	if err != nil {
		return ProposalReceipt{}, err
	}
	defer unlock()
	r, ok := m.receipts[[2]string{sid, id}]
	if !ok {
		return ProposalReceipt{}, ErrNotFound
	}
	r.ResultJSON = bytes.Clone(r.ResultJSON)
	return r, nil
}

func (m *memProposals) PutProposalReceipt(ctx context.Context, r ProposalReceipt) (ProposalReceipt, error) {
	unlock, err := m.tx.lock(ctx, r.SessionID)
	if err != nil {
		return ProposalReceipt{}, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return ProposalReceipt{}, err
	}
	if err := checkDeleted(context.WithoutCancel(ctx), m.deleted, r.SessionID); err != nil {
		return ProposalReceipt{}, err
	}
	key := [2]string{r.SessionID, r.ProposalID}
	if old, ok := m.receipts[key]; ok {
		if old.ProposalDigest != r.ProposalDigest {
			return ProposalReceipt{}, ErrProposalDigestConflict
		}
		old.ResultJSON = bytes.Clone(old.ResultJSON)
		return old, nil
	}
	stored := r
	stored.ResultJSON = bytes.Clone(r.ResultJSON)
	m.remember(ctx, key)
	m.receipts[key] = stored
	return r, nil
}

func (m *memProposals) DeleteSession(ctx context.Context, sid string) error {
	unlock, err := m.tx.lock(ctx, sid)
	if err != nil {
		return err
	}
	defer unlock()
	m.deleteSessionLocked(ctx, sid)
	return nil
}

func (m *memProposals) deleteSessionLocked(ctx context.Context, sid string) {
	for key := range m.receipts {
		if key[0] == sid {
			m.remember(ctx, key)
			delete(m.receipts, key)
		}
	}
}

func (m *memProposals) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	unlock, err := m.tx.lock(ctx, sid)
	if err != nil {
		return false, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for key := range m.receipts {
		if key[0] == sid {
			return true, nil
		}
	}
	return false, nil
}

func (m *memEffects) ReconcileStats(ctx context.Context) (ReconcileStats, error) {
	unlock, err := m.tx.lock(ctx, "")
	if err != nil {
		return ReconcileStats{}, err
	}
	defer unlock()
	var stats ReconcileStats
	for _, e := range m.effects {
		if e.OutcomeKnowledge == Unknown {
			stats.Unknown++
		}
		if e.DispatchStage == DispatchStarted && !e.NextReconcileAt.IsZero() {
			stats.Pending++
			if stats.Oldest.IsZero() || e.DispatchedAt.Before(stats.Oldest) {
				stats.Oldest = e.DispatchedAt
			}
		}
	}
	return stats, nil
}

// MemSessionTxConfig 绑定内存单会话声明式事务所协调的各存储组件。
type MemSessionTxConfig struct {
	Log          storage.EventLog
	Waking       storage.WakingLog
	Effects      storage.EffectBackend
	Proposals    ProposalReceipts
	Deletions    lifecycle.TombstoneReader
	Interactions storage.InteractionIndexStore
}

// NewMemSessionTx 基于 MemTx 构造满足 spi/storage.SessionTx 契约的内存单会话原子事务。
func NewMemSessionTx(tx *MemTx, cfg MemSessionTxConfig) storage.SessionTx {
	return memSessionTx{
		tx:           tx,
		log:          cfg.Log,
		waking:       cfg.Waking,
		effects:      cfg.Effects,
		proposals:    cfg.Proposals,
		deletions:    cfg.Deletions,
		interactions: cfg.Interactions,
	}
}

type memSessionTx struct {
	tx           *MemTx
	log          storage.EventLog
	waking       storage.WakingLog
	effects      storage.EffectBackend
	proposals    ProposalReceipts
	deletions    lifecycle.TombstoneReader
	interactions storage.InteractionIndexStore
}

func (m memSessionTx) WithLogOverride(log storage.EventLog, waking storage.WakingLog) storage.SessionTx {
	if log != nil {
		m.log = log
	}
	if waking != nil {
		m.waking = waking
	}
	return m
}

type memSessionView struct {
	scope        storage.Scope
	log          storage.EventLog
	effects      storage.EffectBackend
	proposals    ProposalReceipts
	deletions    lifecycle.TombstoneReader
	interactions storage.InteractionIndexStore
}

func (v memSessionView) Scope() storage.Scope { return v.scope }

func (v memSessionView) LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	if pl, ok := v.log.(storage.ProjectionLoader); ok {
		return pl.LoadProjection(ctx, v.scope.SessionID, includeSnapshot, skipIfDeleted)
	}
	events, err := v.log.Read(ctx, v.scope.SessionID, 0, 0)
	if err != nil {
		return storage.LogProjection{}, err
	}
	return storage.LogProjection{Events: events}, nil
}

func (v memSessionView) SyncProjection(ctx context.Context, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if pl, ok := v.log.(storage.ProjectionLoader); ok {
		return pl.SyncProjection(ctx, v.scope, afterSeq)
	}
	return storage.LogProjectionDelta{AnchorOK: false}, nil
}

func (v memSessionView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	return v.log.Read(ctx, v.scope.SessionID, after, limit)
}

func (v memSessionView) GetEffect(ctx context.Context, effectID string) (storage.Effect, error) {
	return v.effects.Get(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID})
}

func (v memSessionView) GetEffectReceipt(ctx context.Context, effectID, receiptID string) (storage.EffectReceipt, bool, error) {
	return v.effects.GetReceipt(ctx, storage.Key{SessionID: v.scope.SessionID, EffectID: effectID}, receiptID)
}

func (v memSessionView) GetProposalReceipt(ctx context.Context, proposalID string) (storage.ProposalReceipt, error) {
	return v.proposals.GetProposalReceipt(ctx, v.scope.SessionID, proposalID)
}

func (v memSessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (storage.InteractionRecord, error) {
	if v.interactions == nil {
		return storage.InteractionRecord{}, storage.ErrNotReady
	}
	return v.interactions.Lookup(ctx, v.scope.SessionID, interactionID, throughSeq)
}

func (v memSessionView) Blocked(ctx context.Context) (bool, error) {
	return lifecycle.Blocked(ctx, v.deletions, v.scope)
}

func (m memSessionTx) Transact(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if m.tx == nil || m.log == nil || m.effects == nil || m.proposals == nil {
		return storage.SessionCommitResult{}, ErrInvalid
	}
	if err := scope.Validate(); err != nil {
		return storage.SessionCommitResult{}, err
	}
	ctx, err := storage.EnterSessionTxContext(ctx, scope.SessionID)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	sid := scope.SessionID
	var res storage.SessionCommitResult
	err = m.tx.Run(ctx, sid, func(txCtx context.Context) error {
		closed := &atomic.Bool{}
		view := memSessionView{
			scope:        scope,
			log:          m.log,
			effects:      m.effects,
			proposals:    m.proposals,
			deletions:    m.deletions,
			interactions: m.interactions,
		}
		commit, err := fn(txCtx, storage.GuardSessionView(closed, view))
		closed.Store(true)
		if err != nil {
			return err
		}
		effectiveScope, err := storage.ResolveCommitScope(scope, commit.Scope)
		if err != nil {
			return err
		}
		if m.deletions != nil {
			if blocked, err := lifecycle.Blocked(txCtx, m.deletions, effectiveScope); err != nil {
				return err
			} else if blocked {
				return ErrDeleted
			}
		}
		if commit.Empty() {
			return nil
		}
		if err := storage.ValidateSessionCommit(effectiveScope, commit); err != nil {
			return err
		}
		if commit.Proposal != nil {
			stored, err := m.proposals.PutProposalReceipt(txCtx, commit.Proposal.Receipt)
			if err != nil {
				return err
			}
			if stored.ProposalDigest != commit.Proposal.Receipt.ProposalDigest {
				return ErrProposalDigestConflict
			}
			if stored.AcceptedSeq != commit.Proposal.Receipt.AcceptedSeq {
				return ErrConflict
			}
			for _, row := range commit.Proposal.Effects {
				if err := m.effects.Insert(txCtx, row); err != nil {
					return err
				}
			}
		}
		for _, mut := range commit.Effects {
			key := storage.Key{SessionID: sid, EffectID: mut.EffectID}
			if mut.FastCAS != nil {
				fc := mut.FastCAS
				if _, err := m.effects.Update(txCtx, key, func(cur *storage.Effect, put storage.PutEffectReceipt) error {
					if *cur != fc.Expected {
						return ErrConflict
					}
					inserted, err := put(fc.ReceiptID, fc.Receipt, fc.Now)
					if err != nil {
						return err
					}
					if !inserted {
						return ErrConflict
					}
					*cur = fc.Updated
					return nil
				}); err != nil {
					return err
				}
				continue
			}
			if _, err := m.effects.Update(txCtx, key, mut.Apply); err != nil {
				return err
			}
		}
		if len(commit.Events) > 0 {
			var head uint64
			if commit.Wake != nil {
				if m.waking == nil {
					return fmt.Errorf("%w: missing waking log", ErrInvalid)
				}
				head, err = m.waking.AppendAndEnqueue(txCtx, effectiveScope, commit.ExpectedSeq, *commit.Wake, commit.Outbox, commit.Events...)
			} else {
				head, err = m.log.Append(txCtx, effectiveScope, commit.ExpectedSeq, commit.Outbox, commit.Events...)
			}
			if err != nil {
				return err
			}
			res.HeadSeq = head
		}
		return nil
	})
	return res, err
}
