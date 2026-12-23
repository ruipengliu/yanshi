package effect

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func NewMem(clk clock.Clock, deleted lifecycle.Deletions) (*Ledger, *Proposals) {
	ledger, proposals, _ := NewMemWithTx(clk, deleted)
	return ledger, proposals
}

// NewMemWithTx 让效果账本与提案回执共享同一事务锁。
func NewMemWithTx(clk clock.Clock, deleted lifecycle.Deletions) (*Ledger, *Proposals, *MemTx) {
	tx := &MemTx{}
	tx.effects = &memEffects{tx: tx, effects: map[Key]Effect{}, receipts: map[Key]map[string]Receipt{}}
	tx.proposals = &memProposals{tx: tx, receipts: map[[2]string]ProposalReceipt{}}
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
	tx  *MemTx
	sid string
}

// Run 串行执行单个 Session 的写入，失败时恢复该 Session 的账本与回执。
// 回调须同步使用事务上下文，并在末尾追加事件、信封与唤醒。
func (m *MemTx) Run(ctx context.Context, sid string, fn func(context.Context) error) error {
	if ctx.Value(memTxKey{}) != nil {
		return fmt.Errorf("%w: nested memory execution transaction", ErrInvalid)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	effects := make(map[Key]Effect)
	receipts := make(map[Key]map[string]Receipt)
	proposals := make(map[[2]string]ProposalReceipt)
	for key, row := range m.effects.effects {
		if key.SessionID == sid {
			effects[key] = row
			if rs := m.effects.receipts[key]; rs != nil {
				receipts[key] = maps.Clone(rs)
			}
		}
	}
	for key, row := range m.proposals.receipts {
		if key[0] == sid {
			// 后端在读写边界复制 ResultJSON，保存的切片不会被原地修改。
			proposals[key] = row
		}
	}
	committed := false
	defer func() {
		if !committed {
			m.effects.deleteSession(sid)
			m.proposals.deleteSession(sid)
			maps.Copy(m.effects.effects, effects)
			maps.Copy(m.effects.receipts, receipts)
			maps.Copy(m.proposals.receipts, proposals)
		}
	}()
	err := fn(context.WithValue(ctx, memTxKey{}, memTxScope{tx: m, sid: sid}))
	committed = err == nil
	return err
}

func (m *MemTx) lock(ctx context.Context, sid string) (func(), error) {
	if scope, ok := ctx.Value(memTxKey{}).(memTxScope); ok {
		if scope.tx != m || sid == "" || scope.sid != sid {
			return nil, fmt.Errorf("%w: memory execution transaction belongs to another session or store", ErrInvalid)
		}
		return func() {}, nil
	}
	m.mu.Lock()
	return m.mu.Unlock, nil
}

type memEffects struct {
	tx       *MemTx
	effects  map[Key]Effect
	receipts map[Key]map[string]Receipt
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
	if _, ok := m.effects[e.Key]; ok {
		return ErrConflict
	}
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
	if id != "" {
		if m.receipts[key] == nil {
			m.receipts[key] = map[string]Receipt{}
		}
		m.receipts[key][id] = receipt
	}
	m.effects[key] = e
	return e, nil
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
		if e.DispatchStage == DispatchStarted && !e.NextReconcileAt.IsZero() &&
			!now.Before(e.NextReconcileAt) && !now.Before(e.ReconcileLeaseUntil) {
			rows = append(rows, e)
		}
	}
	slices.SortFunc(rows, func(a, b Effect) int {
		if c := a.NextReconcileAt.Compare(b.NextReconcileAt); c != 0 {
			return c
		}
		if c := strings.Compare(a.SessionID, b.SessionID); c != 0 {
			return c
		}
		return strings.Compare(a.EffectID, b.EffectID)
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
	m.deleteSession(sid)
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
	return false, nil
}

func (m *memEffects) deleteSession(sid string) {
	for key := range m.effects {
		if key.SessionID == sid {
			delete(m.effects, key)
			delete(m.receipts, key)
		}
	}
}

type memProposals struct {
	tx       *MemTx
	receipts map[[2]string]ProposalReceipt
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
	key := [2]string{r.SessionID, r.ProposalID}
	if old, ok := m.receipts[key]; ok {
		if old.ProposalDigest != r.ProposalDigest {
			return ProposalReceipt{}, ErrConflict
		}
		old.ResultJSON = bytes.Clone(old.ResultJSON)
		return old, nil
	}
	stored := r
	stored.ResultJSON = bytes.Clone(r.ResultJSON)
	m.receipts[key] = stored
	return r, nil
}

func (m *memProposals) DeleteSession(ctx context.Context, sid string) error {
	unlock, err := m.tx.lock(ctx, sid)
	if err != nil {
		return err
	}
	defer unlock()
	m.deleteSession(sid)
	return nil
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

func (m *memProposals) deleteSession(sid string) {
	for key := range m.receipts {
		if key[0] == sid {
			delete(m.receipts, key)
		}
	}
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
