package usage

import (
	"cmp"
	"container/heap"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

type MemBudgets struct {
	mu           sync.Mutex
	due          budgetChecks
	pending      map[BudgetKey]map[BudgetReservationKey]*budgetCheck
	budgets      map[BudgetKey]ExecutionBudget
	reservations map[BudgetReservationKey]BudgetReservation
}

var _ BudgetStore = (*MemBudgets)(nil)

func NewMemBudgets() *MemBudgets {
	return &MemBudgets{
		pending:      make(map[BudgetKey]map[BudgetReservationKey]*budgetCheck),
		budgets:      make(map[BudgetKey]ExecutionBudget),
		reservations: make(map[BudgetReservationKey]BudgetReservation),
	}
}

func (m *MemBudgets) InitBudget(_ context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	k := BudgetKey{bl, eu, root}
	b, err := NewExecutionBudget(k, sid, limits, at)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.budgets[k]; ok {
		if old.RootSessionID != sid || !maps.Equal(old.Limits, limits) {
			return ErrBudgetConflict
		}
		return nil
	}
	m.budgets[k] = b
	return nil
}

func (m *MemBudgets) GetBudget(_ context.Context, bl, eu, root string) (ExecutionBudget, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.budgets[BudgetKey{bl, eu, root}]
	if !ok {
		return b, ErrBudgetNotFound
	}
	return b.Clone(), nil
}

func (m *MemBudgets) Reserve(ctx context.Context, r BudgetReserveRequest) (BudgetReservation, error) {
	rows, err := m.ReserveBatch(ctx, []BudgetReserveRequest{r})
	if err != nil {
		return BudgetReservation{}, err
	}
	return rows[0], nil
}

func (m *MemBudgets) ReserveBatch(_ context.Context, reqs []BudgetReserveRequest) ([]BudgetReservation, error) {
	if err := ValidateBudgetBatch(reqs); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := reqs[0].BudgetKey
	b, ok := m.budgets[k]
	if !ok {
		return nil, ErrBudgetNotFound
	}
	b = b.Clone()
	rows := make([]BudgetReservation, 0, len(reqs))
	for _, req := range reqs {
		row, err := b.Reserve(req, m.reservations[req.BudgetReservationKey])
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	for _, row := range rows {
		if _, exists := m.reservations[row.BudgetReservationKey]; !exists {
			if m.pending[k] == nil {
				m.pending[k] = make(map[BudgetReservationKey]*budgetCheck)
			}
			item := &budgetCheck{key: row.BudgetReservationKey, at: row.CreatedAt}
			m.pending[k][item.key] = item
			heap.Push(&m.due, item)
		}
		m.reservations[row.BudgetReservationKey] = row
	}
	m.budgets[k] = b
	return rows, nil
}

func (m *MemBudgets) GetReservation(_ context.Context, k BudgetReservationKey) (BudgetReservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.reservations[k]
	if !ok {
		return r, ErrBudgetNotFound
	}
	return r, nil
}

func (m *MemBudgets) ListReservations(_ context.Context, k BudgetKey, effectID string) ([]BudgetReservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows []BudgetReservation
	for key, r := range m.reservations {
		if key.BudgetKey == k && key.EffectID == effectID {
			rows = append(rows, r)
		}
	}
	slices.SortFunc(rows, func(a, b BudgetReservation) int { return strings.Compare(a.Dimension, b.Dimension) })
	return rows, nil
}

func (m *MemBudgets) transition(k BudgetReservationKey, next ReservationState, actual int64, at time.Time) (BudgetReservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.budgets[k.BudgetKey]
	r, err := b.Transition(m.reservations[k], next, actual, at)
	if err == nil {
		m.budgets[k.BudgetKey], m.reservations[k] = b, r
		if next == BudgetSettled || next == BudgetReleasedUnstarted {
			m.dequeue(k)
		}
	}
	return r, err
}

func (m *MemBudgets) Settle(_ context.Context, k BudgetReservationKey, actual int64, at time.Time) (BudgetReservation, error) {
	return m.transition(k, BudgetSettled, actual, at)
}

func (m *MemBudgets) ReleaseUnstarted(_ context.Context, k BudgetReservationKey, at time.Time) (BudgetReservation, error) {
	return m.transition(k, BudgetReleasedUnstarted, 0, at)
}

func (m *MemBudgets) MarkUnknown(_ context.Context, k BudgetReservationKey, at time.Time) (BudgetReservation, error) {
	return m.transition(k, BudgetUnknownHeld, 0, at)
}

func (m *MemBudgets) DeleteSessionForEndUser(_ context.Context, eu, sid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.budgets, func(k BudgetKey, b ExecutionBudget) bool { return k.EndUser == eu && b.RootSessionID == sid })
	// 子 Session 擦除移除标识记录，可能已经派发的预留仍占用根预算。
	maps.DeleteFunc(m.reservations, func(k BudgetReservationKey, r BudgetReservation) bool {
		_, rooted := m.budgets[k.BudgetKey]
		remove := k.EndUser == eu && (r.SessionID == sid || !rooted)
		if remove {
			m.dequeue(k)
		}
		return remove
	})
	return nil
}

func (m *MemBudgets) DeleteEndUser(_ context.Context, bl, eu string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.budgets, func(k BudgetKey, _ ExecutionBudget) bool { return k.EndUser == eu && k.BusinessLine == bl })
	maps.DeleteFunc(m.reservations, func(k BudgetReservationKey, _ BudgetReservation) bool {
		remove := k.EndUser == eu && k.BusinessLine == bl
		if remove {
			m.dequeue(k)
		}
		return remove
	})
	return nil
}

func (m *MemBudgets) HasSessionForEndUser(_ context.Context, eu, sid string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, b := range m.budgets {
		if k.EndUser == eu && b.RootSessionID == sid {
			return true, nil
		}
	}
	for k, r := range m.reservations {
		if k.EndUser == eu && r.SessionID == sid {
			return true, nil
		}
	}
	return false, nil
}

func (m *MemBudgets) HasEndUser(_ context.Context, bl, eu string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.budgets {
		if k.EndUser == eu && k.BusinessLine == bl {
			return true, nil
		}
	}
	return false, nil
}

func (m *MemBudgets) dequeue(k BudgetReservationKey) {
	if item := m.pending[k.BudgetKey][k]; item != nil {
		heap.Remove(&m.due, item.index)
		delete(m.pending[k.BudgetKey], k)
	}
	if len(m.pending[k.BudgetKey]) == 0 {
		delete(m.pending, k.BudgetKey)
	}
}

func (m *MemBudgets) OpenReservations(_ context.Context, k BudgetKey) ([]BudgetReservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows []BudgetReservation
	for key := range m.pending[k] {
		rows = append(rows, m.reservations[key])
	}
	slices.SortFunc(rows, func(a, b BudgetReservation) int {
		return compareReservationKeys(a.BudgetReservationKey, b.BudgetReservationKey)
	})
	return rows, nil
}

func compareReservationKeys(a, b BudgetReservationKey) int {
	return cmp.Or(strings.Compare(a.BusinessLine, b.BusinessLine), strings.Compare(a.EndUser, b.EndUser),
		strings.Compare(a.RootExecID, b.RootExecID), strings.Compare(a.EffectID, b.EffectID), strings.Compare(a.Dimension, b.Dimension))
}

func (m *MemBudgets) ClaimBudgetChecks(_ context.Context, now time.Time, limit int) ([]BudgetReservation, error) {
	if limit <= 0 {
		return nil, ErrBudgetConflict
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows []BudgetReservation
	for len(rows) < limit && len(m.due) > 0 && !m.due[0].at.After(now) {
		item := m.due[0]
		rows = append(rows, m.reservations[item.key])
		item.at = now.Add(BudgetCheckInterval)
		heap.Fix(&m.due, 0)
	}
	return rows, nil
}

// 按核对时间维护小顶堆，未知结果长期堆积也无需逐轮遍历。
type budgetCheck struct {
	key   BudgetReservationKey
	at    time.Time
	index int
}

type budgetChecks []*budgetCheck

func (h budgetChecks) Len() int { return len(h) }
func (h budgetChecks) Less(i, j int) bool {
	if h[i].at.Equal(h[j].at) {
		return compareReservationKeys(h[i].key, h[j].key) < 0
	}
	return h[i].at.Before(h[j].at)
}
func (h budgetChecks) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *budgetChecks) Push(x any) {
	item := x.(*budgetCheck)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *budgetChecks) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return item
}
