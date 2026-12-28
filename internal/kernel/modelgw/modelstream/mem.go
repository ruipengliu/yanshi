package modelstream

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type Mem struct {
	mu    sync.Mutex
	clock clock.Clock
	rows  map[Key]Record
}

var _ Store = (*Mem)(nil)

func NewMem(clk clock.Clock) *Mem {
	return &Mem{clock: clk, rows: make(map[Key]Record)}
}

func (m *Mem) Update(ctx context.Context, key Key, change Change) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	r, changed, err := change(clone(m.rows[key]), m.clock.Now())
	if err == nil && changed {
		m.rows[key] = clone(r)
	}
	return r, err
}

func clone(r Record) Record {
	if r.Usage != nil {
		e := *r.Usage
		r.Usage = &e
	}
	return r
}

func (m *Mem) Get(_ context.Context, key Key) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rows[key]
	if !ok {
		return Record{}, ErrMissing
	}
	return clone(r), nil
}

func (m *Mem) Due(_ context.Context, limit int) ([]Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	var expired, pending []Record
	for _, r := range m.rows {
		switch {
		case r.Status == Active && !now.Before(r.LeaseUntil):
			expired = append(expired, clone(r))
		case r.Usage != nil:
			pending = append(pending, clone(r))
		}
	}
	expired = orderedLimit(expired, limit)
	pending = orderedLimit(pending, limit)
	return append(expired, pending...), nil
}

func orderedLimit(rows []Record, limit int) []Record {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if !a.LeaseUntil.Equal(b.LeaseUntil) {
			return a.LeaseUntil.Before(b.LeaseUntil)
		}
		if a.SessionID != b.SessionID {
			return a.SessionID < b.SessionID
		}
		if a.Key.Key != b.Key.Key {
			return a.Key.Key < b.Key.Key
		}
		if a.ExecID != b.ExecID {
			return a.ExecID < b.ExecID
		}
		if a.Epoch != b.Epoch {
			return a.Epoch < b.Epoch
		}
		return a.Generation < b.Generation
	})
	return rows[:min(limit, len(rows))]
}

func (m *Mem) DeleteSession(_ context.Context, sid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.rows {
		if key.SessionID == sid {
			delete(m.rows, key)
		}
	}
	return nil
}

func (m *Mem) HasSession(_ context.Context, sid string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.rows {
		if key.SessionID == sid {
			return true, nil
		}
	}
	return false, nil
}

func (*Mem) Subscribe(context.Context, string) (<-chan struct{}, func()) {
	return nil, func() {}
}

func (m *Mem) PruneSettled(_ context.Context, ephemeralBefore, generationBefore time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var pruned int
	for k, r := range m.rows {
		if r.Status == Active || r.Usage != nil {
			continue
		}
		if (r.Generation == 0 && r.LeaseUntil.Before(ephemeralBefore)) || r.LeaseUntil.Before(generationBefore) {
			delete(m.rows, k)
			pruned++
			if pruned >= limit {
				break
			}
		}
	}
	return pruned, nil
}
