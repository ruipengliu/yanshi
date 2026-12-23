package summary

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type Mem struct {
	mu       sync.Mutex
	clock    clock.Clock
	sessions map[string]*memSession
}

type memSession struct {
	rows    map[string]Checkpoint
	reverse map[dependency]map[string]uint64
}

func newSession() *memSession {
	return &memSession{rows: map[string]Checkpoint{}, reverse: map[dependency]map[string]uint64{}}
}

func NewMem(clk clock.Clock) *Mem {
	return &Mem{clock: clk, sessions: map[string]*memSession{}}
}

var _ Store = (*Mem)(nil)

type txKey struct{}

type memTx struct {
	store   *Mem
	sid     string
	session *memSession
}

// Run 暂存同一 Session 的摘要写入，直到日志与其他执行数据成功提交。
func (m *Mem) Run(ctx context.Context, sid string, fn func(context.Context) error) error {
	if ctx.Value(txKey{}) != nil {
		return ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	copy := newSession()
	if original := m.sessions[sid]; original != nil {
		maps.Copy(copy.rows, original.rows)
		for key, edges := range original.reverse {
			copy.reverse[key] = maps.Clone(edges)
		}
	}
	tx := &memTx{store: m, sid: sid, session: copy}
	if err := fn(context.WithValue(ctx, txKey{}, tx)); err != nil {
		return err
	}
	m.save(sid, tx.session)
	return nil
}

func (m *Mem) save(sid string, s *memSession) {
	if len(s.rows) == 0 {
		delete(m.sessions, sid)
	} else {
		m.sessions[sid] = s
	}
}

func (m *Mem) access(ctx context.Context, sid string, f func(*memSession) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tx, ok := ctx.Value(txKey{}).(*memTx); ok {
		if tx.store != m || tx.sid != sid {
			return ErrInvalid
		}
		return f(tx.session)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[sid]
	if s == nil {
		s = newSession()
	}
	if err := f(s); err != nil {
		return err
	}
	m.save(sid, s)
	return nil
}

func (m *Mem) Record(ctx context.Context, c Checkpoint) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return m.access(ctx, c.SessionID, func(s *memSession) error {
		if _, ok := s.rows[c.SummaryID]; ok {
			return ErrConflict
		}
		for _, id := range c.ParentSummaryIDs {
			parent, ok := s.rows[id]
			if !ok || !parent.InvalidatedAt.IsZero() {
				return ErrInvalid
			}
		}
		if c.CreatedAt.IsZero() {
			c.CreatedAt = m.clock.Now()
		}
		s.rows[c.SummaryID] = c.Clone()
		for _, src := range c.SourceDependencies {
			s.addEdge(dependency{src.Kind, src.ID}, c.SummaryID, src.Epoch)
		}
		for _, id := range c.ParentSummaryIDs {
			s.addEdge(dependency{ParentKind, id}, c.SummaryID, 0)
		}
		return nil
	})
}

func (s *memSession) addEdge(key dependency, id string, epoch uint64) {
	if s.reverse[key] == nil {
		s.reverse[key] = map[string]uint64{}
	}
	s.reverse[key][id] = epoch
}

func (m *Mem) ListValid(ctx context.Context, sid string, through uint64) ([]Checkpoint, error) {
	var rows []Checkpoint
	err := m.access(ctx, sid, func(s *memSession) error {
		for _, row := range s.rows {
			if row.InvalidatedAt.IsZero() && row.ThroughSeq <= through {
				rows = append(rows, row.Clone())
			}
		}
		return nil
	})
	slices.SortFunc(rows, func(a, b Checkpoint) int {
		if a.ThroughSeq != b.ThroughSeq {
			if a.ThroughSeq < b.ThroughSeq {
				return -1
			}
			return 1
		}
		return strings.Compare(a.SummaryID, b.SummaryID)
	})
	return rows, err
}

func (m *Mem) InvalidateBySource(ctx context.Context, sid, kind, id string, epoch uint64, reason string) error {
	if kind == ParentKind {
		return ErrInvalid
	}
	return m.access(ctx, sid, func(s *memSession) error {
		var roots []string
		for id, e := range s.reverse[dependency{kind, id}] {
			if e < epoch {
				roots = append(roots, id)
			}
		}
		m.invalidate(s, roots, reason)
		return nil
	})
}

func (m *Mem) InvalidateBySummary(ctx context.Context, sid, id, reason string) error {
	return m.access(ctx, sid, func(s *memSession) error {
		m.invalidate(s, []string{id}, reason)
		return nil
	})
}

func (m *Mem) invalidate(s *memSession, queue []string, reason string) {
	invalidation := Invalidation{InvalidatedAt: m.clock.Now(), InvalidationReason: reason}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		row, ok := s.rows[id]
		if !ok || !row.InvalidatedAt.IsZero() {
			continue
		}
		row.Invalidation = invalidation
		s.rows[id] = row
		for child := range s.reverse[dependency{ParentKind, id}] {
			queue = append(queue, child)
		}
	}
}

func (m *Mem) SweepInvalidated(ctx context.Context, sid string) error {
	return m.access(ctx, sid, func(s *memSession) error {
		for id, row := range s.rows {
			if !row.InvalidatedAt.IsZero() {
				delete(s.rows, id)
			}
		}
		for key, edges := range s.reverse {
			for id := range edges {
				if _, ok := s.rows[id]; !ok {
					delete(edges, id)
				}
			}
			if len(edges) == 0 {
				delete(s.reverse, key)
			}
		}
		return nil
	})
}

func (m *Mem) DeleteSession(ctx context.Context, sid string) error {
	return m.access(ctx, sid, func(s *memSession) error {
		clear(s.rows)
		clear(s.reverse)
		return nil
	})
}

func (m *Mem) HasSession(ctx context.Context, sid string) (bool, error) {
	var found bool
	err := m.access(ctx, sid, func(s *memSession) error {
		found = len(s.rows) > 0
		return nil
	})
	return found, err
}
