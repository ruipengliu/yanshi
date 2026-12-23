package inputindex

import (
	"context"
	"slices"
	"sort"
	"sync"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type Mem struct {
	mu       sync.Mutex
	sessions map[string]*memSession
}

type memSession struct {
	state IndexState
	hits  map[string][]Acceptance
}

func NewMem() *Mem { return &Mem{sessions: map[string]*memSession{}} }

var _ Store = (*Mem)(nil)

func (m *Mem) State(_ context.Context, sid string) (IndexState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[sid]; s != nil {
		return s.state, nil
	}
	return IndexState{}, nil
}

func (m *Mem) Lookup(_ context.Context, sid, inputID string, through uint64) ([]Acceptance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if through == 0 {
		return nil, nil
	}
	s := m.sessions[sid]
	if s == nil || s.state.IndexedThroughSeq < through {
		return nil, ErrNotReady
	}
	hits := s.hits[inputID]
	n := sort.Search(min(len(hits), 2), func(i int) bool { return hits[i].AcceptedSeq > through })
	return slices.Clone(hits[:n]), nil
}

func (m *Mem) IndexAppend(ctx context.Context, sid string, expected uint64, events []*v2.Event) error {
	return m.write(ctx, sid, expected, events, true)
}

func (m *Mem) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	if err := ValidatePage(sid, after, events); err != nil {
		return err
	}
	return m.write(ctx, sid, after, events, false)
}

func (m *Mem) write(ctx context.Context, sid string, after uint64, events []*v2.Event, appendOnly bool) error {
	if len(events) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s := m.sessions[sid]
	if s == nil {
		s = &memSession{hits: map[string][]Acceptance{}}
	}
	if appendOnly && s.state.IndexedThroughSeq != after {
		return nil
	}
	st, rows, err := ApplyPage(s.state, sid, after, events)
	if err != nil || st.IndexedThroughSeq == s.state.IndexedThroughSeq {
		return err
	}
	for _, hit := range rows {
		s.hits[hit.InputID] = append(s.hits[hit.InputID], hit)
	}
	s.state, m.sessions[sid] = st, s
	return nil
}

func (m *Mem) DeleteSession(_ context.Context, sid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, sid)
	return nil
}

func (m *Mem) HasSession(_ context.Context, sid string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[sid] != nil, nil
}
