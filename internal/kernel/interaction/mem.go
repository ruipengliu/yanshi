package interaction

import (
	"context"
	"slices"
	"sync"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type Mem struct {
	mu       sync.Mutex
	sessions map[string]*memSession
}

type memSession struct {
	through    uint64
	rows       map[string]Row
	executions map[string]string
	pending    map[string]map[string]bool
}

func NewMem() *Mem { return &Mem{sessions: map[string]*memSession{}} }

var _ Store = (*Mem)(nil)

func (m *Mem) Lookup(_ context.Context, sid, id string, through uint64) (Row, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[sid]; s != nil && s.through >= through {
		row := s.rows[id].At(through)
		row.ResponderScope = slices.Clone(row.ResponderScope)
		return row, nil
	}
	if through == 0 {
		return Row{}, nil
	}
	return Row{}, ErrNotReady
}

func (m *Mem) Watermark(_ context.Context, sid string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[sid]; s != nil {
		return s.through, nil
	}
	return 0, nil
}

func (m *Mem) IndexAppend(_ context.Context, sid string, after uint64, events []*v2.Event) error {
	return m.CommitAppend(sid, after, events, nil)
}

// CommitAppend 在同一把锁下检查水位，再发布日志的其他派生数据与交互索引。
// publish 失败时交互索引尚未写入，成功后索引推进不会失败。
func (m *Mem) CommitAppend(sid string, after uint64, events []*v2.Event, publish func() error) error {
	return m.write(sid, after, events, true, publish)
}

func (m *Mem) BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidatePage(sid, after, events); err != nil {
		return err
	}
	return m.write(sid, after, events, false, nil)
}

func (m *Mem) write(sid string, after uint64, events []*v2.Event, appendOnly bool, publish func() error) error {
	if len(events) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[sid]
	if s == nil {
		s = &memSession{rows: map[string]Row{}, executions: map[string]string{}, pending: map[string]map[string]bool{}}
	}
	coldAppend := appendOnly && s.through != after
	if coldAppend && RequiresWatermark(events) {
		return ErrNotReady
	}
	if publish != nil {
		if err := publish(); err != nil {
			return err
		}
	}
	if coldAppend {
		return nil
	}
	if s.through < after {
		return ErrGap
	}
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq > s.through {
			Apply(s, seq, e)
			s.through = seq
		}
	}
	m.sessions[sid] = s
	return nil
}

func (s *memSession) BindRun(execID, runID string) {
	if _, exists := s.executions[execID]; !exists {
		s.executions[execID] = runID
	}
}

func (s *memSession) Open(row Row) {
	if _, exists := s.rows[row.ID]; !exists {
		if row.ExecID != "" {
			row.SourceExecID = s.executions[row.ExecID]
		}
		row.ResponderScope = slices.Clone(row.ResponderScope)
		s.rows[row.ID] = row
		if s.pending[row.SourceExecID] == nil {
			s.pending[row.SourceExecID] = map[string]bool{}
		}
		s.pending[row.SourceExecID][row.ID] = true
	}
}

func (s *memSession) Settle(id, responseID, digest string, seq uint64, consume bool) {
	row, ok := s.rows[id]
	if !ok || row.RespondedSeq != 0 || !consume && row.InvalidatedSeq != 0 {
		return
	}
	if consume {
		row.RespondedSeq, row.ResponseID, row.ResponseDigest = seq, responseID, digest
	} else {
		row.InvalidatedSeq = seq
	}
	s.rows[id] = row
	pending := s.pending[row.SourceExecID]
	delete(pending, id)
	if len(pending) == 0 {
		delete(s.pending, row.SourceExecID)
	}
}

func (s *memSession) Invalidate(runID, kind string, seq uint64) {
	invalidate := func(ids map[string]bool) {
		for id := range ids {
			row := s.rows[id]
			if kind == "" || row.Kind == kind && row.ExecID == "" {
				s.Settle(id, "", "", seq, false)
			}
		}
	}
	if runID != "" {
		invalidate(s.pending[runID])
		return
	}
	for _, ids := range s.pending {
		invalidate(ids)
	}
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
