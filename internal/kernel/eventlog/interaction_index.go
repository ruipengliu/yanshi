package eventlog

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	// ErrInteractionIndexNotReady 表示交互索引尚未追平请求的日志序号。
	ErrInteractionIndexNotReady error = spi.NewError("interaction_index_not_ready", "interaction index not ready", storage.ErrNotReady)
	// ErrInteractionIndexGap 表示交互索引回填页存在序号缺口或归属错误。
	ErrInteractionIndexGap error = spi.NewError("interaction_index_gap", "interaction index: non-contiguous backfill", storage.ErrGap)
)

type (
	InteractionRecord     = storage.InteractionRecord
	InteractionIndexStore = storage.InteractionIndexStore
	InteractionChanges    = storage.InteractionChanges
)

// InteractionRequiresWatermark 报告该批追加是否要在提交时完成旧交互的失效。
func InteractionRequiresWatermark(events []*v1.Event) bool {
	return storage.InteractionRequiresWatermark(events)
}

// ApplyInteractionEvent 解释交互生命周期事件。
func ApplyInteractionEvent(changes InteractionChanges, seq uint64, e *v1.Event) {
	storage.ApplyInteractionEvent(changes, seq, e)
}

// ValidateInteractionPage 校验交互索引回填页的连续性与归属。
func ValidateInteractionPage(sid string, after uint64, events []*v1.Event) error {
	err := storage.ValidateEventPage(sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return ErrInteractionIndexGap
	}
	return err
}

// MemInteractionIndex 是 InteractionIndexStore 的进程内参考实现。
type MemInteractionIndex struct {
	mu       sync.Mutex
	sessions map[string]*memInteractionSession
}

type memInteractionSession struct {
	through    uint64
	rows       map[string]InteractionRecord
	executions map[string]string
	pending    map[string]map[string]bool
}

// NewMemInteractionIndex 返回一个空的内存交互索引。
func NewMemInteractionIndex() *MemInteractionIndex {
	return &MemInteractionIndex{sessions: map[string]*memInteractionSession{}}
}

var _ InteractionIndexStore = (*MemInteractionIndex)(nil)

func (m *MemInteractionIndex) Lookup(_ context.Context, sid, id string, through uint64) (InteractionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[sid]; s != nil && s.through >= through {
		row := s.rows[id].At(through)
		row.ResponderScope = slices.Clone(row.ResponderScope)
		return row, nil
	}
	if through == 0 {
		return InteractionRecord{}, nil
	}
	return InteractionRecord{}, ErrInteractionIndexNotReady
}

func (m *MemInteractionIndex) Watermark(_ context.Context, sid string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[sid]; s != nil {
		return s.through, nil
	}
	return 0, nil
}

func (m *MemInteractionIndex) IndexAppend(_ context.Context, sid string, after uint64, events []*v1.Event) error {
	return m.CommitAppend(sid, after, events, nil)
}

// CommitAppend 在同一把锁下检查水位，再发布日志的其他派生数据与交互索引。
func (m *MemInteractionIndex) CommitAppend(sid string, after uint64, events []*v1.Event, publish func() error) error {
	return m.write(sid, after, events, true, publish)
}

func (m *MemInteractionIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateInteractionPage(sid, after, events); err != nil {
		return err
	}
	return m.write(sid, after, events, false, nil)
}

func (m *MemInteractionIndex) write(sid string, after uint64, events []*v1.Event, appendOnly bool, publish func() error) error {
	if len(events) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[sid]
	if s == nil {
		s = &memInteractionSession{
			rows:       map[string]InteractionRecord{},
			executions: map[string]string{},
			pending:    map[string]map[string]bool{},
		}
	}
	coldAppend := appendOnly && s.through != after
	if coldAppend && InteractionRequiresWatermark(events) {
		return ErrInteractionIndexNotReady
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
		return ErrInteractionIndexGap
	}
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq > s.through {
			ApplyInteractionEvent(s, seq, e)
			s.through = seq
		}
	}
	m.sessions[sid] = s
	return nil
}

func (s *memInteractionSession) BindRun(execID, runID string) {
	if _, exists := s.executions[execID]; !exists {
		s.executions[execID] = runID
	}
}

func (s *memInteractionSession) Open(row InteractionRecord) {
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

func (s *memInteractionSession) Settle(id, responseID, digest string, seq uint64, consume bool) {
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

func (s *memInteractionSession) Invalidate(runID, kind string, seq uint64) {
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

func (m *MemInteractionIndex) DeleteSession(_ context.Context, sid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, sid)
	return nil
}

func (m *MemInteractionIndex) HasSession(_ context.Context, sid string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[sid] != nil, nil
}

// InteractionSessionSnapshot 保存单个会话在内存交互索引中的深拷贝快照，供内存事务回滚。
type InteractionSessionSnapshot struct {
	exists     bool
	through    uint64
	rows       map[string]InteractionRecord
	executions map[string]string
	pending    map[string]map[string]bool
}

func (m *MemInteractionIndex) SnapshotSession(sid string) InteractionSessionSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.sessions[sid]
	if s == nil {
		return InteractionSessionSnapshot{}
	}
	rows := make(map[string]InteractionRecord, len(s.rows))
	for k, v := range s.rows {
		v.ResponderScope = slices.Clone(v.ResponderScope)
		rows[k] = v
	}
	pending := make(map[string]map[string]bool, len(s.pending))
	for k, v := range s.pending {
		pending[k] = maps.Clone(v)
	}
	return InteractionSessionSnapshot{
		exists:     true,
		through:    s.through,
		rows:       rows,
		executions: maps.Clone(s.executions),
		pending:    pending,
	}
}

func (m *MemInteractionIndex) RestoreSession(sid string, snap InteractionSessionSnapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !snap.exists {
		delete(m.sessions, sid)
		return
	}
	m.sessions[sid] = &memInteractionSession{
		through:    snap.through,
		rows:       snap.rows,
		executions: snap.executions,
		pending:    snap.pending,
	}
}
