package eventlog

import (
	"context"
	"errors"
	"slices"
	"sort"
	"sync"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	// ErrInputIndexGap 表示输入索引回填页存在序号缺口或归属错误。
	ErrInputIndexGap error = spi.NewError("input_index_gap", "input index: non-contiguous backfill", storage.ErrGap)
	// ErrInputIndexNotReady 表示输入接受索引尚未追平请求的日志序号。
	ErrInputIndexNotReady error = spi.NewError("input_index_not_ready", "input acceptance index not ready", storage.ErrNotReady)
)

type (
	InputAcceptance = storage.InputAcceptance
	InputIndexState = storage.InputIndexState
	InputIndexStore = storage.InputIndexStore
)

// ExtractInputAcceptance 按日志分配的序号推进输入索引水位。
func ExtractInputAcceptance(st InputIndexState, sid string, seq uint64, e *v1.Event) (InputIndexState, *InputAcceptance) {
	return storage.ExtractInputAcceptance(st, sid, seq, e)
}

// ApplyInputPage 归约一页新增事件，允许已提交的回填页重试。
func ApplyInputPage(st InputIndexState, sid string, after uint64, events []*v1.Event) (InputIndexState, []InputAcceptance, error) {
	next, rows, err := storage.ApplyInputPage(st, sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return next, nil, ErrInputIndexGap
	}
	return next, rows, err
}

// ValidateInputPage 防止水位跳过缺失事件或接收错误 Session 的历史。
func ValidateInputPage(sid string, after uint64, events []*v1.Event) error {
	err := storage.ValidateEventPage(sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return ErrInputIndexGap
	}
	return err
}

// MemInputIndex 是 InputIndexStore 的进程内参考实现。
type MemInputIndex struct {
	mu       sync.Mutex
	sessions map[string]*memInputSession
}

type memInputSession struct {
	state InputIndexState
	hits  map[string][]InputAcceptance
}

// NewMemInputIndex 返回一个空的内存输入接受索引。
func NewMemInputIndex() *MemInputIndex {
	return &MemInputIndex{sessions: map[string]*memInputSession{}}
}

var _ InputIndexStore = (*MemInputIndex)(nil)

func (m *MemInputIndex) State(_ context.Context, sid string) (InputIndexState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[sid]; s != nil {
		return s.state, nil
	}
	return InputIndexState{}, nil
}

func (m *MemInputIndex) Lookup(_ context.Context, sid, inputID string, through uint64) ([]InputAcceptance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if through == 0 {
		return nil, nil
	}
	s := m.sessions[sid]
	if s == nil || s.state.IndexedThroughSeq < through {
		return nil, ErrInputIndexNotReady
	}
	hits := s.hits[inputID]
	n := sort.Search(min(len(hits), 2), func(i int) bool { return hits[i].AcceptedSeq > through })
	return slices.Clone(hits[:n]), nil
}

func (m *MemInputIndex) IndexAppend(ctx context.Context, sid string, expected uint64, events []*v1.Event) error {
	return m.write(ctx, sid, expected, events, true)
}

func (m *MemInputIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ValidateInputPage(sid, after, events); err != nil {
		return err
	}
	return m.write(ctx, sid, after, events, false)
}

func (m *MemInputIndex) write(ctx context.Context, sid string, after uint64, events []*v1.Event, appendOnly bool) error {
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
		s = &memInputSession{hits: map[string][]InputAcceptance{}}
	}
	if appendOnly && s.state.IndexedThroughSeq != after {
		return nil
	}
	st, rows, err := ApplyInputPage(s.state, sid, after, events)
	if err != nil || st.IndexedThroughSeq == s.state.IndexedThroughSeq {
		return err
	}
	for _, hit := range rows {
		s.hits[hit.InputID] = append(s.hits[hit.InputID], hit)
	}
	s.state, m.sessions[sid] = st, s
	return nil
}

func (m *MemInputIndex) DeleteSession(_ context.Context, sid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, sid)
	return nil
}

func (m *MemInputIndex) HasSession(_ context.Context, sid string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[sid] != nil, nil
}
