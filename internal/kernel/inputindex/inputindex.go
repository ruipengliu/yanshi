// Package inputindex 按 Session 索引从事件日志重建的输入接受记录。
package inputindex

import (
	"context"
	"errors"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

var (
	ErrGap      = errors.New("input index: non-contiguous backfill")
	ErrNotReady = errors.New("input acceptance index not ready")
)

type Acceptance struct {
	SessionID, InputID, EventID, ExecID, Kind, AnsweredCallID string
	AcceptedSeq, CausalRootSeq                                uint64
	CreatedAt                                                 time.Time
}

type IndexState struct {
	IndexedThroughSeq uint64
	CurrentExecID     string
	CurrentExecSeq    uint64
	UpdatedAt         time.Time
}

type Store interface {
	// IndexAppend 由日志在成功校验 expectedSeq 后调用。冷索引必须等回填追平。
	IndexAppend(ctx context.Context, sid string, expectedSeq uint64, events []*v2.Event) error
	// Lookup 同时校验查询水位。至多返回两条，第二条足以判定历史重复。
	Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]Acceptance, error)
	State(ctx context.Context, sid string) (IndexState, error)
	// BackfillPage 接受从 after+1 开始的连续日志页，跳过其他回填已提交的前缀。
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

// Extract 按日志分配的序号推进水位。PG 直到提交成功才为调用方的事件填入这些序号。
func Extract(st IndexState, sid string, seq uint64, e *v2.Event) (IndexState, *Acceptance) {
	st.IndexedThroughSeq, st.UpdatedAt = seq, e.GetTime().AsTime()
	m := e.GetInputAccepted()
	if m == nil {
		return st, nil
	}
	if !m.GetSteered() {
		st.CurrentExecID, st.CurrentExecSeq = m.GetExecId(), seq
	}
	if m.GetFromCall() != "" || m.GetInputId() == "" {
		return st, nil
	}
	kind := "requested"
	if m.GetSteered() {
		kind = "steered"
	}
	hit := Acceptance{
		SessionID:   sid,
		InputID:     m.GetInputId(),
		EventID:     e.GetId(),
		ExecID:      m.GetExecId(),
		Kind:        kind,
		AcceptedSeq: seq,
		CreatedAt:   st.UpdatedAt,
	}
	if hit.ExecID == st.CurrentExecID {
		hit.CausalRootSeq = st.CurrentExecSeq
	}
	return st, &hit
}

// ApplyPage 归约一页新增事件，允许已提交的回填页重试。
func ApplyPage(st IndexState, sid string, after uint64, events []*v2.Event) (IndexState, []Acceptance, error) {
	if after > st.IndexedThroughSeq {
		return st, nil, ErrGap
	}
	var rows []Acceptance
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq <= st.IndexedThroughSeq {
			continue
		}
		var hit *Acceptance
		st, hit = Extract(st, sid, seq, e)
		if hit != nil {
			rows = append(rows, *hit)
		}
	}
	return st, rows, nil
}

// ValidatePage 防止水位跳过缺失事件或接收错误 Session 的历史。
func ValidatePage(sid string, after uint64, events []*v2.Event) error {
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return ErrGap
		}
	}
	return nil
}
