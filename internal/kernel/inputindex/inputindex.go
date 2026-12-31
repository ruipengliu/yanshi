// Package inputindex 按 Session 索引从事件日志重建的输入接受记录。
package inputindex

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	ErrGap      error = spi.NewError("input_index_gap", "input index: non-contiguous backfill", storage.ErrGap)
	ErrNotReady error = spi.NewError("input_index_not_ready", "input acceptance index not ready", storage.ErrNotReady)
)

type (
	Acceptance = storage.InputAcceptance
	IndexState = storage.InputIndexState
	Store      = storage.InputIndexStore
)

// Extract 按日志分配的序号推进水位。PG 直到提交成功才为调用方的事件填入这些序号。
func Extract(st IndexState, sid string, seq uint64, e *v1.Event) (IndexState, *Acceptance) {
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
func ApplyPage(st IndexState, sid string, after uint64, events []*v1.Event) (IndexState, []Acceptance, error) {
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
func ValidatePage(sid string, after uint64, events []*v1.Event) error {
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return ErrGap
		}
	}
	return nil
}
