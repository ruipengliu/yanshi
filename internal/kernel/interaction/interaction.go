// Package interaction 从不可变日志派生纯 v1 交互的开启、消费及失效位置。
package interaction

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	ErrNotReady error = spi.NewError("interaction_index_not_ready", "interaction index not ready", storage.ErrNotReady)
	ErrGap      error = spi.NewError("interaction_index_gap", "interaction index: non-contiguous backfill", storage.ErrGap)
)

type (
	Row   = storage.InteractionRecord
	Store = storage.InteractionIndexStore
)

// RequiresWatermark 报告该批追加是否要在提交时完成旧交互的失效。
func RequiresWatermark(events []*v1.Event) bool {
	for _, e := range events {
		if e.GetInputAccepted().GetRedoOf() != "" {
			return true
		}
	}
	return false
}

type Changes interface {
	BindRun(execID, runID string)
	Open(Row)
	Settle(id, responseID, digest string, seq uint64, consume bool)
	Invalidate(runID, kind string, seq uint64)
}

// Apply 解释纯 v2 交互生命周期事件（InteractionOpened、InteractionResponded、取消、重答与关闭）。
func Apply(changes Changes, seq uint64, e *v1.Event) {
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		sourceRun := m.GetParentExecId()
		if sourceRun == "" {
			sourceRun = m.GetExecId()
		}
		changes.BindRun(m.GetExecId(), sourceRun)
	case *v1.Event_InteractionOpened:
		m := p.InteractionOpened
		row := Row{ID: m.GetInteractionId(), ExecID: m.GetExecId(), Kind: m.GetKind(),
			Version: m.GetVersion(), ResponderScope: m.GetResponderScope(), OpenedSeq: seq}
		if m.GetDeadline() != nil {
			row.Deadline = m.GetDeadline().AsTime()
		}
		changes.Open(row)
	case *v1.Event_InteractionResponded:
		m := p.InteractionResponded
		changes.Settle(m.GetInteractionId(), m.GetResponseId(), m.GetResponseSha256(), seq, true)
	case *v1.Event_EffectCancelRequested:
		changes.Settle(p.EffectCancelRequested.GetEffectId(), "", "", seq, false)
	case *v1.Event_InputAccepted:
		if old := p.InputAccepted.GetRedoOf(); old != "" {
			changes.Invalidate(old, "", seq)
		}
	case *v1.Event_SessionClosed:
		changes.Invalidate("", "", seq)
	}
}

func ValidatePage(sid string, after uint64, events []*v1.Event) error {
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return ErrGap
		}
	}
	return nil
}
