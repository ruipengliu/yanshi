// Package interaction 从不可变日志派生纯 v2 交互的开启、消费及失效位置。
package interaction

import (
	"context"
	"errors"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

var (
	ErrNotReady = errors.New("interaction index not ready")
	ErrGap      = errors.New("interaction index: non-contiguous backfill")
)

type Row struct {
	ID, ExecID, Kind, SourceRunID           string
	Version                                 uint64
	ResponderScope                          []string
	Deadline                                time.Time
	OpenedSeq, RespondedSeq, InvalidatedSeq uint64
	ResponseID, ResponseDigest              string
}

// At 把单调追加的状态裁剪到调用方已读取的日志位置。
func (r Row) At(through uint64) Row {
	if r.OpenedSeq > through {
		return Row{}
	}
	if r.RespondedSeq > through {
		r.RespondedSeq, r.ResponseID, r.ResponseDigest = 0, "", ""
	}
	if r.InvalidatedSeq > through {
		r.InvalidatedSeq = 0
	}
	if len(r.ResponderScope) == 0 {
		r.ResponderScope = nil
	}
	return r
}

type Store interface {
	// Lookup 在同一次读取中校验水位。ID 为空时只检查水位。
	Lookup(ctx context.Context, sid, id string, through uint64) (Row, error)
	Watermark(ctx context.Context, sid string) (uint64, error)
	IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

// RequiresWatermark 报告该批追加是否要在提交时完成旧交互的失效。
func RequiresWatermark(events []*v2.Event) bool {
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
func Apply(changes Changes, seq uint64, e *v2.Event) {
	switch p := e.GetPayload().(type) {
	case *v2.Event_ExecutionStarted:
		m := p.ExecutionStarted
		sourceRun := m.GetParentExecId()
		if sourceRun == "" {
			sourceRun = m.GetExecId()
		}
		changes.BindRun(m.GetExecId(), sourceRun)
	case *v2.Event_InteractionOpened:
		m := p.InteractionOpened
		row := Row{ID: m.GetInteractionId(), ExecID: m.GetExecId(), Kind: m.GetKind(),
			Version: m.GetVersion(), ResponderScope: m.GetResponderScope(), OpenedSeq: seq}
		if m.GetDeadline() != nil {
			row.Deadline = m.GetDeadline().AsTime()
		}
		changes.Open(row)
	case *v2.Event_InteractionResponded:
		m := p.InteractionResponded
		changes.Settle(m.GetInteractionId(), m.GetResponseId(), m.GetResponseSha256(), seq, true)
	case *v2.Event_EffectCancelRequested:
		changes.Settle(p.EffectCancelRequested.GetEffectId(), "", "", seq, false)
	case *v2.Event_InputAccepted:
		if old := p.InputAccepted.GetRedoOf(); old != "" {
			changes.Invalidate(old, "", seq)
		}
	case *v2.Event_SessionClosed:
		changes.Invalidate("", "", seq)
	}
}

func ValidatePage(sid string, after uint64, events []*v2.Event) error {
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return ErrGap
		}
	}
	return nil
}
