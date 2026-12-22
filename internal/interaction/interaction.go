// Package interaction 从不可变日志派生交互的开启、消费及失效位置。
package interaction

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
)

var (
	ErrNotReady = errors.New("interaction index not ready")
	ErrGap      = errors.New("interaction index: non-contiguous backfill")
)

const (
	LegacyQuestion   = "legacy_question"
	LegacyCardAction = "legacy_card_action"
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
	IndexAppend(ctx context.Context, sid string, after uint64, events []*v1.Event) error
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

func QuestionID(callID string) string { return "legacy/question/" + callID }

func CardActionID(callID, action string) string {
	digest := sha256.Sum256([]byte(callID + "\x00" + action))
	return "legacy/card/" + hex.EncodeToString(digest[:])
}

// RequiresWatermark 报告该批追加是否要在提交时完成旧交互的失效。
func RequiresWatermark(events []*v1.Event) bool {
	for _, e := range events {
		if e.GetRunRequested().GetRedoOf() != "" {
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

// Apply 只解释兼容载荷中的控制字段。旧问答和卡片点击没有受管响应摘要或效果回执。
func Apply(changes Changes, seq uint64, e *v1.Event) {
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		changes.BindRun(m.GetExecId(), m.GetRunId())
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
		// 旧写者可能在 Redo 之后接受响应，回填须保留已提交的消费事实。
		changes.Settle(m.GetInteractionId(), m.GetResponseId(), m.GetResponseSha256(), seq, true)
	case *v1.Event_EffectCancelRequested:
		changes.Settle(p.EffectCancelRequested.GetEffectId(), "", "", seq, false)
	case *v1.Event_ToolCallStarted:
		m := p.ToolCallStarted
		if m.GetNodeId() == capname.UserNodeID {
			row := Row{ID: QuestionID(m.GetCallId()), Kind: LegacyQuestion, SourceRunID: m.GetRunId(), Version: 1, OpenedSeq: seq}
			if m.GetDeadline() != nil {
				row.Deadline = m.GetDeadline().AsTime()
			}
			changes.Open(row)
		}
	case *v1.Event_ToolResult:
		m := p.ToolResult
		changes.Settle(QuestionID(m.GetCallId()), e.GetId(), "", seq, m.GetAttempt() == 0 && !m.GetIsError())
		if m.GetAttempt() == 0 {
			consumeCard(changes, m.GetCardAction(), e.GetId(), seq)
			consumeCards(changes, m.GetContent(), e.GetId(), seq)
		} else {
			for _, b := range m.GetContent() {
				if card := b.GetCard(); card != nil {
					openCard(changes, card, m.GetRunId(), seq)
				}
			}
		}
	case *v1.Event_RunRequested:
		m := p.RunRequested
		if old := m.GetRedoOf(); old != "" {
			changes.Invalidate(old, "", seq)
		}
		consumeCards(changes, m.GetInput(), e.GetId(), seq)
	case *v1.Event_Steered:
		consumeCards(changes, p.Steered.GetInput(), e.GetId(), seq)
	case *v1.Event_RunInterrupted:
		changes.Invalidate(p.RunInterrupted.GetRunId(), LegacyQuestion, seq)
	case *v1.Event_RunFailed:
		changes.Invalidate(p.RunFailed.GetRunId(), LegacyQuestion, seq)
	case *v1.Event_RunCompleted:
		changes.Invalidate(p.RunCompleted.GetRunId(), LegacyQuestion, seq)
	case *v1.Event_SessionClosed:
		changes.Invalidate("", "", seq)
	}
}

func openCard(changes Changes, card *v1.Card, runID string, seq uint64) {
	open := func(action string) {
		if action != "" {
			changes.Open(Row{ID: CardActionID(card.GetCallId(), action), Kind: LegacyCardAction,
				SourceRunID: runID, Version: 1, OpenedSeq: seq})
		}
	}
	for _, b := range card.GetButtons() {
		open(b.GetId())
	}
	for _, b := range card.GetBody() {
		for _, item := range b.GetList().GetItems() {
			open(item.GetAction())
		}
	}
}

func consumeCards(changes Changes, blocks []*v1.ContentBlock, responseID string, seq uint64) {
	for _, b := range blocks {
		consumeCard(changes, b.GetCardAction(), responseID, seq)
	}
}

func consumeCard(changes Changes, a *v1.CardAction, responseID string, seq uint64) {
	if a != nil {
		changes.Settle(CardActionID(a.GetCallId(), a.GetAction()), responseID, "", seq, true)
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
