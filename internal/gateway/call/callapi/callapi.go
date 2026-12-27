// Package callapi 定义媒体网关与通话编排器之间的契约。
package callapi

import (
	"context"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

type CallView struct {
	// Context 为发起通话的调用方上下文；nil 时回退为 context.Background()。
	Context      context.Context
	SessionID    string
	BusinessLine string
	EndUser      string
	CallID       string
	FactsThrough uint64
	Target       *v2.TargetRef
	History      []*v2.Event
}

type MediaPlan struct {
	Model           string
	Config          realtime.Config
	FallbackReplies *ToolReplies
}

// ToolAction 将事实映射成待提交的输入或无效参数回执。提交时由内核复核事实、通话和输入。
type ToolAction struct {
	Input        string
	InvalidReply string
}

type ToolPolicy interface {
	OnCallFact(*v2.StreamToolRequested) ToolAction
}

type ToolReplies struct {
	Unavailable, InvalidParams, TranscriptBlocked string
}

type Orchestrator interface {
	ToolPolicy
	// Prepare 是无状态的计划生成。日志推进时同一通话可用更新的 FactsThrough 重新准备。
	Prepare(CallView) (MediaPlan, error)
	Attach(context.Context, ExecSeed, Media) Observer
	Replies() ToolReplies
}

type ExecSeed struct {
	ID      string
	Effects []PendingEffect
}

type PendingEffect struct {
	ID               string
	AwaitingApproval bool
	ApprovalSummary  string
}

type TaskAccepted struct {
	ExecID  string
	Steered bool
}

type Observer interface {
	OnEvent(*v2.Event)
	OnTaskAccepted(toolCallID string, task TaskAccepted)
	OnTurnIdle()
}

type Media interface {
	ToolResult(toolCallID, text string)
	TaskStatus(execID, status string)
	// TrySay 仅在媒体空闲时占用下一次回复。额外上下文是独立于播报的事实。
	TrySay(text string, context []realtime.Turn) bool
}
