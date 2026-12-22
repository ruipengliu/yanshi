// Package callapi 定义媒体网关与通话编排器之间的契约。
package callapi

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/realtime"
)

type CallView struct {
	SessionID    string
	BusinessLine string
	EndUser      string
	CallID       string
	FactsThrough uint64
	Agent        *v1.AgentRef
	History      []*v1.Event
	Compaction   *v1.ContextCompacted
}

type MediaPlan struct {
	Model  string
	Config realtime.Config
}

// ToolAction 将事实映射成待提交的输入或无效参数回执。提交时由内核复核事实、通话和输入。
type ToolAction struct {
	Input        string
	InvalidReply string
}

type ToolPolicy interface {
	OnCallFact(*v1.StreamToolRequested) ToolAction
}

type ToolReplies struct {
	Unavailable, InvalidParams, TranscriptBlocked string
}

type Orchestrator interface {
	ToolPolicy
	Prepare(CallView) (MediaPlan, error)
	Attach(context.Context, RunSeed, Media) Observer
	Replies() ToolReplies
}

type RunSeed struct {
	ID    string
	Calls []PendingCall
}

type PendingCall struct {
	ID, NodeID, Arguments string
	AwaitingApproval      bool
	ApprovalSummary       string
}

type TaskAccepted struct {
	RunID, Answered string
	Steered         bool
}

type Observer interface {
	OnEvent(*v1.Event)
	OnTaskAccepted(toolCallID string, task TaskAccepted)
	OnTurnIdle()
}

type Media interface {
	ToolResult(toolCallID, text string)
	TaskStatus(runID, status string)
	// TrySay 仅在媒体空闲时占用下一次回复。额外上下文是独立于播报的事实。
	TrySay(text string, context []realtime.Turn) bool
}
