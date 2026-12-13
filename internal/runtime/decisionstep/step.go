// Package decisionstep 定义同进程决策入口的只读数据和瞬时模型结果。
package decisionstep

import (
	"context"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/model"
)

// MediaReader 只读取当前 Session 已获准的媒体内容。
type MediaReader func(context.Context, string) ([]byte, error)

type Step struct {
	Request *v1.DecideRequest
	// Resume 指向本机统一提交的受管检查点与增量结果。
	Resume *v1.DecideRequest
	// Model 是 L0 发给同进程决策的当步模型调用权限。
	Model            model.Provider
	Tools            []model.ToolSpec
	RunID            string
	DelegatedInputID string
	SourceRunID      string
	SourceTexts      []SourceText
	Instructions     string
	Context          agentview.Context
	ForceCompact     bool

	// CanCut 可选，由旧 Session 日志的完整投影校验闭合边界。NewFacts 可能已过滤重答或其他 Run 的事实。
	CanCut func(uint64) bool

	// 兼容旧 Run 日志的公开上下文事实。切换到统一压缩检查点后可直接从 Request 恢复。
	Compaction    *v1.ContextCompacted
	CompactedAt   uint64
	Recall        []*v1.RecalledMemory
	BusinessLine  string
	ScheduleZones map[string]string
	ReadMedia     MediaReader
}

type Plan struct {
	Request        *model.Request
	CompactThrough uint64
	UsePrefix      bool
}

type Result struct {
	Proposal *v1.Proposal
	// Response 供旧 Run 事件投影记录用量、延迟与模型生成的内容。
	Response *model.Response
}
