package stdloop

import (
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/runtime/decisionstep"
)

// FactStep 从原生决定请求中恢复可供模型读取的 Run 元数据。
func FactStep(req *v1.DecideRequest, instructions string, cfg agentdef.Context) decisionstep.Step {
	step := decisionstep.Step{Request: req, RunID: req.GetExecId(), Instructions: instructions, Context: cfg}
	recalled := make(map[string][]*v1.RecalledMemory)
	superseded := make(map[string]bool)
	for _, fact := range req.GetNewFacts() {
		switch f := fact.GetPayload().(type) {
		case *v1.Event_SessionCreated:
			step.BusinessLine = f.SessionCreated.GetBusinessLine()
		case *v1.Event_RunRequested:
			step.RunID = f.RunRequested.GetRunId()
			if old := f.RunRequested.GetRedoOf(); old != "" {
				superseded[old] = true
			}
		case *v1.Event_MemoryRecalled:
			recalled[f.MemoryRecalled.GetRunId()] = f.MemoryRecalled.GetItems()
		case *v1.Event_ScheduleCreated:
			if step.ScheduleZones == nil {
				step.ScheduleZones = make(map[string]string)
			}
			step.ScheduleZones[f.ScheduleCreated.GetScheduleId()] = f.ScheduleCreated.GetTimeZone()
		case *v1.Event_ContextCompacted:
			step.Compaction, step.CompactedAt = f.ContextCompacted, fact.GetSeq()
		}
	}
	step.Recall = recalled[step.RunID]

	var start uint64
	if cfg.Scope == agentdef.ScopeRun {
		for _, f := range req.GetNewFacts() {
			if f.GetRunRequested() != nil && f.GetRunRequested().GetRunId() == step.RunID {
				start = f.GetSeq()
				break
			}
		}
		if start > 0 && step.Compaction.GetThroughSeq() < start {
			step.Compaction, step.CompactedAt = nil, 0
		}
	}
	if step.Compaction == nil && len(superseded) == 0 && start == 0 {
		return step
	}
	view := proto.CloneOf(req)
	view.NewFacts = view.NewFacts[:0]
	for _, f := range req.GetNewFacts() {
		if f.GetSeq() < start || f.GetSeq() <= step.Compaction.GetThroughSeq() {
			continue
		}
		run := f.GetRunRequested().GetRunId() + f.GetSteered().GetRunId() + f.GetAssistantMessage().GetRunId() + f.GetOutputDelivered().GetRunId() + f.GetToolResult().GetRunId() + f.GetMemoryRecalled().GetRunId()
		if !superseded[run] {
			view.NewFacts = append(view.NewFacts, f)
		}
	}
	step.Request = view
	return step
}
