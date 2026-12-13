package service

import (
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
)

// 日志页可能被并发读取。直接构造不含恢复状态的事实，避免先复制整份快照再丢弃。
// 未知字段沿用 proto.Clone 的保留语义，新增可见字段时同步下列投影。
func cloneExecutionFact(e *v1.Event) *v1.Event {
	p, m := e.GetProposalAccepted(), e.GetAssistantMessage()
	if p == nil && len(m.GetLoopState()) == 0 && m.GetLoopStateVersion() == "" {
		return proto.CloneOf(e)
	}
	fact := &v1.Event{
		Id: e.Id, SessionId: e.SessionId, Seq: e.Seq,
		Time: proto.CloneOf(e.Time), Envelope: proto.CloneOf(e.Envelope),
	}
	fact.ProtoReflect().SetUnknown(slices.Clone(e.ProtoReflect().GetUnknown()))
	if p != nil {
		out := &v1.ProposalAccepted{
			ExecId: p.ExecId, ProposalId: p.ProposalId, ExecEpoch: p.ExecEpoch, StateRev: p.StateRev, ConsumedSeq: p.ConsumedSeq,
			EffectIds: slices.Clone(p.EffectIds), ProposalSha256: p.ProposalSha256, ControlKind: p.ControlKind,
			WaitEffectIds: slices.Clone(p.WaitEffectIds), ResumeAt: proto.CloneOf(p.ResumeAt), FailureCode: p.FailureCode,
		}
		out.ProtoReflect().SetUnknown(slices.Clone(p.ProtoReflect().GetUnknown()))
		fact.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: out}
	} else {
		out := &v1.AssistantMessage{
			RunId: m.RunId, Attempt: m.Attempt, Content: m.Content, ToolCalls: m.ToolCalls, Model: m.Model, Usage: m.Usage,
			Reasoning: m.Reasoning, DurationMs: m.DurationMs, FirstTokenMs: m.FirstTokenMs,
			FinishReason: m.FinishReason, SourceConsumedSeq: m.SourceConsumedSeq,
		}
		out.ProtoReflect().SetUnknown(m.ProtoReflect().GetUnknown())
		fact.Payload = &v1.Event_AssistantMessage{AssistantMessage: proto.CloneOf(out)}
	}
	return fact
}
