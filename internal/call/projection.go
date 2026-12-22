package call

import (
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
)

// historyEvent 只提供渲染实时模型初始历史所需的事实。
func historyEvent(e *v1.Event) *v1.Event {
	view := &v1.Event{}
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		m := p.RunRequested
		view.Payload = &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			FromCall: m.GetFromCall(), Input: model.TextBlocks(model.Text(m.GetInput())),
		}}
	case *v1.Event_Steered:
		m := p.Steered
		view.Payload = &v1.Event_Steered{Steered: &v1.Steered{
			FromCall: m.GetFromCall(), Input: model.TextBlocks(model.Text(m.GetInput())),
		}}
	case *v1.Event_AssistantMessage:
		view.Payload = &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
			Content: model.TextBlocks(model.Text(p.AssistantMessage.GetContent())),
		}}
	case *v1.Event_CallTranscript:
		m := p.CallTranscript
		view.Payload = &v1.Event_CallTranscript{CallTranscript: &v1.CallTranscript{
			Role: m.GetRole(), Text: m.GetText(), Playback: m.GetPlayback(),
		}}
	case *v1.Event_StreamEvidenceRecorded:
		m := p.StreamEvidenceRecorded
		fact := &v1.StreamEvidenceRecorded{
			EvidenceVersion: m.GetEvidenceVersion(), EndReason: m.GetEndReason(),
			UpperUnknown: m.GetUpperUnknown(), SampleRateHz: m.GetSampleRateHz(),
		}
		if m.PlayedThrough != nil {
			fact.PlayedThrough = proto.Uint64(m.GetPlayedThrough())
		}
		// 确认句段的存在决定是否另加打断说明，引用只供内核使用。
		for _, segment := range m.GetConfirmedSegments() {
			fact.ConfirmedSegments = append(fact.ConfirmedSegments, &v1.ConfirmedStreamSegment{
				StartSample: segment.GetStartSample(), EndSample: segment.GetEndSample(),
			})
		}
		view.Payload = &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: fact}
	default:
		return nil
	}
	return view
}

// progressEvent 只提供 L1 跟随任务所需的字段。因果回执由 L0 在投影前读取。
func progressEvent(e *v1.Event) *v1.Event {
	view := &v1.Event{}
	switch p := e.GetPayload().(type) {
	case *v1.Event_AttemptStarted:
		view.Payload = &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: p.AttemptStarted.GetRunId()}}
	case *v1.Event_AssistantMessage:
		m := p.AssistantMessage
		msg := &v1.AssistantMessage{RunId: m.GetRunId(), Content: model.TextBlocks(model.Text(m.GetContent()))}
		for _, tool := range m.GetToolCalls() {
			if tool.GetCapability() == capname.AskUserCapability {
				msg.ToolCalls = append(msg.ToolCalls, &v1.ToolCall{
					CallId: tool.GetCallId(), Capability: capname.AskUserCapability, ArgumentsJson: tool.GetArgumentsJson(),
				})
			}
		}
		view.Payload = &v1.Event_AssistantMessage{AssistantMessage: msg}
	case *v1.Event_ApprovalRequested:
		m := p.ApprovalRequested
		view.Payload = &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
			RunId: m.GetRunId(), CallId: m.GetCallId(), Summary: m.GetSummary(),
		}}
	case *v1.Event_ApprovalDecided:
		m := p.ApprovalDecided
		view.Payload = &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{RunId: m.GetRunId(), CallId: m.GetCallId()}}
	case *v1.Event_ToolCallStarted:
		m := p.ToolCallStarted
		started := &v1.ToolCallStarted{RunId: m.GetRunId(), CallId: m.GetCallId()}
		if m.GetNodeId() == capname.UserNodeID {
			started.NodeId = capname.UserNodeID
		}
		view.Payload = &v1.Event_ToolCallStarted{ToolCallStarted: started}
	case *v1.Event_ToolResult:
		m := p.ToolResult
		view.Payload = &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: m.GetRunId(), CallId: m.GetCallId()}}
	case *v1.Event_RunCompleted:
		view.Payload = &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: p.RunCompleted.GetRunId()}}
	case *v1.Event_RunFailed:
		m := p.RunFailed
		view.Payload = &v1.Event_RunFailed{RunFailed: &v1.RunFailed{RunId: m.GetRunId(), Reason: m.GetReason()}}
	case *v1.Event_RunInterrupted:
		view.Payload = &v1.Event_RunInterrupted{RunInterrupted: &v1.RunInterrupted{RunId: p.RunInterrupted.GetRunId()}}
	default:
		return nil
	}
	return view
}
