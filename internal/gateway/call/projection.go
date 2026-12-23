package call

import (
	"slices"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// historyEvent 只提供渲染实时模型初始历史所需的纯 v2 事实。
func historyEvent(e *v2.Event) *v2.Event {
	view := &v2.Event{}
	switch p := e.GetPayload().(type) {
	case *v2.Event_InputAccepted:
		m := p.InputAccepted
		view.Payload = &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
			ExecId: m.GetExecId(), Steered: m.GetSteered(), Input: model.TextBlocks(model.Text(m.GetInput())),
		}}
	case *v2.Event_OutputDelivered:
		m := p.OutputDelivered
		text := speech.DefaultDeliveredText(m)
		if text == "" {
			return nil
		}
		view.Payload = &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
			ExecId: m.GetExecId(), SpeechText: text,
		}}
	case *v2.Event_CallTranscript:
		m := p.CallTranscript
		view.Payload = &v2.Event_CallTranscript{CallTranscript: &v2.CallTranscript{
			Role: m.GetRole(), Text: m.GetText(), Playback: m.GetPlayback(),
		}}
	case *v2.Event_StreamEvidenceRecorded:
		m := p.StreamEvidenceRecorded
		fact := &v2.StreamEvidenceRecorded{
			EvidenceVersion: m.GetEvidenceVersion(), EndReason: m.GetEndReason(),
			UpperUnknown: m.GetUpperUnknown(), SampleRateHz: m.GetSampleRateHz(),
		}
		if m.PlayedThrough != nil {
			fact.PlayedThrough = proto.Uint64(m.GetPlayedThrough())
		}
		// 确认句段的存在决定是否另加打断说明，引用只供内核使用。
		for _, segment := range m.GetConfirmedSegments() {
			fact.ConfirmedSegments = append(fact.ConfirmedSegments, &v2.ConfirmedStreamSegment{
				StartSample: segment.GetStartSample(), EndSample: segment.GetEndSample(),
			})
		}
		view.Payload = &v2.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: fact}
	default:
		return nil
	}
	return view
}

// progressEvent 只提供通话编排器跟随执行所需的公开 v2 事实；因果回执由 L0 在投影前读取。
func progressEvent(e *v2.Event) *v2.Event {
	view := &v2.Event{}
	switch p := e.GetPayload().(type) {
	case *v2.Event_ExecutionStarted:
		m := p.ExecutionStarted
		view.Payload = &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: m.GetExecId()}}
	case *v2.Event_OutputDelivered:
		m := p.OutputDelivered
		text := speech.DefaultDeliveredText(m)
		if text == "" {
			return nil
		}
		view.Payload = &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
			ExecId: m.GetExecId(), ProposalId: m.GetProposalId(), EffectId: m.GetEffectId(), SpeechText: text,
		}}
	case *v2.Event_OutputBlocked:
		m := p.OutputBlocked
		view.Payload = &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
			ExecId: m.GetExecId(), ProposalId: m.GetProposalId(), EffectId: m.GetEffectId(), Reason: m.GetReason(),
		}}
	case *v2.Event_ApprovalRequested:
		m := p.ApprovalRequested
		view.Payload = &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
			ExecId: m.GetExecId(), EffectId: m.GetEffectId(), Summary: m.GetSummary(),
		}}
	case *v2.Event_ApprovalDecided:
		m := p.ApprovalDecided
		view.Payload = &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{
			ExecId: m.GetExecId(), EffectId: m.GetEffectId(), Approved: m.GetApproved(),
		}}
	case *v2.Event_EffectDispatched:
		m := p.EffectDispatched
		view.Payload = &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
			EffectId: m.GetEffectId(), CapabilityVersion: m.GetCapabilityVersion(),
		}}
	case *v2.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		view.Payload = &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
			EffectId: m.GetEffectId(), OutcomeKnowledge: m.GetOutcomeKnowledge(), CancelDisposition: m.GetCancelDisposition(),
		}}
	case *v2.Event_ExecutionInterrupted:
		m := p.ExecutionInterrupted
		view.Payload = &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{
			ExecId: m.GetExecId(),
		}}
	case *v2.Event_InteractionOpened:
		m := p.InteractionOpened
		view.Payload = &v2.Event_InteractionOpened{InteractionOpened: &v2.InteractionOpened{
			ExecId: m.GetExecId(), InteractionId: m.GetInteractionId(), Kind: m.GetKind(),
		}}
	case *v2.Event_InteractionResponded:
		m := p.InteractionResponded
		view.Payload = &v2.Event_InteractionResponded{InteractionResponded: &v2.InteractionResponded{
			InteractionId: m.GetInteractionId(), ResponseId: m.GetResponseId(),
		}}
	case *v2.Event_ProposalAccepted:
		m := p.ProposalAccepted
		kind := m.GetControlKind()
		if kind != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE && kind != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
			return nil
		}
		view.Payload = &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: m.GetExecId(), EffectIds: slices.Clone(m.GetEffectIds()), ControlKind: kind, FailureCode: m.GetFailureCode(),
		}}
	default:
		return nil
	}
	return view
}
