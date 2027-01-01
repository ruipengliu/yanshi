package transition

import (
	"cmp"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// ProposalApprovalSpec 描述随提案创建但需显式审批的效果摘要与截止时间。
type ProposalApprovalSpec struct {
	EffectID string
	Summary  string
	Deadline time.Time
}

// PlanProposalAcceptance 纯构造提案接受事件批（ProposalAccepted + ApprovalRequested）与响应对象。
func PlanProposalAcceptance(
	st *session.State,
	exec *session.Execution,
	accepted *v1.ProposalAccepted,
	disclosures []byte,
	approvals []ProposalApprovalSpec,
) (session.Decision, *v1.SubmitProposalResponse) {
	approvalEvents := make([]*v1.Event, 0, len(approvals))
	for _, a := range approvals {
		approvalEvents = append(approvalEvents, &v1.Event{
			Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				ExecId:    exec.ExecID,
				ExecEpoch: exec.ExecEpoch,
				EffectId:  a.EffectID,
				Summary:   a.Summary,
				Deadline:  timestamppb.New(a.Deadline),
			}},
		})
	}
	reply := &v1.SubmitProposalResponse{
		Status:       v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED,
		AcceptedSeq:  st.Seq + 1,
		StateRev:     exec.StateRev + 1,
		FactsThrough: st.Seq,
	}
	return ProposalDecision(st, exec, accepted, disclosures, approvalEvents), reply
}

// EffectDispatchedEvent 构造 EffectDispatched 事件（纯函数，零 I/O）。
func EffectDispatchedEvent(env *v1.EventEnvelope, row storage.Effect) (*v1.Event, error) {
	if row.DeliveryNo <= 0 || row.DispatchEpoch <= 0 {
		return nil, ErrInvalid
	}
	return &v1.Event{
		Envelope: env,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId:          row.EffectID,
			AdapterId:         row.AdapterID,
			CapabilityId:      row.CapabilityID,
			CapabilityVersion: row.CapabilityVersion,
			DeliveryNo:        uint64(row.DeliveryNo),
			DispatchEpoch:     uint64(row.DispatchEpoch),
			ParamsSha256:      row.ParamsSHA256,
			ProjectionSha256:  row.ProjectionSHA256,
			ApprovalProofId:   row.ApprovalProofID,
			Recipient:         row.Recipient,
		}},
	}, nil
}

// PlanEffectDispatch 纯构造单条 EffectDispatched 决策。
func PlanEffectDispatch(st *session.State, exec *session.Execution, row storage.Effect) (session.Decision, error) {
	event, err := EffectDispatchedEvent(ExecutionEnvelope(st, exec), row)
	if err != nil {
		return session.Decision{}, err
	}
	return session.Decision{Events: []*v1.Event{event}}, nil
}

// PlanEffectCancel 纯构造取消请求事件批（未派发输出效果同步追加 OutputBlocked）。
func PlanEffectCancel(st *session.State, exec *session.Execution, row storage.Effect, reason string, isOutputAdapter bool) session.Decision {
	env := ExecutionEnvelope(st, exec)
	events := []*v1.Event{{
		Envelope: env,
		Payload:  &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: row.EffectID, Reason: reason}},
	}}
	if isOutputAdapter && row.CancelDisposition == storage.EffectCancelledBeforeDispatch && exec != nil {
		if !exec.Status.Terminal() || exec.Status == session.ExecutionInterrupted {
			events = append(events, &v1.Event{
				Envelope: env,
				Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
					ExecId:     exec.ExecID,
					ExecEpoch:  exec.ExecEpoch,
					ProposalId: row.ProposalID,
					EffectId:   row.EffectID,
					Reason:     cmp.Or(reason, "interrupted"),
				}},
			})
		}
	}
	return session.Decision{Events: events, Wake: true}
}

// EvidenceSpec 携带构造 EffectEvidenceRecorded 所需的最小纯净值。
type EvidenceSpec struct {
	EffectID          string
	FactID            string
	ReceiverReceiptID string
	EvidenceRef       string
	EvidenceSHA256    string
	EvidenceMediaType string
	Labels            []string
	Untrusted         bool
	AfterClose        bool
}

// PlanEffectEvidence 纯计算污点传播信封、构造 EffectEvidenceRecorded 并判定是否需要唤醒。
func PlanEffectEvidence(
	st *session.State,
	exec *session.Execution,
	prior session.EffectTrack,
	row storage.Effect,
	spec EvidenceSpec,
	preEvents []*v1.Event,
) (session.Decision, error) {
	outcome := EffectKnowledgeToProto(row.OutcomeKnowledge)
	cancel := EffectCancellationToProto(row.CancelDisposition)
	if outcome == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED || cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
		return session.Decision{}, ErrInvalid
	}
	if row.DispatchEpoch < 0 {
		return session.Decision{}, ErrInvalid
	}
	env := ExecutionEnvelope(st, exec)
	if len(spec.Labels) > 0 || spec.Untrusted {
		var labels []string
		if len(spec.Labels) > 0 {
			var err error
			labels, err = policy.NormalizeLabels(spec.Labels)
			if err != nil {
				return session.Decision{}, err
			}
		}
		tc := policy.TaintContext{Labels: labels}
		if spec.Untrusted {
			tc.Provenance = v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
		}
		tainted := session.TaintEnvelope(st, tc)
		if env == nil {
			env = tainted
		} else {
			env = proto.CloneOf(env)
			env.DataLabels = tainted.GetDataLabels()
			env.Provenance = tainted.GetProvenance()
		}
	}
	event := &v1.Event{
		Envelope: env,
		Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId:          spec.EffectID,
			FactId:            spec.FactID,
			ReceiverReceiptId: spec.ReceiverReceiptID,
			DispatchEpoch:     uint64(row.DispatchEpoch),
			OutcomeKnowledge:  outcome,
			CancelDisposition: cancel,
			EvidenceRef:       spec.EvidenceRef,
			EvidenceSha256:    spec.EvidenceSHA256,
			EvidenceMediaType: spec.EvidenceMediaType,
		}},
	}
	events := make([]*v1.Event, 0, len(preEvents)+1)
	events = append(events, preEvents...)
	events = append(events, event)
	wake := !spec.AfterClose && (prior.OutcomeKnowledge != outcome || prior.CancelDisposition != cancel)
	return session.Decision{Events: events, Wake: wake}, nil
}

// PlanReviewedOutput 纯构造本地输出效果的单次完结事件批。
func PlanReviewedOutput(
	st *session.State,
	exec *session.Execution,
	sent storage.Effect,
	factID, receiptID string,
	paramsJSON []byte,
	proj *v1.SafetyProjection,
) (session.Decision, error) {
	env := ExecutionEnvelope(st, exec)
	dispatched, err := EffectDispatchedEvent(env, sent)
	if err != nil {
		return session.Decision{}, err
	}
	events := []*v1.Event{
		dispatched,
		{
			Envelope: env,
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId:          sent.EffectID,
				FactId:            factID,
				ReceiverReceiptId: receiptID,
				DispatchEpoch:     dispatched.GetEffectDispatched().GetDispatchEpoch(),
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
			}},
		},
		{
			Envelope: env,
			Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
				ExecId:           sent.ExecID,
				ProposalId:       sent.ProposalID,
				EffectId:         sent.EffectID,
				ParamsJson:       paramsJSON,
				SafetyProjection: proj,
			}},
		},
	}
	return session.Decision{Events: events}, nil
}

// PlanInteractionOpen 纯构造交互打开事件批 [EffectDispatched, InteractionOpened]。
func PlanInteractionOpen(
	st *session.State,
	exec *session.Execution,
	row storage.Effect,
	opened *v1.InteractionOpened,
) (session.Decision, error) {
	env := ExecutionEnvelope(st, exec)
	dispatched, err := EffectDispatchedEvent(env, row)
	if err != nil {
		return session.Decision{}, err
	}
	return session.Decision{
		Events: []*v1.Event{
			dispatched,
			{Envelope: env, Payload: &v1.Event_InteractionOpened{InteractionOpened: opened}},
		},
	}, nil
}

// PlanInteractionRespond 纯构造交互响应事件批 [InteractionResponded, EffectEvidenceRecorded]。
func PlanInteractionRespond(
	st *session.State,
	exec *session.Execution,
	row storage.Effect,
	response *v1.InteractionResponded,
	provenance v1.Provenance,
	labels []string,
) (session.Decision, error) {
	if row.DispatchEpoch < 0 {
		return session.Decision{}, ErrInvalid
	}
	var envelope *v1.EventEnvelope
	if len(labels) > 0 || provenance != v1.Provenance_PROVENANCE_USER_DIRECT {
		envelope = ExecutionEnvelope(st, exec)
		declared := session.TaintEnvelope(st, policy.TaintContext{Labels: labels})
		envelope.Provenance, envelope.DataLabels, envelope.Mandatory = provenance, declared.DataLabels, declared.Mandatory
	}
	return session.Decision{
		Wake: true,
		Events: []*v1.Event{
			{Envelope: envelope, Payload: &v1.Event_InteractionResponded{InteractionResponded: response}},
			{Envelope: ExecutionEnvelope(st, exec), Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId:          row.EffectID,
				FactId:            response.GetResponseId(),
				ReceiverReceiptId: response.GetResponseId(),
				DispatchEpoch:     uint64(row.DispatchEpoch),
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
				EvidenceRef:       response.GetResponseRef(),
				EvidenceSha256:    response.GetResponseSha256(),
			}}},
		},
	}, nil
}
