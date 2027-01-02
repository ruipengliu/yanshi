package core

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ProposalApprovalSpec 描述随提案创建但需显式审批的效果摘要与截止时间。
type ProposalApprovalSpec struct {
	EffectID string
	Summary  string
	Deadline time.Time
}

// PlanProposalAcceptance 纯构造提案接受事件批（ProposalAccepted + ApprovalRequested）与响应对象。
func PlanProposalAcceptance(
	st *State,
	exec *Execution,
	accepted *v1.ProposalAccepted,
	disclosures []byte,
	approvals []ProposalApprovalSpec,
) (Decision, *v1.SubmitProposalResponse) {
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
func EffectDispatchedEvent(env *v1.EventEnvelope, row EffectRecord) (*v1.Event, error) {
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
func PlanEffectDispatch(st *State, exec *Execution, row EffectRecord) (Decision, error) {
	event, err := EffectDispatchedEvent(ExecutionEnvelope(st, exec), row)
	if err != nil {
		return Decision{}, err
	}
	return Decision{Events: []*v1.Event{event}}, nil
}

// PlanEffectCancel 纯构造取消请求事件批（未派发输出效果直接在取消事件携带输出阻断元数据）。
func PlanEffectCancel(st *State, exec *Execution, row EffectRecord, reason string, isOutputAdapter bool) Decision {
	cr := &v1.EffectCancelRequested{EffectId: row.EffectID, Reason: reason}
	if isOutputAdapter && row.CancelDisposition == EffectCancelledBeforeDispatch && exec != nil &&
		(!exec.Status.Terminal() || exec.Status == ExecutionInterrupted) {
		cr.Kind = v1.EffectKind_EFFECT_KIND_OUTPUT
		cr.ExecId, cr.ExecEpoch, cr.ProposalId, cr.Reason = exec.ExecID, exec.ExecEpoch, row.ProposalID, cmp.Or(reason, "interrupted")
	}
	return Decision{
		Events: []*v1.Event{{Envelope: ExecutionEnvelope(st, exec), Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: cr}}},
		Wake:   true,
	}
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
	st *State,
	exec *Execution,
	prior EffectTrack,
	row EffectRecord,
	spec EvidenceSpec,
	preEvents []*v1.Event,
) (Decision, error) {
	outcome := EffectKnowledgeToProto(row.OutcomeKnowledge)
	cancel := EffectCancellationToProto(row.CancelDisposition)
	if outcome == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED || cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
		return Decision{}, ErrInvalid
	}
	if row.DispatchEpoch < 0 {
		return Decision{}, ErrInvalid
	}
	env := ExecutionEnvelope(st, exec)
	if len(spec.Labels) > 0 || spec.Untrusted {
		var labels []string
		if len(spec.Labels) > 0 {
			var err error
			labels, err = NormalizeLabels(spec.Labels)
			if err != nil {
				return Decision{}, err
			}
		}
		tc := TaintContext{Labels: labels}
		if spec.Untrusted {
			tc.Provenance = v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
		}
		tainted := TaintEnvelope(st, tc)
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
	return Decision{Events: events, Wake: wake}, nil
}

// PlanReviewedOutput 纯构造本地输出效果的单次完结事件批 [EffectDispatched(OutputDisclosure), EffectEvidenceRecorded]。
func PlanReviewedOutput(st *State, exec *Execution, sent EffectRecord, factID, receiptID string, paramsJSON []byte, proj *v1.SafetyProjection) (Decision, error) {
	env := ExecutionEnvelope(st, exec)
	dispatched, err := EffectDispatchedEvent(env, sent)
	if err != nil {
		return Decision{}, err
	}
	d := dispatched.GetEffectDispatched()
	d.Kind = v1.EffectKind_EFFECT_KIND_OUTPUT
	d.Disclosure = &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
		ExecId: sent.ExecID, ProposalId: sent.ProposalID, ParamsJson: paramsJSON, SafetyProjection: proj,
	}}
	return Decision{Events: []*v1.Event{
		dispatched,
		{Envelope: env, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: sent.EffectID, FactId: factID, ReceiverReceiptId: receiptID,
			DispatchEpoch: d.GetDispatchEpoch(), Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
		}}},
	}}, nil
}

// PlanInteractionOpen 纯构造携带交互披露的 EffectDispatched 单条事件。
func PlanInteractionOpen(st *State, exec *Execution, row EffectRecord, opened *v1.InteractionDisclosure) (Decision, error) {
	if opened == nil || opened.GetExecId() == "" {
		return Decision{}, ErrInvalid
	}
	dispatched, err := EffectDispatchedEvent(ExecutionEnvelope(st, exec), row)
	if err != nil {
		return Decision{}, err
	}
	d := dispatched.GetEffectDispatched()
	d.Kind = v1.EffectKind_EFFECT_KIND_INTERACTION
	d.Disclosure = &v1.EffectDispatched_Interaction{Interaction: opened}
	return Decision{Events: []*v1.Event{dispatched}}, nil
}

// InteractionRespondSpec 携带交互响应写入 EffectEvidenceRecorded 所需的纯净值。
type InteractionRespondSpec struct {
	Version                                    uint64
	ResponseID, Responder, ResponseSHA256, Ref string
	Provenance                                 v1.Provenance
	Labels                                     []string
}

// PlanInteractionRespond 纯构造交互响应的单条 EffectEvidenceRecorded 事件。
func PlanInteractionRespond(st *State, exec *Execution, row EffectRecord, spec InteractionRespondSpec) (Decision, error) {
	if row.DispatchEpoch < 0 || spec.ResponseID == "" || spec.Version == 0 {
		return Decision{}, ErrInvalid
	}
	envelope := ExecutionEnvelope(st, exec)
	envelope.Provenance = spec.Provenance
	if len(spec.Labels) > 0 || spec.Provenance != v1.Provenance_PROVENANCE_USER_DIRECT {
		declared := TaintEnvelope(st, TaintContext{Labels: spec.Labels})
		envelope.DataLabels, envelope.Mandatory = declared.DataLabels, declared.Mandatory
	}
	return Decision{
		Wake: true,
		Events: []*v1.Event{{
			Envelope: envelope,
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: row.EffectID, FactId: spec.ResponseID, ReceiverReceiptId: spec.ResponseID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE, EvidenceRef: spec.Ref, EvidenceSha256: spec.ResponseSHA256,
				ReportedBy: spec.Responder, Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: spec.Version,
			}},
		}},
	}, nil
}

// InteractionEffectParams 是 EFFECT_KIND_INTERACTION 的规范参数视图。
type InteractionEffectParams struct {
	Kind           string
	Version        uint64
	ResponderScope []string
	Deadline       time.Time
	PayloadRef     string
}

// ScheduleEffectParams 是 EFFECT_KIND_SCHEDULE 的规范参数视图。
type ScheduleEffectParams struct {
	Action     string
	ScheduleID string
	Text       string
	RawDueAt   string
	By         string
}

func decodeSingleJSONObject(raw string, dst any) error {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON token")
	}
	return nil
}

// DecodeInteractionEffectParams 规范解码内置交互效果参数并填充默认值。
func DecodeInteractionEffectParams(rawJSON, fallbackRecipient string) (InteractionEffectParams, error) {
	var wire struct {
		Kind           string   `json:"kind"`
		Version        uint64   `json:"version"`
		ResponderScope []string `json:"responder_scope"`
		Deadline       string   `json:"deadline"`
		PayloadRef     string   `json:"payload_ref"`
	}
	if err := decodeSingleJSONObject(rawJSON, &wire); err != nil {
		return InteractionEffectParams{}, fmt.Errorf("%w: invalid interaction params", ErrInvalid)
	}
	out := InteractionEffectParams{
		Kind:           wire.Kind,
		Version:        wire.Version,
		ResponderScope: wire.ResponderScope,
		PayloadRef:     wire.PayloadRef,
	}
	if out.Kind == "" {
		out.Kind = "interaction"
	}
	if out.Version == 0 {
		out.Version = 1
	}
	if len(out.ResponderScope) == 0 && fallbackRecipient != "" {
		out.ResponderScope = []string{fallbackRecipient}
	}
	if wire.Deadline != "" {
		d, err := time.Parse(time.RFC3339Nano, wire.Deadline)
		if err != nil {
			return InteractionEffectParams{}, fmt.Errorf("%w: invalid interaction deadline", ErrInvalid)
		}
		out.Deadline = d
	}
	return out, nil
}

// DecodeScheduleEffectParams 规范解码内置单次延时唤醒效果参数。
// 同时传入不同值的 due_at 与 at 时按 Fail-Closed 拒绝歧义参数。
func DecodeScheduleEffectParams(rawJSON, fallbackResource string) (ScheduleEffectParams, error) {
	var wire struct {
		Action     string `json:"action"`
		ScheduleID string `json:"schedule_id"`
		Text       string `json:"text"`
		At         string `json:"at"`
		DueAt      string `json:"due_at"`
		By         string `json:"by"`
	}
	if err := decodeSingleJSONObject(rawJSON, &wire); err != nil {
		return ScheduleEffectParams{}, fmt.Errorf("%w: invalid schedule params", ErrInvalid)
	}
	if wire.DueAt != "" && wire.At != "" && wire.DueAt != wire.At {
		return ScheduleEffectParams{}, fmt.Errorf("%w: conflicting schedule due_at and at", ErrInvalid)
	}
	rawDue := wire.DueAt
	if rawDue == "" {
		rawDue = wire.At
	}
	out := ScheduleEffectParams{
		Action:     wire.Action,
		ScheduleID: wire.ScheduleID,
		Text:       wire.Text,
		RawDueAt:   rawDue,
		By:         wire.By,
	}
	if out.Action == "" {
		out.Action = "create"
	}
	if out.ScheduleID == "" {
		out.ScheduleID = fallbackResource
	}
	if out.By == "" {
		out.By = "service"
	}
	return out, nil
}

// DecodeCancelEffectTarget 解析内置取消效果的目标 effect_id。
// 当账本列与 params_json 同时指定了不同的 target_effect_id 时 Fail-Closed 拒绝。
func DecodeCancelEffectTarget(rawJSON, rowTargetID, fallbackResource string) (string, error) {
	var wire struct {
		TargetEffectID string `json:"target_effect_id"`
	}
	if err := decodeSingleJSONObject(rawJSON, &wire); err != nil {
		return "", fmt.Errorf("%w: invalid cancel params", ErrInvalid)
	}
	if rowTargetID != "" && wire.TargetEffectID != "" && rowTargetID != wire.TargetEffectID {
		return "", fmt.Errorf("%w: conflicting cancel target_effect_id", ErrInvalid)
	}
	if rowTargetID != "" {
		return rowTargetID, nil
	}
	if wire.TargetEffectID != "" {
		return wire.TargetEffectID, nil
	}
	return fallbackResource, nil
}

// CanonicalCancelIntentTarget 统一解析并校验取消意图的目标 effect_id。
func CanonicalCancelIntentTarget(intent *v1.EffectIntent) (string, error) {
	if intent == nil {
		return "", ErrInvalid
	}
	target, err := DecodeCancelEffectTarget(string(intent.GetParamsJson()), intent.GetTargetEffectId(), "")
	if err != nil {
		return "", err
	}
	if target == "" {
		return "", fmt.Errorf("%w: missing cancel target_effect_id", ErrInvalid)
	}
	return target, nil
}

// ActiveFactLabels 合并会话当前污点标签与本批新增事实信封上的标签。
func ActiveFactLabels(st *State, facts []*v1.Event) ([]string, error) {
	labels := st.SessionTaintContext().AppendLabels(nil)
	for _, fact := range facts {
		if envelope := fact.GetEnvelope(); envelope != nil {
			labels = TaintFromEnvelope(envelope).AppendLabels(labels)
		}
	}
	return NormalizeLabels(slices.Compact(labels))
}
