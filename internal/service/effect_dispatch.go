package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/effect"
	"yanshi/internal/jcs"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/session"
)

const nodeEffectCallPrefix = "effcall:"

// NodeEffectCallID 为发往端侧 Node 的能力效果生成稳定的 Invoke.call_id，供 Hub 回传匹配与迟到归属。
func NodeEffectCallID(sessionID, effectID string) string {
	return nodeEffectCallPrefix + sessionID + ":" + effectID
}

// ParseNodeEffectCallID 从 Invoke.call_id 解析所属 Session 与 Effect。
func ParseNodeEffectCallID(callID string) (sessionID, effectID string, ok bool) {
	rest, prefixOK := strings.CutPrefix(callID, nodeEffectCallPrefix)
	if !prefixOK {
		return "", "", false
	}
	sid, effID, found := strings.Cut(rest, ":")
	if !found || sid == "" || effID == "" || strings.Contains(effID, ":") {
		return "", "", false
	}
	return sid, effID, true
}

// RecordUnknownEffectOutcome 在对账器确认外部效果结局未知且会话仍未关闭时，将 OUTCOME_KNOWLEDGE_UNKNOWN
// 写入会话事件流并唤醒正在等待该效果的 Execution。
func (s *Service) RecordUnknownEffectOutcome(ctx context.Context, row effect.Effect) error {
	if s == nil || s.Store == nil || s.Effects == nil || s.ExecutionTransaction == nil {
		return ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, row.SessionID); err != nil {
		return err
	}
	return s.updateExecution(ctx, row.SessionID, func(_ context.Context, _ ExecutionStores, st *session.State) (session.Decision, error) {
		if st.Closed != nil || !st.DispatchedEffects[row.EffectID] {
			return session.Decision{}, nil
		}
		track, ok := st.EffectStates[row.EffectID]
		if !ok || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
			return session.Decision{}, nil
		}
		factID, err := executionID("fact", st.SessionID, row.EffectID, "unknown")
		if err != nil {
			return session.Decision{}, err
		}
		cancel := effectCancellation(row.CancelDisposition)
		if cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			cancel = v1.CancelDisposition_CANCEL_DISPOSITION_NONE
		}
		return session.Decision{
			Events: []*v1.Event{{
				Envelope: executionEnvelope(st, st.Executions[row.ExecID]),
				Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId:          row.EffectID,
					FactId:            factID,
					ReceiverReceiptId: "reconcile:unknown",
					DispatchEpoch:     uint64(row.DispatchEpoch),
					OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
					CancelDisposition: cancel,
				}},
			}},
			Wake: true,
		}, nil
	})
}

// ApproveEffect 使用 L0 内核密钥环签发 Ed25519 ApprovalProof，并在效果账本落盘批准凭证绑定。
func (s *Service) ApproveEffect(ctx context.Context, sid, effectID, approver string, command effect.ApprovalInput, ttl time.Duration) (effect.ApprovalProof, error) {
	if s == nil || s.Store == nil || s.Effects == nil || s.KernelKeys == nil {
		return effect.ApprovalProof{}, ErrExecutionConfiguration
	}
	if sid == "" || effectID == "" || approver == "" {
		return effect.ApprovalProof{}, ErrInvalid
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return effect.ApprovalProof{}, err
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	key := effect.Key{SessionID: sid, EffectID: effectID}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	deadline := row.ReconcileUntil
	if !command.RequiresPrepare {
		deadline, err = s.checkedApprovalDeadline(st, row)
		if err != nil {
			return effect.ApprovalProof{}, err
		}
		if len(command.ParamsJSON) == 0 && len(row.ParamsJSON) > 0 {
			command.ParamsJSON = []byte(row.ParamsJSON)
		}
		if command.Projection == nil && len(row.SafetyProjectionProto) > 0 {
			proj := &v1.SafetyProjection{}
			if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
				return effect.ApprovalProof{}, fmt.Errorf("%w: invalid safety projection", ErrInvalid)
			}
			command.Projection = proj
		}
	}
	command.ApprovalTarget = approvalTarget(st, row, approver, command.RevocationEpoch)
	proof, err := s.EffectApproval.SignUntil(ctx, s.KernelKeys, command, ttl, deadline)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	verified, err := s.EffectApproval.VerifyApproval(ctx, s.KernelKeys, proof.Token, command)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	if _, err := s.Effects.Approve(ctx, key, verified); err != nil {
		return effect.ApprovalProof{}, err
	}
	return proof, nil
}

// ApprovalProofFromEffect 从持久化的 Effect 行构造供派发与重试校验使用的签名审批凭证。
func ApprovalProofFromEffect(row effect.Effect) effect.ApprovalProof {
	return effect.ApprovalProof{
		Token: row.ApprovalProofToken,
		ID:    row.ApprovalProofID,
	}
}

// AuthorizeEffectDispatch 为对账器重投已审批效果校验并构造 VerifiedApproval；无审批 ID 时直接放行。
func (s *Service) AuthorizeEffectDispatch(ctx context.Context, row effect.Effect) (effect.VerifiedApproval, error) {
	if row.ApprovalProofID == "" {
		return effect.VerifiedApproval{}, nil
	}
	if s == nil || s.Store == nil || s.KernelKeys == nil {
		return effect.VerifiedApproval{}, ErrExecutionConfiguration
	}
	st, err := s.Load(ctx, row.SessionID)
	if err != nil {
		return effect.VerifiedApproval{}, err
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return effect.VerifiedApproval{}, err
	}
	proof := ApprovalProofFromEffect(row)
	return s.EffectApproval.VerifyDispatch(ctx, s.KernelKeys, proof.Token, cmd)
}

// ApprovalInputFromEffect 从持久化的 Effect 行重建通用派发校验命令。
func ApprovalInputFromEffect(st *session.State, row effect.Effect) (effect.ApprovalInput, error) {
	cmd := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, row.ApprovalApprover, row.ApprovalRevocationEpoch),
		ParamsJSON:     []byte(row.ParamsJSON),
	}
	if len(row.SafetyProjectionProto) > 0 {
		proj := &v1.SafetyProjection{}
		if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
			return effect.ApprovalInput{}, fmt.Errorf("%w: invalid safety projection", ErrInvalid)
		}
		cmd.Projection = proj
	}
	return cmd, nil
}

// DispatchInteractionEffect 将 EFFECT_KIND_INTERACTION 派发至通用交互入口 OpenInteraction。
func (s *Service) DispatchInteractionEffect(ctx context.Context, sid, effectID string) error {
	if s == nil || s.Effects == nil {
		return ErrExecutionConfiguration
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effectID})
	if err != nil {
		return err
	}
	var params struct {
		Kind           string   `json:"kind"`
		Version        uint64   `json:"version"`
		ResponderScope []string `json:"responder_scope"`
		Deadline       string   `json:"deadline"`
		PayloadRef     string   `json:"payload_ref"`
	}
	if len(row.ParamsJSON) > 0 {
		if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
			return fmt.Errorf("%w: invalid interaction params", ErrInvalid)
		}
	}
	if params.Kind == "" {
		params.Kind = "interaction"
	}
	if params.Version == 0 {
		params.Version = 1
	}
	if len(params.ResponderScope) == 0 && row.Recipient != "" {
		params.ResponderScope = []string{row.Recipient}
	}
	var deadline time.Time
	if params.Deadline != "" {
		deadline, err = time.Parse(time.RFC3339Nano, params.Deadline)
		if err != nil {
			return fmt.Errorf("%w: invalid interaction deadline", ErrInvalid)
		}
	}
	return s.OpenInteraction(ctx, sid, InteractionOpenRequest{
		EffectID:       effectID,
		InteractionID:  effectID,
		Kind:           params.Kind,
		Version:        params.Version,
		ResponderScope: params.ResponderScope,
		Deadline:       deadline,
		PayloadRef:     params.PayloadRef,
	})
}

// DispatchScheduleEffect 将 EFFECT_KIND_SCHEDULE 原子落盘 DispatchStarted 并执行定时创建或取消。
func (s *Service) DispatchScheduleEffect(ctx context.Context, sid, effectID string) error {
	if s == nil || s.Effects == nil || s.Store == nil {
		return ErrExecutionConfiguration
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return err
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effectID})
	if err != nil {
		return err
	}
	var params struct {
		Action     string `json:"action"`
		ScheduleID string `json:"schedule_id"`
		Text       string `json:"text"`
		TimeZone   string `json:"time_zone"`
		RRule      string `json:"rrule"`
		At         string `json:"at"`
		Until      string `json:"until"`
		By         string `json:"by"`
	}
	if len(row.ParamsJSON) > 0 {
		if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
			return fmt.Errorf("%w: invalid schedule params", ErrInvalid)
		}
	}
	if params.Action == "" {
		params.Action = "create"
	}
	if params.ScheduleID == "" {
		params.ScheduleID = row.Resource
	}
	if params.By == "" {
		params.By = "service"
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	return s.DispatchEffect(ctx, sid, effectID, EffectDispatchAdapter{
		ID:      effect.ScheduleAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			var execErr error
			switch params.Action {
			case "cancel":
				execErr = s.CancelSchedule(callCtx, sid, params.ScheduleID, params.By)
			case "create":
				var until time.Time
				if params.Until != "" {
					until, execErr = time.Parse(time.RFC3339Nano, params.Until)
					if execErr != nil {
						execErr = fmt.Errorf("%w: invalid until", ErrInvalid)
					}
				}
				if execErr == nil {
					_, execErr = s.CreateSchedule(callCtx, sid, CreateScheduleRequest{
						ScheduleID: params.ScheduleID,
						Input:      model.TextBlocks(params.Text),
						At:         params.At,
						RRule:      params.RRule,
						TimeZone:   params.TimeZone,
						Until:      until,
						By:         params.By,
					})
				}
			default:
				execErr = fmt.Errorf("%w: unknown schedule action %q", ErrInvalid, params.Action)
			}
			outcome := effect.Succeeded
			if execErr != nil {
				if !errors.Is(execErr, ErrInvalid) && !errors.Is(execErr, ErrConflict) && !errors.Is(execErr, ErrNotFound) {
					return nil, execErr
				}
				outcome = effect.FailedConfirmed
			}
			return &effect.Evidence{
				Key:               sent.Key,
				AdapterID:         sent.AdapterID,
				Recipient:         sent.Recipient,
				ParamsSHA256:      sent.ParamsSHA256,
				DispatchEpoch:     sent.DispatchEpoch,
				ReceiverReceiptID: "schedule:" + sent.EffectID,
				Outcome:           outcome,
			}, nil
		},
	}, ApprovalProofFromEffect(row))
}

// DispatchCancelEffect 将 EFFECT_KIND_CANCEL 原子落盘 DispatchStarted 并请求取消目标效果。
func (s *Service) DispatchCancelEffect(ctx context.Context, sid, effectID string) error {
	if s == nil || s.Effects == nil || s.Store == nil {
		return ErrExecutionConfiguration
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return err
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effectID})
	if err != nil {
		return err
	}
	var params struct {
		TargetEffectID string `json:"target_effect_id"`
	}
	if len(row.ParamsJSON) > 0 {
		if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
			return fmt.Errorf("%w: invalid cancel params", ErrInvalid)
		}
	}
	targetID := row.TargetEffectID
	if targetID == "" {
		targetID = params.TargetEffectID
	}
	if targetID == "" {
		targetID = row.Resource
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	return s.DispatchEffect(ctx, sid, effectID, EffectDispatchAdapter{
		ID:      effect.CancelAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if targetID == "" {
				return &effect.Evidence{
					Key:               sent.Key,
					AdapterID:         sent.AdapterID,
					Recipient:         sent.Recipient,
					ParamsSHA256:      sent.ParamsSHA256,
					DispatchEpoch:     sent.DispatchEpoch,
					ReceiverReceiptID: "cancel:" + sent.EffectID,
					Outcome:           effect.FailedConfirmed,
				}, nil
			}
			cancelErr := s.CancelEffect(callCtx, sid, targetID)
			outcome := effect.Succeeded
			if cancelErr != nil {
				if !errors.Is(cancelErr, ErrNotFound) && !errors.Is(cancelErr, ErrInvalid) && !errors.Is(cancelErr, ErrConflict) {
					return nil, cancelErr
				}
				outcome = effect.FailedConfirmed
			}
			return &effect.Evidence{
				Key:               sent.Key,
				AdapterID:         sent.AdapterID,
				Recipient:         sent.Recipient,
				ParamsSHA256:      sent.ParamsSHA256,
				DispatchEpoch:     sent.DispatchEpoch,
				ReceiverReceiptID: "cancel:" + sent.EffectID,
				Outcome:           outcome,
			}, nil
		},
	}, ApprovalProofFromEffect(row))
}

// LateNodeResult 实现 node.LateResultWriter，为 Inbox 已撤下的端侧 Effect 调用提供迟到回执与墓碑核对入口。
func (s *Service) LateNodeResult(ctx context.Context, endUser, nodeID string, res *v1.InvokeResult) error {
	if s == nil || s.Effects == nil || s.Store == nil || res == nil {
		return session.ErrInvalid
	}
	sid, effID, ok := ParseNodeEffectCallID(res.GetCallId())
	if !ok {
		return session.ErrInvalid
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		if errors.Is(err, session.ErrGone) || errors.Is(err, ErrNotFound) {
			return session.ErrGone
		}
		return err
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, session.ErrGone) {
			return session.ErrGone
		}
		return err
	}
	if st.Created == nil || st.Created.GetEndUser() != endUser {
		return session.ErrInvalid
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effID})
	if err != nil {
		if errors.Is(err, effect.ErrNotFound) {
			return session.ErrInvalid
		}
		return err
	}
	if row.Recipient != nodeID || (row.AdapterID != effect.NodeAdapterID && row.AdapterID != effect.SandboxAdapterID) {
		return session.ErrInvalid
	}
	return s.recordNodeEffectResult(ctx, row, nodeID, res)
}

func nodeOutcome(res *v1.InvokeResult) effect.OutcomeKnowledge {
	// 旧端错误可能表示执行中断，缺乏确认失败的证据。保留有正文的旧成功回执。
	if res.OutcomeKnowledge == nil {
		if !res.IsError && len(res.Content) > 0 {
			return effect.Succeeded
		}
		return effect.Unknown
	}
	switch res.GetOutcomeKnowledge() {
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
		if !res.IsError {
			return effect.Succeeded
		}
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		if res.IsError {
			return effect.FailedConfirmed
		}
	}
	return effect.Unknown
}

func (s *Service) recordNodeEffectResult(ctx context.Context, row effect.Effect, nodeID string, res *v1.InvokeResult) error {
	outcome := nodeOutcome(res)
	if row.OutcomeKnowledge == outcome || row.OutcomeKnowledge == effect.ConflictedReview || outcome == effect.Unknown && row.OutcomeKnowledge != effect.Pending {
		// Session 证据可能已提交而预算分片暂不可用。重传只补结算，避免重复写工件。
		if !isBudgetedEffect(row.EffectID) {
			return nil
		}
		st, err := s.Load(ctx, row.SessionID)
		if err != nil {
			return err
		}
		return s.replayEffectBudget(ctx, st, row)
	}
	content, isErr := res.Content, outcome != effect.Succeeded
	ref, sha, mediaType, artErr := s.StoreEffectResultArtifact(ctx, row.SessionID, row.EffectID, row.DeliveryNo, &v1.EffectResultBody{
		Content: content,
		IsError: isErr,
	})
	if artErr != nil {
		if errors.Is(artErr, session.ErrGone) {
			return session.ErrGone
		}
		return artErr
	}
	err := s.RecordEffectEvidence(ctx, effect.Evidence{
		Key:               row.Key,
		AdapterID:         row.AdapterID,
		Recipient:         row.Recipient,
		ParamsSHA256:      row.ParamsSHA256,
		DispatchEpoch:     row.DispatchEpoch,
		ReceiverReceiptID: "node:" + nodeID + ":" + row.EffectID + ":" + string(outcome),
		Outcome:           outcome,
		EvidenceRef:       ref,
		EvidenceSHA256:    sha,
		EvidenceMediaType: mediaType,
	})
	switch {
	case errors.Is(err, session.ErrGone):
		return session.ErrGone
	case errors.Is(err, effect.ErrTransition), errors.Is(err, effect.ErrNotFound), errors.Is(err, ErrNotFound), errors.Is(err, effect.ErrInvalid):
		return fmt.Errorf("%w: %w", session.ErrInvalid, err)
	default:
		return err
	}
}

// 公开清单只取受信声明的标量。投影文案可能由提案方填写，不能用它替代命令或附带私有参数。
func approvalParams(raw []byte, names []string, recipient, resource string) (map[string]any, error) {
	params := make(map[string]any, len(names))
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return nil, ErrInvalid
	}
	var fields map[string]any
	dec := json.NewDecoder(bytes.NewReader(canonical))
	dec.UseNumber()
	if dec.Decode(&fields) != nil || fields == nil || len(names) == 0 && len(fields) != 0 {
		return nil, ErrInvalid
	}
	for name, expected := range map[string]string{"recipient": recipient, "resource": resource} {
		if v, ok := fields[name]; ok && v != expected {
			return nil, ErrInvalid
		}
	}
	for _, name := range names {
		if strings.TrimSpace(name) == "" || params[name] != nil {
			return nil, ErrInvalid
		}
		switch v := fields[name].(type) {
		case string:
			if strings.TrimSpace(v) == "" {
				return nil, ErrInvalid
			}
		case bool, json.Number:
		default:
			return nil, ErrInvalid
		}
		params[name] = fields[name]
	}
	return params, nil
}

// 外部审核在事务和预留之前完成，决定时从同一命令与固化的字段清单重建展示值。
func (s *Service) checkApprovalText(ctx context.Context, st *session.State, intent *v1.EffectIntent, rules EffectPolicy) error {
	params, err := approvalParams(intent.ParamsJson, rules.RequiredParams, intent.Recipient, intent.Resource)
	if err != nil {
		return err
	}
	texts := []string{rules.Capability.GetCapabilityId(), rules.Capability.GetCapabilityVersion(), intent.Recipient, intent.Resource}
	for _, name := range rules.RequiredParams {
		texts = append(texts, name, fmt.Sprint(params[name]))
	}
	req, err := s.outputModerationRequest(ctx, st.Created.BusinessLine, st.SessionID, intent.SafetyProjection, texts, nil)
	if err != nil {
		return err
	}
	v, err := moderation.Check(ctx, s.Moderator, req)
	if err != nil {
		return err
	}
	if v.Block {
		return moderation.ErrRejected
	}
	return nil
}

func approvalSummary(row effect.Effect, deadline time.Time, names []string) (string, error) {
	params, err := approvalParams([]byte(row.ParamsJSON), names, row.Recipient, row.Resource)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(map[string]any{
		"capability": row.CapabilityID, "version": row.CapabilityVersion, "recipient": row.Recipient, "resource": row.Resource,
		"params": params, "deadline": deadline.UTC(), "params_sha256": row.ParamsSHA256, "projection_sha256": row.ProjectionSHA256,
	})
	return string(raw), err
}

// 旧待办缺少可复核的清单时只允许否决和到期取消。JWT 使用整秒，剩余不足一秒不能签发。
func (s *Service) checkedApprovalDeadline(st *session.State, row effect.Effect) (time.Time, error) {
	a := st.EffectStates[row.EffectID].Approval
	var binding disclosureBinding
	if a == nil || st.Closed != nil || json.Unmarshal(st.EffectDisclosures[row.EffectID], &binding) != nil {
		return time.Time{}, ErrConflict
	}
	deadline := a.Deadline.AsTime()
	summary, err := approvalSummary(row, deadline, binding.ApprovalParams)
	if err != nil || summary != a.Summary || deadline.After(row.ReconcileUntil) || deadline.Sub(s.Store.Clock.Now()) < time.Second {
		return time.Time{}, ErrConflict
	}
	return deadline, nil
}

// ExpireEffectApproval 和用户决定争用同一事务。过期仅能终止尚未获批的效果。
func (s *Service) ExpireEffectApproval(ctx context.Context, sid, id string) error {
	return s.decideEffect(ctx, sid, id, false, "timeout")
}

func (s *Service) decideEffect(ctx context.Context, sid, id string, approve bool, by string) error {
	key := effect.Key{SessionID: sid, EffectID: id}
	err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		tr := st.EffectStates[id]
		if d := tr.Decision; d != nil && d.Approved == approve && d.By == by {
			return session.Decision{}, nil
		}
		a := tr.Approval
		expired := !s.Store.Clock.Now().Before(a.GetDeadline().AsTime())
		if a == nil || st.Closed != nil || (by == "timeout") != expired {
			return session.Decision{}, ErrConflict
		}
		if r := st.Run(a.RunId); r != nil && r.Status.Terminal() {
			return session.Decision{}, ErrConflict
		}
		row, err := stores.Effects.Get(ctx, key)
		if err != nil {
			return session.Decision{}, err
		}
		if row.DispatchStage != effect.AwaitingApproval || row.CancelDisposition != effect.CancelNone {
			return session.Decision{}, ErrConflict
		}
		events := []*v1.Event{{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{RunId: a.RunId, CallId: id, Approved: approve, By: by}}}}
		if approve {
			deadline, err := s.checkedApprovalDeadline(st, row)
			if err != nil {
				return session.Decision{}, err
			}
			p := &v1.SafetyProjection{}
			if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), p); err != nil {
				return session.Decision{}, err
			}
			cmd := effect.ApprovalInput{ApprovalTarget: approvalTarget(st, row, by, 0), ParamsJSON: []byte(row.ParamsJSON), Projection: p}
			proof, err := s.EffectApproval.SignUntil(ctx, s.KernelKeys, cmd, effect.MaxApprovalTTL, deadline)
			if err != nil {
				return session.Decision{}, err
			}
			verified, err := s.EffectApproval.VerifyApproval(ctx, s.KernelKeys, proof.Token, cmd)
			if err != nil {
				return session.Decision{}, err
			}
			if _, err = stores.Effects.Approve(ctx, key, verified); err != nil {
				return session.Decision{}, err
			}
		} else {
			if _, err = stores.Effects.RequestCancel(ctx, key); err != nil {
				return session.Decision{}, err
			}
			reason := "approval_denied"
			if by == "timeout" {
				reason = "approval_timeout"
			}
			events = append(events, &v1.Event{Envelope: executionEnvelope(st, st.Executions[row.ExecID]), Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: id, Reason: reason}}})
		}
		return session.Decision{Events: events, Wake: true}, nil
	})

	// 否决已在同分片事务中确认未执行。复用取消重放路径，重复请求可补齐跨分片释放。
	if err == nil && !approve && isBudgetedEffect(id) {
		return s.CancelEffect(context.WithoutCancel(ctx), sid, id)
	}
	return err
}

// RecheckEffectRetry 在重投落盘前和实际发送前核对跨分片预算、披露与取消屏障。
func (s *Service) RecheckEffectRetry(ctx context.Context, key effect.Key) error {
	if isBudgetedEffect(key.EffectID) {
		if _, err := s.checkEffectBudgetForDispatch(ctx, key); err != nil {
			return err
		}
	}
	if err := s.AuthorizeEffectRetry(ctx, key); err != nil {
		return err
	}
	return s.checkDispatchStillOpen(ctx, key.SessionID, key)
}
