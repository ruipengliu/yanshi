package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// NodeEffectCallID 为发往端侧 Node 的能力效果生成稳定的 Invoke.call_id，供 Hub 回传匹配与迟到归属。
func NodeEffectCallID(sessionID, effectID string) string {
	return core.NodeEffectCallID(sessionID, effectID)
}

// ParseNodeEffectCallID 从 Invoke.call_id 解析所属 Session 与 Effect。
func ParseNodeEffectCallID(callID string) (sessionID, effectID string, ok bool) {
	return core.ParseNodeEffectCallID(callID)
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
	params, err := core.DecodeInteractionEffectParams(row.ParamsJSON, row.Recipient)
	if err != nil {
		return err
	}
	return s.OpenInteraction(ctx, sid, InteractionOpenRequest{
		EffectID:       effectID,
		InteractionID:  effectID,
		Kind:           params.Kind,
		Version:        params.Version,
		ResponderScope: params.ResponderScope,
		Deadline:       params.Deadline,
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
	params, err := core.DecodeScheduleEffectParams(row.ParamsJSON, row.Resource)
	if err != nil {
		return err
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	return s.DispatchEffect(ctx, sid, effectID, EffectDispatchAdapter{
		ID:      effect.ScheduleAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, _ *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			var execErr error
			switch params.Action {
			case "cancel":
				execErr = s.CancelSchedule(callCtx, sid, params.ScheduleID, params.By)
			case "create":
				var dueAt time.Time
				dueAt, execErr = core.ParseScheduleDueAt(params.RawDueAt, s.Store.Clock.Now())
				if execErr != nil {
					execErr = fmt.Errorf("%w: %w", ErrInvalid, execErr)
				}
				if execErr == nil {
					_, execErr = s.CreateSchedule(callCtx, sid, CreateScheduleRequest{
						ScheduleID: params.ScheduleID,
						Input:      []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: params.Text}}}},
						DueAt:      dueAt,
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
	targetID, err := core.DecodeCancelEffectTarget(row.ParamsJSON, row.TargetEffectID, row.Resource)
	if err != nil {
		return err
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	return s.DispatchEffect(ctx, sid, effectID, EffectDispatchAdapter{
		ID:      effect.CancelAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, _ *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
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
	return s.recordNodeEffectResult(ctx, row, nodeID, res)
}

func (s *Service) recordNodeEffectResult(ctx context.Context, row effect.Effect, nodeID string, res *v1.InvokeResult) error {
	if row.Recipient != nodeID || row.AdapterID != effect.NodeAdapterID {
		return session.ErrInvalid
	}
	outcome := effect.OutcomeKnowledge(core.ClassifyNodeOutcome(res))
	if row.OutcomeKnowledge == outcome || row.OutcomeKnowledge == effect.ConflictedReview || outcome == effect.Unknown && row.OutcomeKnowledge != effect.Pending {
		return nil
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
		Untrusted:         true,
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
// 校验审批清单所依赖的参数结构，决定时从同一命令与固化的字段清单重建展示值。
func (s *Service) checkApprovalText(_ context.Context, _ *session.State, intent *v1.EffectIntent, rules EffectPolicy) error {
	_, err := core.ExtractApprovalParams(intent.ParamsJson, rules.RequiredParams, intent.Recipient, intent.Resource)
	return err
}
