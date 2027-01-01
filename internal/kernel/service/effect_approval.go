package service

import (
	"context"
	"encoding/json"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func approvalSummary(row effect.Effect, deadline time.Time, names []string) (string, error) {
	var params any
	if row.PreparedCommand != "" {
		// Prepare 的展示清单已与不可变命令、资源版本共同绑定，无需重新准备。
		params = json.RawMessage(row.DisplayManifestJCS)
	} else {
		fields, err := approvalParams([]byte(row.ParamsJSON), names, row.Recipient, row.Resource)
		if err != nil {
			return "", err
		}
		params = fields
	}
	raw, err := json.Marshal(map[string]any{
		"capability": row.CapabilityID, "version": row.CapabilityVersion, "recipient": row.Recipient, "resource": row.Resource,
		"params": params, "deadline": deadline.UTC(), "params_sha256": row.ParamsSHA256, "projection_sha256": row.ProjectionSHA256,
	})
	return string(raw), err
}

// 旧待办缺少可复核的清单时只允许否决和到期取消。JWT 使用整秒，剩余不足一秒不能签发。
func (s *Service) checkedApprovalDeadline(ctx context.Context, store *session.Store, st *session.State, row effect.Effect) (time.Time, error) {
	track := st.EffectStates.Get(row.EffectID)
	a := track.Approval
	binding, err := effectDisclosure(ctx, store, st, row.EffectID)
	if a == nil || st.Closed != nil || err != nil {
		return time.Time{}, ErrConflict
	}
	deadline := a.Deadline.AsTime()
	summary, err := approvalSummary(row, deadline, binding.ApprovalParams)
	if err != nil || summary != a.Summary || deadline.After(row.ReconcileUntil) || deadline.Sub(s.Store.Clock.Now()) < time.Second {
		return time.Time{}, ErrConflict
	}
	return deadline, nil
}

// Decide 记录用户对效果审批的决定（批准签发凭证，拒绝则请求取消）。
func (s *Service) Decide(ctx context.Context, sid, id string, approve bool, by string) error {
	if _, err := s.Load(ctx, sid); err != nil {
		return err
	}
	return s.decideEffect(ctx, sid, id, approve, by)
}

// ExpireEffectApproval 和用户决定争用同一事务。过期仅能终止尚未获批的效果。
func (s *Service) ExpireEffectApproval(ctx context.Context, sid, id string) error {
	return s.decideEffect(ctx, sid, id, false, "timeout")
}

func (s *Service) decideEffect(ctx context.Context, sid, id string, approve bool, by string) error {
	return s.updateExecution(ctx, sid, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		var fallbackExecID string
		if st != nil && st.EffectStates.Get(id).Approval.GetExecId() == "" {
			if row, err := view.GetEffect(ctx, id); err == nil {
				fallbackExecID = row.ExecID
			}
		}
		idempotent, a, err := transition.ValidateApprovalDecision(st, id, fallbackExecID, approve, by, s.Store.Clock.Now())
		if err != nil || idempotent {
			return txPlan{}, err
		}
		row, err := view.GetEffect(ctx, id)
		if err != nil {
			return txPlan{}, err
		}
		if row.DispatchStage != effect.AwaitingApproval || row.CancelDisposition != effect.CancelNone {
			return txPlan{}, ErrConflict
		}
		var mut storage.EffectMutation
		if approve {
			deadline, err := s.checkedApprovalDeadline(ctx, s.Store, st, row)
			if err != nil {
				return txPlan{}, err
			}
			cmd, err := ApprovalInputFromEffect(st, row)
			if err != nil {
				return txPlan{}, err
			}
			cmd.ApprovalTarget = approvalTarget(st, row, by, row.AuthorizationEpoch)
			proof, err := s.EffectApproval.SignUntil(ctx, s.KernelKeys, cmd, effect.MaxApprovalTTL, deadline)
			if err != nil {
				return txPlan{}, err
			}
			verified, err := s.EffectApproval.VerifyApproval(ctx, s.KernelKeys, proof.Token, cmd)
			if err != nil {
				return txPlan{}, err
			}
			mut = storage.EffectMutation{
				EffectID: id,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
					before := *e
					if err := effect.ApplyApprove(e, verified, now); err != nil {
						return err
					}
					if *e != before {
						e.UpdatedAt = now
					}
					return nil
				},
			}
		} else {
			mut = storage.EffectMutation{
				EffectID: id,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
					before := *e
					effect.ApplyRequestCancel(e, now)
					if *e != before {
						e.UpdatedAt = now
					}
					return nil
				},
			}
		}
		return txPlan{
			Decision: transition.PlanApprovalDecision(st, a.GetExecId(), row.ExecID, id, approve, by),
			Effects:  []storage.EffectMutation{mut},
		}, nil
	})
}
