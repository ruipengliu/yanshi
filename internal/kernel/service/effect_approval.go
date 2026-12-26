package service

import (
	"context"
	"encoding/json"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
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
func (s *Service) checkedApprovalDeadline(st *session.State, row effect.Effect) (time.Time, error) {
	track := st.EffectStates.Get(row.EffectID)
	a := track.Approval
	var binding disclosureBinding
	if a == nil || st.Closed != nil || json.Unmarshal(track.Disclosure, &binding) != nil {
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
	key := effect.Key{SessionID: sid, EffectID: id}
	err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		tr := st.EffectStates.Get(id)
		a := tr.Approval
		if st.Closed != nil {
			return session.Decision{}, ErrConflict
		}
		execID := a.GetExecId()
		if execID == "" {
			if row, err := stores.Effects.Get(ctx, key); err == nil {
				execID = row.ExecID
			}
		}
		if exec := st.Executions.Get(execID); exec != nil && exec.Status.Terminal() {
			return session.Decision{}, ErrConflict
		}
		if d := tr.Decision; d != nil && d.GetApproved() == approve && d.GetBy() == by {
			return session.Decision{}, nil
		}
		if tr.Dispatched {
			return session.Decision{}, ErrConflict
		}
		expired := !s.Store.Clock.Now().Before(a.GetDeadline().AsTime())
		if a == nil || (by == "timeout") != expired {
			return session.Decision{}, ErrConflict
		}
		row, err := stores.Effects.Get(ctx, key)
		if err != nil {
			return session.Decision{}, err
		}
		if row.DispatchStage != effect.AwaitingApproval || row.CancelDisposition != effect.CancelNone {
			return session.Decision{}, ErrConflict
		}
		events := []*v2.Event{{Payload: &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{
			ExecId: a.GetExecId(), EffectId: id, Approved: approve, By: by,
		}}}}
		if approve {
			deadline, err := s.checkedApprovalDeadline(st, row)
			if err != nil {
				return session.Decision{}, err
			}
			cmd, err := ApprovalInputFromEffect(st, row)
			if err != nil {
				return session.Decision{}, err
			}
			cmd.ApprovalTarget = approvalTarget(st, row, by, row.AuthorizationEpoch)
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
			events = append(events, &v2.Event{
				Envelope: executionEnvelope(st, st.Executions.Get(row.ExecID)),
				Payload:  &v2.Event_EffectCancelRequested{EffectCancelRequested: &v2.EffectCancelRequested{EffectId: id, Reason: reason}},
			})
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
	budgeted := isBudgetedEffect(key.EffectID)
	if budgeted && (s.Budgets == nil || s.Effects == nil) {
		return ErrExecutionConfiguration
	}
	st, row, err := s.loadForEffectCheck(ctx, key, !budgeted)
	if err != nil {
		return err
	}
	if budgeted {
		if _, err := s.checkEffectBudgetForDispatchWith(ctx, st, row); err != nil {
			return err
		}
	}
	if _, err := s.checkEffectDisclosureWith(ctx, st, row, row.AdapterID, effect.ApprovalInput{}, nil); err != nil {
		return err
	}
	_, _, err = s.checkDispatchStillOpen(ctx, key.SessionID, key)
	return err
}
