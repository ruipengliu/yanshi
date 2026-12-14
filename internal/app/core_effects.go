package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/adapter/a2a"
	"yanshi/internal/artifact"
	"yanshi/internal/effect"
	"yanshi/internal/policy"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

func (c *Core) initEffects() {
	stores, opts := &c.Stores, &c.opts
	c.Service.ApprovalFields = map[string]func(*v1.EffectIntent) ([]string, error){a2a.AdapterID: a2a.ApprovalParams}
	if c.Service.ResolveEffect == nil {
		c.Service.ResolveEffect = c.ResolveEffect
	}
	if opts.AcceptRelay != nil {
		resolve := c.Service.ResolveEffect
		c.Service.ResolveEffect = func(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
			rules, err := resolve(ctx, st, intent)
			if err != nil {
				return rules, err
			}
			if st.Created.GetParent() != nil && rules.AllowUntrusted && opts.AcceptRelay(st.Created.BusinessLine, intent.Recipient) && rules.Capability != nil {
				rules.Capability = proto.CloneOf(rules.Capability)
				rules.Capability.AllowedDataLabels = append(rules.Capability.AllowedDataLabels, policy.UntrustedExternal)
			}
			return rules, nil
		}
	}

	// Service 与后台对账器共用同一套未知效果预算保留和重投授权检查。
	if stores.Effects == nil {
		return
	}
	if stores.Budgets != nil {
		stores.Effects = budgetReconcileEffects{Effects: stores.Effects, holdUnknown: c.Service.HoldUnknownEffectBudget}
	}
	stores.Effects = disclosureEffects{Effects: stores.Effects, checkRetry: c.Service.AuthorizeEffectRetry}
	c.Service.Effects = stores.Effects
}

// budgetReconcileEffects 处理对账器不经适配器证据直接确认未知的路径。
type budgetReconcileEffects struct {
	effect.Effects
	holdUnknown func(context.Context, effect.Key) error
}

func (x budgetReconcileEffects) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	row, err := x.Effects.FinishReconcile(ctx, key, claim, next)
	if err != nil || row.OutcomeKnowledge != effect.Unknown {
		return row, err
	}
	err = x.holdUnknown(context.WithoutCancel(ctx), key)
	if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) || errors.Is(err, usage.ErrBudgetDeleted) {
		err = errors.Join(effect.ErrDeleted, err)
	}
	return row, err
}

type disclosureEffects struct {
	effect.Effects
	checkRetry func(context.Context, effect.Key) error
}

// 只有明确拒绝才结束重投；权威存储和策略钩子故障保留认领等待接管。
func retryAuthorizationError(err error) error {
	if permanentDisclosureDenial(err) {
		return fmt.Errorf("%w: %s", effect.ErrInvalid, err)
	}
	return err
}

// ErrDenied 也会包装存储故障；并列原因中有任何暂时错误都要保留重试机会。
func permanentDisclosureDenial(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		return len(causes) > 0 && !slices.ContainsFunc(causes, func(cause error) bool { return !permanentDisclosureDenial(cause) })
	}
	if cause := errors.Unwrap(err); cause != nil {
		return permanentDisclosureDenial(cause)
	}
	return err == policy.ErrDenied || err == policy.ErrWithdrawn || err == artifact.ErrNotFound
}

func (x disclosureEffects) MarkDispatchStarted(ctx context.Context, key effect.Key, dispatch effect.Dispatch) (effect.Effect, error) {
	if dispatch.Claim > 0 {
		if err := x.checkRetry(ctx, key); err != nil {
			return effect.Effect{}, retryAuthorizationError(err)
		}
	}
	return x.Effects.MarkDispatchStarted(ctx, key, dispatch)
}
