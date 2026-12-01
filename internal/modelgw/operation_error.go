package modelgw

import (
	"context"
	"errors"

	"yanshi/internal/model"
	"yanshi/internal/model/operation"
	"yanshi/internal/moderation"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/shard"
	"yanshi/internal/usage"
)

// operationFailure 只携带 L0 已分类的结果。配额详情留在受信侧。
type operationFailure struct {
	binding  *operationBinding
	category error
	period   *usage.Period
}

func (e *operationFailure) Error() string { return e.category.Error() }
func (e *operationFailure) Unwrap() error { return e.category }

func (b *operationBinding) failure(err error) error {
	if failure, ok := err.(*operationFailure); ok && failure != nil && failure.binding == b {
		return failure
	}
	err = trustedOperationError(err)
	if err == nil {
		return nil
	}
	if quota, ok := err.(*usage.ExceededError); ok {
		period := *quota.Period
		return &operationFailure{binding: b, category: usage.ErrExceeded, period: &period}
	}
	return &operationFailure{binding: b, category: err}
}

// 区分调用期限与存储自身的超时，保留 HTTP 兼容映射所需的读库来源。
func operationStorageError(ctx context.Context, err error) error {
	if ctx.Err() == context.DeadlineExceeded && errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, shard.ErrUnavailable) {
		return oneshotapi.ErrRequestReadTimeout
	}
	return err
}

func (b *operationBinding) processorError(err error) error {
	// L1 自己产生的错误仅接受公开的固定值，包装错误的文案和自报配额均不进入 HTTP。
	switch err {
	case nil, oneshotapi.ErrSchema, oneshotapi.ErrNotFound, oneshotapi.ErrInvalid, oneshotapi.ErrProvider, oneshotapi.ErrInternal:
		return err
	}
	if failure, ok := err.(*operationFailure); ok && failure != nil && failure.binding == b {
		if failure.period != nil {
			period := *failure.period
			return &usage.ExceededError{Period: &period}
		}
		return failure.category
	}
	return oneshotapi.ErrInternal
}

func trustedOperationError(err error) error {
	if err == operation.ErrDenied || err == operation.ErrDeleted {
		return err
	}
	err = oneshotapi.AdmissionError(err)
	switch err {
	case nil, oneshotapi.ErrNotFound, oneshotapi.ErrInvalid, oneshotapi.ErrProvider, oneshotapi.ErrInternal,
		oneshotapi.ErrStorageTimeout, oneshotapi.ErrRequestReadTimeout, shard.ErrUnavailable, operation.ErrIdentityExpired,
		moderation.ErrRejected, moderation.ErrUnavailable, model.ErrBusy, context.Canceled, context.DeadlineExceeded:
		return err
	}
	if quota, ok := err.(*usage.ExceededError); ok && quota != nil && quota.Period != nil {
		return quota
	}
	return oneshotapi.ErrInternal
}

// 提供商的错误只按模型调用结果分类，数据库故障由读库位置单独分类。
func operationProviderError(err error) error {
	switch {
	case errors.Is(err, model.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, model.ErrBusy):
		return model.ErrBusy
	default:
		return oneshotapi.ErrProvider
	}
}

func (b *operationBinding) finalError(err error) error {
	b.mu.Lock()
	rejected := b.reviewFailure
	b.mu.Unlock()
	if rejected != nil {
		return rejected.category
	}
	expired := b.lifetimeErr()
	if expired == nil || expired != operation.ErrIdentityExpired &&
		(err == oneshotapi.ErrRequestReadTimeout || err == oneshotapi.ErrStorageTimeout || err == shard.ErrUnavailable) {
		return err
	}
	return expired
}

func operationOutcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, oneshotapi.ErrNotFound):
		return "not_found"
	case errors.Is(err, oneshotapi.ErrInvalid):
		return "invalid"
	case errors.Is(err, moderation.ErrRejected):
		return "rejected"
	case errors.Is(err, moderation.ErrUnavailable):
		return "moderation_unavailable"
	case errors.Is(err, usage.ErrExceeded):
		return "quota"
	case errors.Is(err, model.ErrBusy):
		return "busy"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, oneshotapi.ErrSchema):
		return "schema"
	default:
		return "error"
	}
}
